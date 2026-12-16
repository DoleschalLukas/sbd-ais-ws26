## **My design**
for each panel, where its work happens and which Pinot features do it, and why. **One
   alternative you rejected**, and why (a measurement if you tried it, an argument if not). What it costs:
   what your tables store, and what you would have to change if the operations team wanted a new panel next
   month (for example crashes of *any* severity).

I keep raw records in logs and precompute counts in logs_rollup. Both tables read Kafka directly.

For the crash report, Pinot ingestion transforms calculate the 10-second interval and retain the user only for High or Critical crashes. Ingestion aggregation counts records per interval, status and crash user. At query time, the panel excludes empty users, sums counts per interval and user, and returns counts above two. This avoids repeatedly searching raw messages.

For the error rate, the same ingestion aggregation counts records as they arrive. At query time, the panel sums those counts per interval and status. Reading compact counts is cheaper than counting every raw record on each refresh. Both queries sum partial counts across partitions and segments.

I rejected using only inverted and text indexes on logs. I did not benchmark this alternative: indexes help find crashes, but the error-rate query has no filter and would still read every record.

The cost is a second Kafka read, ingestion CPU, memory and storage. logs stores all original fields. logs_rollup stores only interval, status, crash user and count. My check stored 2,240,000 raw rows and 13,960 rollup rows.

For crashes of any severity, I can query logs without the severity filter, but performance needs measuring. The rollup discards user identities for lower-severity crashes. To accelerate that panel, I would change its schema, transforms and query to retain those users, then rebuild historical counts from retained Kafka records or exported raw logs.

## Inside Pinot

The error-rate screenshots show 2,240,000 rows scanned in 142 ms originally, compared
with 13,960 rows in 4 ms using the rollup: about 160 times fewer rows and 35.5 times
faster for these individual queries. In the plan screenshot, FILTER_MATCH_ENTIRE_SEGMENT
scans the smaller rollup and GROUP_BY sums its precomputed counts; COMBINE_GROUP_BY
merges the partial results.

The segment screenshot shows Kafka offsets 0 to 100,000 stored in segment metadata.
Pinot remembers progress with its stored segments, like Exercise 7's architecture B,
"the lake is the truth".

Late records are assigned to their event-time interval when ingested. The next query
sums their counts with existing partial counts, so no watermark closes an interval.
Compared with Exercise 8's watermark-limited state, Pinot keeps queryable history and
recomputes sums on every refresh; historical results can still change.

Original query:

![Original error-rate statistics](ui-stats1.png)

Rollup query:

![Rollup error-rate statistics](ui-stats2.png)

Query plan:

![Rollup error-rate query plan](ui-plan.png)

Segment metadata:

![Segment Kafka offsets](ui-segment.png)

## **The output of `check_all`.**

**Original run:**

tables logs created; Pinot reads the topic `logs` (2,000,000 records) into them
  ...   0 s  records read: logs: starting
  ...  15 s  records read: logs: 400,000
  ...  30 s  records read: logs: 661,921
  ...  46 s  records read: logs: 1,200,000
  ...  61 s  records read: logs: 1,600,000
  ... all of the topic read after 77 s
  100 s  writing 2,000 live records/s into `logs` for 60 s; from 5 s on, 50 screens refresh the dashboard every 5 s (10 refreshes/s, both panels)
  113 s  the dashboard cannot keep up (queries pile up): load stopped after 8 s; waiting for the queries still running
  161 s  120,000 live records written (6,019 late); waiting until Pinot has read them

THE CHECK: Pinot read the topic (2,000,000 records before the check) into logs in 77 s;
           then 120,000 live records in 60 s, 6,019 of them late (by up to 30 s),
           while 50 screens refreshed the dashboard every 5 s (10 refreshes/s, both panels).
THE TRUTH: counted over every live record written, late ones included, in 5 complete 10-second intervals:
           152 problems (crash report) and 15 rows (error rate).

FAST: each panel answers in at most 100 ms (p95), at 10 refreshes/s
  crash report: time per answer, 50 screens refreshing      p50 5,000 ms · p95 5,000 ms       NOT MET
    time per answer alone (one query, nothing else running) 2,606 ms
    answers that failed or took over 5 s                    80 of 81
  error rate: time per answer, 50 screens refreshing        p50 5,000 ms · p95 5,000 ms       NOT MET
    time per answer alone (one query, nothing else running) 185 ms
    answers that failed or took over 5 s                    73 of 81
    the screens stopped after 8 s of 45 s                   queries piled up

SCALES: each panel touches at most 1,000,000 records per query (scanned to find the rows + read),
        so that it stays fast when the log grows
  crash report: records touched per query                   2,039,998                         NOT MET
    values scanned to find the rows (filter)                2,033,242
    records read (the rows found)                           6,756
    values read to count them (aggregate)                   13,512
  error rate: records touched per query                     2,000,000                         NOT MET
    values scanned to find the rows (filter)                0
    records read (the rows found)                           2,000,000
    values read to count them (aggregate)                   4,000,000

FRESH: a record counts on the dashboard at most 5 s after it was written (p95)
  delay until a live record counts (error rate)             p50 0.0 s · p95 0.0 s             MET

CORRECT: at least 99 % of the rows of each panel right, late records included
  crash report: rows right                                  152 of 152 (100.0 %)              MET
  error rate: rows right                                    15 of 15 (100.0 %)                MET

NEW QUESTIONS: answered from the table `logs` within 5 s, without changing any table
  what happened to one user? (their last 20 failures)       8 ms                              MET
  which IP addresses caused the most vulnerability alerts?  989 ms                            MET

COST: what the tables store
  logs: rows                                                2,120,000
  logs: size of its sealed segments                         424 MB

RESULT: NOT fast · NOT scales · fresh · correct · new questions answered

**Results my Architecture**

tables logs, logs_rollup created; Pinot reads the topic `logs` (2,120,000 records) into them
  ...   0 s  records read: logs: 15,370, logs_rollup: starting
  ...  16 s  records read: logs: 400,000, logs_rollup: 1,166,106
  ...  32 s  records read: logs: 1,196,553, logs_rollup: 2,120,000
  ...  48 s  records read: logs: starting, logs_rollup: 2,120,000
  ... all of the topic read after 52 s
   57 s  writing 2,000 live records/s into `logs` for 60 s; from 5 s on, 50 screens refresh the dashboard every 5 s (10 refreshes/s, both panels)
  107 s  450 dashboard refreshes done; waiting for the last answers
  117 s  120,000 live records written (6,019 late); waiting until Pinot has read them

THE CHECK: Pinot read the topic (2,120,000 records before the check) into logs, logs_rollup in 52 s;
           then 120,000 live records in 60 s, 6,019 of them late (by up to 30 s),
           while 50 screens refreshed the dashboard every 5 s (10 refreshes/s, both panels).
THE TRUTH: counted over every live record written, late ones included, in 5 complete 10-second intervals:
           139 problems (crash report) and 15 rows (error rate).

FAST: each panel answers in at most 100 ms (p95), at 10 refreshes/s
  crash report: time per answer, 50 screens refreshing      p50 10 ms · p95 22 ms             MET
    time per answer alone (one query, nothing else running) 20 ms
  error rate: time per answer, 50 screens refreshing        p50 6 ms · p95 14 ms              MET
    time per answer alone (one query, nothing else running) 7 ms

SCALES: each panel touches at most 1,000,000 records per query (scanned to find the rows + read),
        so that it stays fast when the log grows
  crash report: records touched per query                   20,086                            MET
    values scanned to find the rows (filter)                10,151
    records read (the rows found)                           9,935
    values read to count them (aggregate)                   29,805
  error rate: records touched per query                     10,151                            MET
    values scanned to find the rows (filter)                0
    records read (the rows found)                           10,151
    values read to count them (aggregate)                   30,453

FRESH: a record counts on the dashboard at most 5 s after it was written (p95)
  delay until a live record counts (error rate)             p50 0.0 s · p95 0.0 s             MET

CORRECT: at least 99 % of the rows of each panel right, late records included
  crash report: rows right                                  139 of 139 (100.0 %)              MET
  error rate: rows right                                    15 of 15 (100.0 %)                MET

NEW QUESTIONS: answered from the table `logs` within 5 s, without changing any table
  what happened to one user? (their last 20 failures)       8 ms                              MET
  which IP addresses caused the most vulnerability alerts?  888 ms                            MET

COST: what the tables store
  logs: rows                                                2,240,000
  logs: size of its sealed segments                         424 MB
  logs_rollup: rows                                         13,960
  logs_rollup: size of its sealed segments                  none sealed yet

RESULT: fast · scales · fresh · correct · new questions answered
