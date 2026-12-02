## My decision Architecture,
 why, and what it costs: which
   team waits, what every reader of `crash_alerts` must do, or whether the
   alerts and the report can disagree.

I chose architecture B. Since we get fast alerts and accurate reports while only having a single streaming pipeline to maintain. We publish an alert as soon as Spark sees 3 severe crashes for a user Interval. We have a 30 second watermark so late records can update the count. 

A has the downside of having to wait until alerts get published. This is not great for our On-Call Engineer.

C is harder to maintain when having to deal with two batch jobs and continously updating the operations report.

## My query in Spark:
how it runs (micro-batches, state, watermark,
   checkpoint), with your three screenshots as evidence: why is your alert
   delay what it is, what does the query keep and lose, and what did the
   restart reuse? Which architecture of Exercise 7 does the checkpoint
   behave like?

Spark processes kafka records in micro batches each batch updates the severe crahs count for each user in 10 second intervals. Spark stores this counter as state between batches.

Most batches take approximately 2-3s to process. Update mode then publishes an alert if the number of our counter reaches 3, this happens without waiting for the current watermark. p95 was 16.8s meaning that by doing this we have hit the mark for our on call engineer.

The window stays open for the full 30s to give additional records enough time if they should be delayed. Any errors occuring after the 30s window can be dropped. For me nothing got dropped and everything arrived.

After the crash spark restores the offsets, counts and progress from its checkpoint. The Query ID stayed the same while only the run ID has changed. This is like Architecture A from Exercise 7 where the current state gets constantly saved in a file. 

## The pager:** 
what did it ignore in your run, and why does your
   architecture produce those messages? What would the on-call engineer
   get without its `if`?

The pager ignored 23 repeats from replaying a batch after the restart as well as 109 updates. Its if makes sure that each user interval problem triggers only a single page. Without this the engineer would receive a lot more notifications with a good chunk of them being repeats.

## Ouput of check all

**Output:**
  3 s  query started; writing 2,000 live records/s into `logs`
         watch it in the Spark UI (http://localhost:4040 -> Structured Streaming) and the topic crash_alerts in Kafka UI
   48 s  the query stopped right after writing alerts (simulated crash)
   50 s  query restarted from its checkpoint
  133 s  260,000 records written (13,014 late); waiting until the query has processed them

THE CHECK: 260,000 log records in 130 s, 13,014 of them late (by up to 30 s);
           your query was stopped once and restarted from its checkpoint.
THE TRUTH: 635 problems (a user with more than 2 severe crashes in one 10-second interval) in 8 intervals,
           counted over every record written, late ones included.

ON-CALL ENGINEER: a page at most 20 s after the interval ends, for 95 % of the problems
  delay of the page after the interval ends             p50 1.3 s · p95 16.8 s        MET
  problems paged                                        635 of 635 (100.0 %)
  messages in crash_alerts → pages                      767 → 635
    ignored: repeats (written again after the restart)  23
    ignored: updates (a new count, same problem)        109

OPERATIONS TEAM: a correct report, at least 99 % of the rows right, late records included
  rows correct (right problem, right count)             635 of 635 (100.0 %)          MET
    missing: a problem not in the report                0
    wrong count                                         0
    extra: in the report, but not a problem             0
  read from                                             ops_view(messages)

RESULT: on-call engineer served (p95 16.8 s, needs ≤ 20 s) · operations team served (100.0 % correct, needs ≥ 99 %)


## Which team is not served, and why?

RESULT: on-call engineer NOT served (p95 21.9 s, needs ≤ 20 s) operations team NOT served (89.4 % correct, needs ≥ 99 %)

Both teams are not served.

For the on call engineer the requirement to page 95% of problems within 20 seconds is not met, the p95 delay is 21.9 seconds.

For the Operations team we need more than 99% of correctness of our data and we only achieved 89.4%.

The 5-second watermark can drop late records, and append mode does not correct finalized results.