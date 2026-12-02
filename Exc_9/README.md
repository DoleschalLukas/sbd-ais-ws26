# Exercise 9: The dashboard, on demand

Exercise 7 copied the topic `logs` into a lake, run after run. Exercise 8 computed one question, the crash
report, in advance and pushed alerts. Now the operations team wants a **dashboard they can ask**: Apache
Pinot, a real-time OLAP database, reads the topic itself (no job in between) and computes each answer when
a screen asks for it (*pull*).

| | Exercise 7 (batch) | Exercise 8 (stream) | Exercise 9 (real-time OLAP) |
|---|---|---|---|
| Computes | when the job runs | in advance, per micro-batch (push) | when someone asks (pull) |
| Remembers where it stopped | your choice: state file, lake, ... | Spark's checkpoint | in Pinot's segments |
| Late records | in the next run | wait for them (watermark) | counted at the next query |
| Question | is every record there exactly once? | when is an interval complete? | **where should the work happen?** |

The dashboard has two panels and is open on **50 screens that refresh every 5 s** (10 refreshes per second):

- **crash report**: users with more than 2 severe crashes in a 10-second interval;
- **error rate**: the number of records per 10-second interval and status.

| Requirement | |
|---|---|
| **Fast** | each panel answers in at most **100 ms** (p95), while the 50 screens refresh |
| **Scales** | each panel touches at most **1,000,000 records** per query, so it stays fast when the log grows |
| **Fresh** | a log record counts at most **5 s** after it was written (p95) |
| **Correct** | at least **99 %** of the rows of each panel right, late records included |
| **New questions** | answered from the raw records within **5 s**, without changing a table |

No extra hardware: Pinot gets 2 CPU cores on every laptop (`docker-compose.yml`).

*p95* (95th percentile): 95 % of the answers are faster, the slowest 5 % may take longer.

**Your task:** design where Pinot does the work of each panel, implement it in a few lines, and show with
`check_all` what the dashboard gets.

## Part 0: setup

Stop the containers of Exercise 8 (`docker compose down` in that folder). Then, in this folder (only Pinot
is new, ~1.5 GB):

```bash
docker compose --profile generator pull
docker compose up -d

docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic logs --partitions 4 --replication-factor 1

docker compose run --rm generator
```

The generator writes 2,000,000 log records. Open <http://localhost:8888/?token=lab> and the notebook
`work/exercise9.ipynb`. The **Pinot UI** is at <http://localhost:9000>, Kafka UI at <http://localhost:8080>.
Docker needs at least 6 GB of memory.

## Part 1

1. **Run the example** (sections 1-3 of the notebook: the table that reads the topic, the two panels as
   SQL, the raw records without any index; `check_all`, ~3 minutes, with the Pinot UI open). Which
   requirements are not met? Look at *SCALES*: does each panel spend its work on **finding** rows or on
   **counting** them?
2. **Design** (sections 4-5 of the notebook): for each panel, decide where its work should happen (when a
   screen asks or when a record arrives; in `logs` or in a new table) and which Pinot features do it. Section 4
   is the toolbox: indexes, ingestion transforms, a star-tree index, a rollup table, each with what it costs.
   The lecture slides "Where does the work happen?" and "Precomputing pays when many rows become few" help.
   One design for both panels or one per panel: your call. Stuck? Section 5 has hints.
3. **Implement** it (section 5): your tables and the two queries.
4. **Check** it (section 6): `check_all(TABLES, CRASH_REPORT, ERROR_RATE)`.
5. **Look inside** (section 7): take the three screenshots of the Pinot UI the notebook asks for.

You may use another technology if it meets the same requirements (`check_all` measures Pinot: explain how
you measured yours).

In `Exc_9/solution/README.md`, explain:

1. **Your design:** for each panel, where its work happens and which Pinot features do it, and why. **One
   alternative you rejected**, and why (a measurement if you tried it, an argument if not). What it costs:
   what your tables store, and what you would have to change if the operations team wanted a new panel next
   month (for example crashes of *any* severity).
2. **Inside Pinot**, with your three screenshots: how much less work does your faster panel do than the
   example's, and which operator of the plan does it? Where does Pinot remember how far it has read the
   topic (which architecture of Exercise 7 is that)? Why are late records counted without a watermark, and
   what does that cost compared with Exercise 8?
3. **The output of `check_all`.**

Add your notebook as `Exc_9/solution/exercise9.ipynb` and the screenshots as `ui-stats.png`, `ui-plan.png`
and `ui-segment.png`. Be ready to present your solution in about 5 minutes in our next session
(21.01.2027).

## Submission

Push `Exc_9/solution/` to your fork and add the link to the Moodle submission. **Deadline: 16.12.2026, 18:00.**

<details>
<summary>Troubleshooting</summary>

- **Container name already in use / port already allocated:** the containers of Exercise 8 (or of another
  exercise) are still running: `docker compose down` in that folder.
- **The topic has 1 partition:** the generator ran before the topic was created. Delete it
  (`docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic logs`) and repeat
  Part 0.
- **`pinot` stays `unhealthy` or restarts, or `check_all` waits for minutes:** Docker is short of memory.
  Give it at least 6 GB and stop other containers.
- **`Pinot rejected the table config ...`:** the message says what is wrong (often a column that is not in
  the schema, or a typo in a key). Fix it and run the cell again; nothing else changed.
- **`CRASH_REPORT failed in Pinot`:** usually a typo in the SQL or a column the table does not have. Try the
  query with `sql(CRASH_REPORT)` first.
- **The times look one hour off:** they are in UTC.
- **Clean up:** `docker compose down` removes the containers, the topic and the tables.

</details>
