"""The test bench of Exercise 9: the dashboard, on demand, from Apache Pinot.

The Pinot code (schema, table configs, the two dashboard queries) is in the notebook exercise9.ipynb.
This file only provides what you need to run and check it:

    import sys; sys.path.append("/home/jovyan/tools")
    from pinotlib import check_all, create_tables, sql, explain, segments, produce

    check_all(TABLES, CRASH_REPORT, ERROR_RATE)
                         -> replaces all tables in Pinot by TABLES, waits until they have read the topic `logs`,
                            writes 1 minute of live records (5 % of them late, by up to 30 s) while 50 screens
                            refresh the dashboard every 5 s, and prints what the dashboard got:
                            speed, freshness, correctness, the work per query, and two new questions
    create_tables(TABLES) -> the same tables, without the check (to try something by hand)
    sql(query)           -> runs a query and prints the result and Pinot's statistics (like the Query Console)
    explain(query)       -> prints how Pinot runs a query (EXPLAIN PLAN FOR ...)
    segments(table)      -> the segments of a table: records, Kafka offsets, sealed or still consuming
    produce(seconds)     -> writes live log records into `logs`

TABLES is a list of (schema, table config) pairs, both Python dicts (see the notebook).
"""
import importlib
import json
import math
import random
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone


def _ensure(module, package):
    try:
        return importlib.import_module(module)
    except ImportError:
        print(f"(installing {package} ...)", flush=True)
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", package], check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        importlib.invalidate_caches()
        return importlib.import_module(module)


_ck = _ensure("confluent_kafka", "confluent-kafka==2.11.0")

CONTROLLER = "http://pinot:9000"     # Pinot's controller: tables, schemas, segments (the web UI: localhost:9000)
BROKER = "http://pinot:8000"         # Pinot's broker: SQL queries
BOOTSTRAP = "kafka:29092"
TOPIC = "logs"

RATE = 2_000                # live records per second written by check_all() and produce()
LIVE_S = 60                 # check_all writes live records for this long ...
LOAD_S = 45                 # ... and the 50 screens refresh the dashboard during this part of it
REFRESHES = 10              # 50 screens, each refreshes every 5 s: 10 dashboard refreshes per second
CRASH_EVERY = 10            # every 10th live record mentions a crash
LATE = 0.05                 # 5 % of the records arrive late ...
MAX_LATE_S = 30             # ... by up to 30 s (event time in the past)
FAST_MS = 100               # requirement: each panel answers in at most 100 ms (p95), while the screens refresh
FRESH_S = 5                 # requirement: a record counts on the dashboard at most 5 s after it was written (p95)
CORRECT_PCT = 99.0          # requirement: at least 99 % of the rows of each panel right
SCALE_TOUCHED = 1_000_000   # requirement: a panel touches at most this many records per query (scanned + read)
NEW_Q_S = 5                 # requirement: a new question is answered within 5 s, without changing the tables
TIMEOUT_MS = 5_000          # a dashboard query that takes longer is given up (the screen shows an error)

__all__ = ["check_all", "create_tables", "sql", "explain", "segments", "produce", "drop_tables"]

last_check = None           # the numbers of the last check_all (check_all itself returns None)


# ------------------------------------------------------------------ Pinot's REST API
class PinotError(Exception):
    pass


def _http(method, url, body=None, timeout=30):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            text = r.read().decode()
    except urllib.error.HTTPError as e:
        text = e.read().decode()
        try:
            msg = json.loads(text).get("error", text)
        except ValueError:
            msg = text
        raise PinotError(f"{e.code}: {msg}") from None
    return json.loads(text) if text.strip().startswith(("{", "[")) else text


def _query(query, timeout_ms=TIMEOUT_MS):
    """One SQL query through the broker: (response dict, wall time in ms). Raises PinotError on errors."""
    t = time.time()
    r = _http("POST", f"{BROKER}/query/sql", {"sql": query, "queryOptions": f"timeoutMs={timeout_ms}"},
              timeout=timeout_ms / 1000 + 10)
    ms = (time.time() - t) * 1000
    if r.get("exceptions"):
        raise PinotError("; ".join(str(e.get("message", e))[:600] for e in r["exceptions"]))
    return r, ms


def _tables():
    return _http("GET", f"{CONTROLLER}/tables").get("tables", [])


def _server_tables():
    """The tables the Pinot servers still hold (their admin API), e.g. ['logs_REALTIME']."""
    held = []
    for inst in _http("GET", f"{CONTROLLER}/instances").get("instances", []):
        if inst.startswith("Server_"):
            info = _http("GET", f"{CONTROLLER}/instances/{inst}")
            try:
                held += _http("GET", f"http://{info['hostName']}:{info['adminPort']}/tables", timeout=10)["tables"]
            except (PinotError, OSError, KeyError):
                pass
    return held


def drop_tables():
    """Delete every table and schema in Pinot (the topic and its records stay in Kafka)."""
    for t in _tables():
        _http("DELETE", f"{CONTROLLER}/tables/{t}")
    t0 = time.time()
    while (_tables() or _server_tables()) and time.time() - t0 < 120:
        time.sleep(1)
    # Pinot 1.5: a table re-created under the same name while the server still shuts the old one down
    # cannot seal its segments (NullPointerException in the segment build lease). Wait until it is gone.
    time.sleep(3)
    for s in _http("GET", f"{CONTROLLER}/schemas"):
        try:
            _http("DELETE", f"{CONTROLLER}/schemas/{s}")
        except PinotError:
            pass


def _topic_end():
    c = _ck.Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "exercise9-offsets"})
    try:
        for attempt in range(30):
            try:
                parts = c.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
                if not parts:
                    raise _ck.KafkaException("no partitions")
                return {p: c.get_watermark_offsets(_ck.TopicPartition(TOPIC, p), timeout=10)[1] for p in parts}
            except _ck.KafkaException:
                if attempt == 29:
                    raise
                time.sleep(1)
    finally:
        c.close()


def _lag(table):
    """Records of the topic that `table` has not read yet (None: Pinot cannot tell yet)."""
    try:
        info = _http("GET", f"{CONTROLLER}/tables/{table}/consumingSegmentsInfo")
    except PinotError:
        return None
    lag, seen = 0, set()
    for servers in info.get("_segmentToConsumingInfoMap", {}).values():
        for s in servers:
            for p, cur in (s.get("partitionOffsetInfo") or {}).get("currentOffsetsMap", {}).items():
                seen.add(int(p))
                latest = s["partitionOffsetInfo"].get("latestUpstreamOffsetMap", {}).get(p)
                if latest is None or cur is None:
                    return None
                lag += max(0, int(latest) - int(cur))
    return lag if seen and len(seen) >= len(_topic_end()) else None


def _check_tables(tables):
    if isinstance(tables, tuple) and len(tables) == 2 and isinstance(tables[0], dict):
        tables = [tables]
    ok = isinstance(tables, list) and tables and all(
        isinstance(t, tuple) and len(t) == 2 and isinstance(t[0], dict) and isinstance(t[1], dict) for t in tables)
    if not ok:
        raise PinotError("TABLES must be a list of (schema, table config) pairs, e.g. [(SCHEMA, logs_table)]")
    for schema, config in tables:
        if schema.get("schemaName") != config.get("tableName"):
            raise PinotError(f"schemaName {schema.get('schemaName')!r} and tableName {config.get('tableName')!r} "
                             "must be the same")
    return tables


def create_tables(tables, quiet=False):
    """Replace every table in Pinot by `tables` and wait until they have read the whole topic.
    Returns the seconds it took to read the topic (None if it did not finish within 5 minutes)."""
    tables = _check_tables(tables)
    say = (lambda *a: None) if quiet else (lambda m: print(m, flush=True))
    for attempt in range(3):
        took = _create_once(tables, say)
        if took != "retry":
            return took
        say("  ... Pinot did not start or could not seal a segment (a known hiccup right after a table is "
            "replaced): creating the tables again")
    return None


def _segments_in_error(table):
    try:
        ev = _http("GET", f"{CONTROLLER}/tables/{table}/externalview")
    except PinotError:
        return False
    return "ERROR" in json.dumps(ev)


def _create_once(tables, say):
    drop_tables()
    for schema, config in tables:
        name = config["tableName"]
        try:
            _http("POST", f"{CONTROLLER}/schemas", schema)
        except PinotError as e:
            raise PinotError(f"Pinot rejected the schema {name!r}: {e}") from None
        for attempt in range(15):
            try:
                _http("POST", f"{CONTROLLER}/tables", config)
                break
            except PinotError as e:
                if "already exists" in str(e) and attempt < 14:
                    time.sleep(2)
                    continue
                raise PinotError(f"Pinot rejected the table config {name!r}: {e}") from None
    names = [c["tableName"] for _, c in tables]
    total = sum(_topic_end().values())
    say(f"tables {', '.join(names)} created; Pinot reads the topic `{TOPIC}` ({total:,} records) into them")
    t0, last, started = time.time(), 0, False
    while time.time() - t0 < 300:
        lags = [_lag(n) for n in names]
        started = started or any(l is not None for l in lags)
        if not started and time.time() - t0 > 60:       # Pinot did not start reading the topic: try again
            return "retry"
        if all(l == 0 for l in lags):
            time.sleep(3)                       # segments that were just sealed come online
            took = time.time() - t0
            say(f"  ... all of the topic read after {took:.0f} s")
            return took
        if time.time() - last > 15:
            last = time.time()
            if any(_segments_in_error(n) for n in names):
                return "retry"
            done = [f"{n}: {total - l:,}" if l is not None else f"{n}: starting" for n, l in zip(names, lags)]
            say(f"  ... {time.time() - t0:3.0f} s  records read: " + ", ".join(done))
        time.sleep(1)
    say("  ... not finished after 5 minutes (is Pinot short of memory? see the README's troubleshooting)")
    return None


# ------------------------------------------------------------------ looking at Pinot
_STATS = ("timeUsedMs", "numDocsScanned", "numEntriesScannedInFilter", "numEntriesScannedPostFilter",
          "numSegmentsQueried", "numConsumingSegmentsQueried", "totalDocs")


def sql(query, rows=10):
    """Run a query and print (up to `rows` of) its result and Pinot's statistics, like the Query Console."""
    try:
        r, ms = _query(query, timeout_ms=30_000)
    except PinotError as e:
        print(f"Pinot: {e}")
        return
    cols = r["resultTable"]["dataSchema"]["columnNames"]
    data = r["resultTable"]["rows"]
    print("  ".join(f"{c:>14}" for c in cols))
    for row in data[:rows]:
        print("  ".join(f"{str(v)[:40]:>14}" for v in row))
    if len(data) > rows:
        print(f"... {len(data):,} rows in total")
    print("\n" + "  ".join(f"{k} {r.get(k):,}" for k in _STATS if r.get(k) is not None))


def explain(query):
    """Print how Pinot runs a query: EXPLAIN PLAN FOR <query> (read it from the bottom up)."""
    try:
        r, _ = _query("EXPLAIN PLAN FOR " + query, timeout_ms=30_000)
    except PinotError as e:
        print(f"Pinot: {e}")
        return
    for row in r["resultTable"]["rows"]:
        print(row[0])


def segments(table="logs"):
    """The segments of a table: partition, records, the Kafka offsets it holds, sealed or still consuming."""
    names = _http("GET", f"{CONTROLLER}/segments/{table}?type=REALTIME")
    names = sorted(names[0]["REALTIME"] if names else [], key=lambda s: (int(s.split("__")[1]), int(s.split("__")[2])))
    print(f"{'segment':<44} {'records':>9}   {'Kafka offsets (partition: from - to)':<38} state")
    for s in names:
        m = _http("GET", f"{CONTROLLER}/segments/{table}/{s}/metadata")
        part = s.split("__")[1]
        start = m.get("segment.realtime.startOffset", "?")
        end = m.get("segment.realtime.endOffset")
        sealed = m.get("segment.realtime.status") == "DONE"
        docs = m.get("segment.total.docs")
        if not sealed:
            try:
                docs = _query(f"SELECT COUNT(*) FROM {table} WHERE $segmentName = '{s}'")[0]["resultTable"]["rows"][0][0]
            except (PinotError, KeyError, IndexError):
                docs = "?"
        rng = f"{part}: {start} - {end if sealed else '...'}"
        print(f"{s:<44} {int(docs) if str(docs).isdigit() else docs:>9}   {rng:<38} "
              f"{'sealed (on disk, final)' if sealed else 'consuming (in memory, queryable, still growing)'}")


# ------------------------------------------------------------------ live records
_LEVELS = {"Info": ["Low"], "Warning": ["Medium"], "Failure": ["High", "Critical"]}   # as the generator does
_WORDS = ("system kernel audit security network disk memory buffer overflow request response firewall router "
          "switch protocol packet session thread process login logout authentication authorization encryption "
          "decryption certificate key token vulnerability exploit malware virus worm trojan phishing spam botnet "
          "intrusion breach attack scan log event alert monitor trace backup restore replication latency "
          "throughput bandwidth CPU core cache heap stack socket port endpoint API service daemon cluster node "
          "container gateway proxy session cookie header payload configuration parameter script cron job task").split()


class _Feed(threading.Thread):
    """Writes live log records into `logs` at RATE records/s, LATE of them with an event time in the past.
    Remembers every record's (event time, status, user, severe crash) and how many it had written when."""

    def __init__(self, seconds, rate=RATE, seed=None):
        super().__init__(daemon=True)
        self.seconds, self.rate = seconds, rate
        self.rnd = random.Random(seed)
        self.records, self.timeline, self.sent, self.late_sent = [], [], 0, 0
        self.start_ms = self.end_ms = None

    def run(self):
        rnd, producer = self.rnd, _ck.Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 5})
        t0 = time.time()
        self.start_ms = int(t0 * 1000)
        per_tick, tick = max(1, self.rate // 10), 0
        while time.time() - t0 < self.seconds:
            now_ms = int(time.time() * 1000)
            for _ in range(per_tick):
                ts, room = now_ms, min(MAX_LATE_S * 1000, now_ms - self.start_ms)
                if room > 0 and rnd.random() < LATE:          # buffered on a phone, sent later
                    ts -= rnd.randint(1, room)
                    self.late_sent += 1
                status = rnd.choice(list(_LEVELS))
                sev, user = rnd.choice(_LEVELS[status]), f"user_{rnd.randint(1000, 1999)}"
                words = rnd.choices(_WORDS, k=20)
                crash = self.sent % CRASH_EVERY == 0
                if crash:
                    words.insert(rnd.randint(0, 20), "crash")
                self.records.append((ts, status, user, crash and sev in ("High", "Critical")))
                rec = {"timestamp": ts, "status": status, "severity": sev,
                       "source_ip": f"192.168.1.{rnd.randint(0, 99)}", "user_id": user, "content": " ".join(words)}
                while True:
                    try:
                        producer.produce(TOPIC, json.dumps(rec).encode())
                        break
                    except BufferError:
                        producer.poll(0.05)
                self.sent += 1
            producer.poll(0)
            self.timeline.append((time.time(), self.sent))
            tick += 1
            time.sleep(max(0.0, t0 + tick * 0.1 - time.time()))
        producer.flush()
        self.timeline.append((time.time(), self.sent))
        self.end_ms = int(time.time() * 1000)

    def written_at(self, count):
        """When had the feed written `count` records? (seconds since the epoch)"""
        for t, n in self.timeline:
            if n >= count:
                return t
        return self.timeline[-1][0] if self.timeline else time.time()


def produce(seconds=30, rate=RATE):
    """Write live log records into `logs` for `seconds` (rate records/s; 5 % late by up to 30 s)."""
    feed = _Feed(seconds, rate)
    feed.start()
    feed.join()
    print(f"produce: {feed.sent:,} records in {seconds} s, {feed.late_sent:,} of them late")


# ------------------------------------------------------------------ the check
def _ms(v):
    """Interval start as epoch ms, from a number (ms) or a 'yyyy-MM-dd HH:mm:ss' string."""
    if isinstance(v, (int, float)):
        return int(v)
    try:
        return int(float(v))
    except ValueError:
        return int(datetime.strptime(str(v)[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp() * 1000)


def _rows(resp, what):
    data = resp["resultTable"]["rows"]
    if data and len(data[0]) < 3:
        raise PinotError(f"{what} must return 3 columns, it returned {len(data[0])}")
    return {(_ms(r[0]), str(r[1])): int(float(r[2])) for r in data}


def _pct(values, p):
    v = sorted(values)
    return v[min(len(v) - 1, int(math.ceil(p * len(v))) - 1)] if v else float("nan")


def _hms(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%H:%M:%S")


def _size(table):
    try:
        s = _http("GET", f"{CONTROLLER}/tables/{table}/size").get("reportedSizeInBytes", -1)
        return s if s and s > 0 else 0
    except PinotError:
        return 0


def check_all(tables, crash_report, error_rate, live_seconds=LIVE_S):
    """Replace the tables in Pinot by `tables`, let them read the topic, then write live records for
    `live_seconds` (5 % of them late, by up to 30 s) while 50 screens refresh the dashboard every 5 s
    (10 refreshes/s, each runs both panels), and compare what the dashboard shows with the truth.

        check_all(TABLES, CRASH_REPORT, ERROR_RATE)
    """
    global last_check
    for name, q in (("CRASH_REPORT", crash_report), ("ERROR_RATE", error_rate)):
        if not isinstance(q, str) or "select" not in q.lower():
            print(f"{name} must be a SQL query (a string)")
            return None
        if "limit" not in q.lower():
            print(f"{name} has no LIMIT: Pinot then returns only 10 rows. Add LIMIT 100000.")
            return None
    t0 = time.time()

    def say(msg):
        print(f"{time.time() - t0:5.0f} s  {msg}", flush=True)

    try:
        tables = _check_tables(tables)
        took = create_tables(tables)
    except PinotError as e:
        print(f"\n{e}")
        return None
    if took is None:
        return None
    names = [c["tableName"] for _, c in tables]
    for name, q in (("CRASH_REPORT", crash_report), ("ERROR_RATE", error_rate)):   # fail now, not in 2 minutes
        try:
            _rows(_query(q, timeout_ms=60_000)[0], name)
        except PinotError as e:
            print(f"\n{name} failed in Pinot:\n{e}")
            return None
    alone, alone_work = {}, {}                       # each panel alone: nothing else running (median of 5)
    for panel, q in (("crash_report", crash_report), ("error_rate", error_rate)):
        runs = [_query(q, timeout_ms=60_000) for _ in range(5)]
        alone[panel] = sorted(ms for _, ms in runs)[2]
        r = runs[-1][0]
        alone_work[panel] = (r.get("numDocsScanned", 0), r.get("numEntriesScannedInFilter", 0),
                             r.get("numEntriesScannedPostFilter", 0))
    base = _rows(_query(error_rate, timeout_ms=60_000)[0], "ERROR_RATE")

    feed = _Feed(live_seconds, seed=9)
    feed.start()
    while feed.start_ms is None:
        time.sleep(0.01)
    first_iv = feed.start_ms // 10_000 * 10_000
    base_live = sum(v for (s, _), v in base.items() if s >= first_iv)
    say(f"writing {RATE:,} live records/s into `{TOPIC}` for {live_seconds} s; "
        f"from {5} s on, 50 screens refresh the dashboard every 5 s (10 refreshes/s, both panels)")

    # ---------------------------------------------------------------- the 50 screens
    lat = {"crash_report": [], "error_rate": []}
    work = {"crash_report": [], "error_rate": []}
    errors = {"crash_report": 0, "error_rate": 0}
    lags, lock, outstanding = [], threading.Lock(), [0]

    def one(panel, q):
        t_start = time.time()
        try:
            r, ms = _query(q)
            with lock:
                lat[panel].append(ms)
                work[panel].append((r.get("numDocsScanned", 0), r.get("numEntriesScannedInFilter", 0),
                                    r.get("numEntriesScannedPostFilter", 0)))
            if panel == "error_rate":
                shown = sum(v for (s, _), v in _rows(r, "ERROR_RATE").items() if s >= first_iv) - base_live
                if 0 < shown:
                    with lock:
                        lags.append(max(0.0, t_start - feed.written_at(shown)))
        except Exception:  # noqa: BLE001  a timeout or an error: the screen shows nothing
            with lock:
                errors[panel] += 1
                lat[panel].append(float(TIMEOUT_MS))
        finally:
            with lock:
                outstanding[0] -= 1

    time.sleep(5)
    pool = ThreadPoolExecutor(64)
    load_t0, sent, stopped_early = time.time(), 0, None
    while time.time() - load_t0 < LOAD_S and feed.is_alive():
        for panel, q in (("crash_report", crash_report), ("error_rate", error_rate)):
            with lock:
                outstanding[0] += 1
            pool.submit(one, panel, q)
        sent += 1
        el = time.time() - load_t0
        if el > 8:                                  # the screens cannot keep up: stop the load early
            with lock:
                done = lat["crash_report"] + lat["error_rate"]
                waiting = outstanding[0]
            if waiting > 60 or (len(done) > 20 and _pct(done, 0.95) > 2000):
                stopped_early = el
                break
        time.sleep(max(0.0, load_t0 + sent / REFRESHES - time.time()))
    if stopped_early:
        say(f"the dashboard cannot keep up (queries pile up): load stopped after {stopped_early:.0f} s; "
            "waiting for the queries still running")
    else:
        say(f"{sent:,} dashboard refreshes done; waiting for the last answers")
    pool.shutdown(wait=True)

    # freshness after the load (or if it stopped early): one look per second until the feed ends
    while feed.is_alive():
        t_start = time.time()
        try:
            r, _ = _query(error_rate, timeout_ms=10_000)
            shown = sum(v for (s, _), v in _rows(r, "ERROR_RATE").items() if s >= first_iv) - base_live
            if shown > 0:
                lags.append(max(0.0, t_start - feed.written_at(shown)))
        except Exception:  # noqa: BLE001
            pass
        time.sleep(max(0.0, 1 - (time.time() - t_start)))
    feed.join()
    say(f"{feed.sent:,} live records written ({feed.late_sent:,} late); waiting until Pinot has read them")
    tw = time.time()
    while time.time() - tw < 120 and not all(_lag(n) == 0 for n in names):
        time.sleep(1)
    time.sleep(3)

    # ---------------------------------------------------------------- the truth and the final dashboard
    first = int(math.ceil(feed.start_ms / 10_000) * 10_000)
    last = int(feed.end_ms // 10_000 * 10_000)                    # complete intervals [first, last)
    crashes, records = {}, {}
    for ts, status, user, severe in feed.records:
        s = ts // 10_000 * 10_000
        if first <= s < last:
            records[(s, status)] = records.get((s, status), 0) + 1
            if severe:
                crashes[(s, user)] = crashes.get((s, user), 0) + 1
    truth = {"crash_report": {k: c for k, c in crashes.items() if c > 2}, "error_rate": records}
    late_in = sum(1 for ts, *_ in feed.records if first <= ts // 10_000 * 10_000 < last)
    final = {}
    try:
        final["crash_report"] = _rows(_query(crash_report, timeout_ms=60_000)[0], "CRASH_REPORT")
        final["error_rate"] = _rows(_query(error_rate, timeout_ms=60_000)[0], "ERROR_RATE")
    except PinotError as e:
        print(f"\nThe final dashboard query failed:\n{e}")
        return None
    score = {}
    for panel in ("crash_report", "error_rate"):
        got = {k: v for k, v in final[panel].items() if first <= k[0] < last}
        ref = truth[panel]
        correct = sum(got.get(k) == v for k, v in ref.items())
        missing = sum(k not in got for k in ref)
        extra = sum(k not in ref for k in got)
        score[panel] = dict(rows=len(ref), correct=correct, missing=missing, wrong=len(ref) - correct - missing,
                            extra=extra, pct=100 * correct / max(1, len(ref) + extra),
                            bad=sorted([k for k in ref if got.get(k) != ref[k]])[:2] + sorted(
                                [k for k in got if k not in ref])[:1], got=got)

    # ---------------------------------------------------------------- two new questions
    user = sorted(truth["crash_report"])[0][1] if truth["crash_report"] else "user_1423"
    new_q = [
        ("what happened to one user? (their last 20 failures)",
         f"SELECT \"timestamp\", severity, content FROM logs WHERE user_id = '{user}' AND status = 'Failure' "
         f"ORDER BY \"timestamp\" DESC LIMIT 20"),
        ("which IP addresses caused the most vulnerability alerts?",
         "SELECT source_ip, COUNT(*) AS alerts FROM logs WHERE content LIKE '%vulnerability%' "
         "AND severity = 'High' GROUP BY source_ip ORDER BY alerts DESC LIMIT 10"),
    ]
    answers = []
    for label, q in new_q:
        try:
            best = min(_query(q, timeout_ms=30_000)[1] for _ in range(3))
            answers.append((label, best, None))
        except PinotError as e:
            answers.append((label, None, "no table `logs` with the records" if "logs" in str(e) and
                            ("not exist" in str(e).lower() or "TableDoesNotExist" in str(e)) else str(e)[:120]))

    # ---------------------------------------------------------------- cost
    stored = []
    for n in names:
        try:
            rows = _query(f"SELECT COUNT(*) FROM {n}")[0]["resultTable"]["rows"][0][0]
        except PinotError:
            rows = None
        stored.append((n, rows, _size(n)))

    # ---------------------------------------------------------------- the table
    ok = lambda met: "MET" if met else "NOT MET"                     # noqa: E731

    def row(label, value, status=""):
        print(f"  {label:<58}{str(value):<34}{status}".rstrip())

    p95 = {p: _pct(lat[p], 0.95) for p in lat}
    p50 = {p: _pct(lat[p], 0.50) for p in lat}
    fast = {p: bool(lat[p]) and p95[p] <= FAST_MS and not stopped_early for p in lat}
    scales = {p: alone_work[p][0] + alone_work[p][1] <= SCALE_TOUCHED for p in alone_work}
    lag50, lag95 = _pct(lags, 0.50), _pct(lags, 0.95)
    fresh = bool(lags) and lag95 <= FRESH_S
    correct = all(score[p]["pct"] >= CORRECT_PCT for p in score)
    new_ok = all(a[1] is not None and a[1] <= NEW_Q_S * 1000 for a in answers)
    titles = {"crash_report": "crash report", "error_rate": "error rate"}

    print(f"\nTHE CHECK: Pinot read the topic ({sum(_topic_end().values()) - feed.sent:,} records before the check) into "
          f"{', '.join(names)} in {took:.0f} s;\n           then {feed.sent:,} live records in {live_seconds} s, "
          f"{feed.late_sent:,} of them late (by up to {MAX_LATE_S} s),\n           while 50 screens refreshed the "
          f"dashboard every 5 s ({REFRESHES} refreshes/s, both panels).")
    print(f"THE TRUTH: counted over every live record written, late ones included, in {(last - first) // 10_000} "
          f"complete 10-second intervals:\n           {len(truth['crash_report']):,} problems (crash report) and "
          f"{len(truth['error_rate']):,} rows (error rate).")

    print(f"\nFAST: each panel answers in at most {FAST_MS} ms (p95), at {REFRESHES} refreshes/s")
    for p in ("crash_report", "error_rate"):
        row(f"{titles[p]}: time per answer, 50 screens refreshing", f"p50 {p50[p]:,.0f} ms · p95 {p95[p]:,.0f} ms",
            ok(fast[p]))
        row("  time per answer alone (one query, nothing else running)", f"{alone[p]:,.0f} ms")
        if errors[p]:
            row(f"  answers that failed or took over {TIMEOUT_MS // 1000} s", f"{errors[p]:,} of {len(lat[p]):,}")
    if stopped_early:
        row(f"  the screens stopped after {stopped_early:.0f} s of {LOAD_S} s", "queries piled up")

    print(f"\nSCALES: each panel touches at most {SCALE_TOUCHED:,} records per query (scanned to find the rows + read),"
          f"\n        so that it stays fast when the log grows")
    for p in ("crash_report", "error_rate"):
        docs, filt, post = alone_work[p]
        row(f"{titles[p]}: records touched per query", f"{filt + docs:,}", ok(scales[p]))
        row("  values scanned to find the rows (filter)", f"{filt:,}")
        row("  records read (the rows found)", f"{docs:,}")
        row("  values read to count them (aggregate)", f"{post:,}")

    print(f"\nFRESH: a record counts on the dashboard at most {FRESH_S} s after it was written (p95)")
    row("delay until a live record counts (error rate)", f"p50 {lag50:.1f} s · p95 {lag95:.1f} s" if lags
        else "not measured", ok(fresh))

    print(f"\nCORRECT: at least {CORRECT_PCT:.0f} % of the rows of each panel right, late records included")
    for p in ("crash_report", "error_rate"):
        s = score[p]
        row(f"{titles[p]}: rows right", f"{s['correct']:,} of {s['rows'] + s['extra']:,} ({s['pct']:.1f} %)",
            ok(s["pct"] >= CORRECT_PCT))
        if s["pct"] < 100:
            row("  missing / wrong count / extra", f"{s['missing']} / {s['wrong']} / {s['extra']}")
            for k in s["bad"]:
                print(f"      {k[1]:<10} {_hms(k[0])}-{_hms(k[0] + 10_000)}   dashboard: {s['got'].get(k, 'none'):<6} "
                      f"truth: {truth[p].get(k, 'none')}")

    print(f"\nNEW QUESTIONS: answered from the table `logs` within {NEW_Q_S} s, without changing any table")
    for label, ms, err in answers:
        row(label, f"{ms:,.0f} ms" if ms is not None else err, ok(ms is not None and ms <= NEW_Q_S * 1000))

    print("\nCOST: what the tables store")
    for n, rows_, size in stored:
        row(f"{n}: rows", f"{rows_:,}" if rows_ is not None else "?")
        row(f"{n}: size of its sealed segments", f"{size / 1e6:,.0f} MB" if size else "none sealed yet")

    both = lambda d, yes: f"{yes}" if all(d.values()) else (                       # noqa: E731
        "NOT " + yes if not any(d.values()) else
        " / ".join(f"{titles[p]} {'' if d[p] else 'NOT '}{yes}" for p in ("crash_report", "error_rate")))
    print(f"\nRESULT: {both(fast, 'fast')} · {both(scales, 'scales')} · {'fresh' if fresh else 'NOT fresh'} · "
          f"{'correct' if correct else 'NOT correct'} · new questions {'answered' if new_ok else 'NOT answered'}")
    last_check = dict(took=took, p50=p50, p95=p95, fast=fast, errors=errors, stopped_early=stopped_early,
                      lag50=lag50, lag95=lag95, fresh=fresh, score={p: {k: v for k, v in s.items() if k not in
                      ("got", "bad")} for p, s in score.items()}, correct=correct, new=answers, new_ok=new_ok,
                      stored=stored, live=feed.sent, late=feed.late_sent, late_in=late_in,
                      alone=alone, alone_work=alone_work, scales=scales, work={p: [sum(w[i] for w in work[p]) / max(1, len(work[p])) for i in range(3)] for p in work})
    return None
