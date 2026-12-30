# Nexa Historian: SQL with TimescaleDB's syntax

Status: **design, 2026-12-30.** Of F0 the bugs of 2.1 are repaired; nothing else is built. Statements marked *(check)* must be tried on a real TimescaleDB before they are built.

## 1. The goal

Nexa TSDB becomes the historian for industrial IoT, and it is asked with SQL: fetching, aggregating, sampling, editing and deleting time series. The syntax
is TimescaleDB's, so somebody who knows Timescale knows this, and a query can move to a real TimescaleDB unchanged.

It is one database engine. No SQLite and no PostgreSQL is inside it, and no server has to be installed.

On top of it comes an asset framework in the manner of PI AF: assets, their attributes, and events that give the numbers a context.

```
PLC, sensors ─► OPC UA client, Sparkplug B, MQTT ─► HISTORIAN (this package)
                                                     time series + SQL
                                                        ▲          ▲
                            Asset engine (what it is) ──┘          └── Event engine (when it was)
                                                        │
                            OPC UA server: assets, events and methods as one tree
                                                        │
              Nexa dashboards · other SCADA · MES · reports: all get the same answer
```

**Not a goal:** triggers, stored procedures, foreign keys, users and roles, long transactions, window functions beyond `lag` and `lead`, all of PostgreSQL.
A statement outside the scope is refused with an error that names what is not supported. It is never half executed.

## 2. What is there already, and what is missing

There and tested: compression (about 2 bytes a value), summaries per chunk, hour and day (first, last, min, max, sum, count, counter increase, two integrals,
variance), WAL and crash recovery, retention, backup, one service with many clients, store and forward.

| Missing | Why it matters | Phase |
| --- | --- | --- |
| The files have no format version; "0.x may change without a migration" | Years of data must survive an update | F0 |
| SQL | The goal | F1, F2 |
| Joining events and assets | The contextual historian | F3 |
| Late values, corrections, the quality of a value | MES, OPC UA, devices that send later what they could not send | F4 |
| Ordinary tables without a time | Annotations, alarm history, small lists | F5 |
| Runs of many days, a real power cut | Needed before it is the only copy of anything | F0, runs along |

### 2.1 Bugs of an old database, found while designing (repaired 2026-12-30)

All of them only appear when a database is older than `rawDays` or `indexDays`, so nobody could have met them yet. Each was shown in a scratch database first, and is a
test now (`test/oldage.test.js`).

| What happened | Now |
| --- | --- |
| Raw points kept by a rule for 5 years could not be read after 365 days: the summary that says where a chunk is was deleted | It lives as long as the raw points |
| `verify` called a healthy database damaged after a year, and `repair` then **deleted all hour and day summaries older than that** | What is older than the first chunk summary cannot be made again, and is kept |
| A backup of such a database was refused when restoring it, because it is verified | Restored |
| A tag that stopped for a year lost its last hour, its last day and its last value at a restart | Its last day keeps the summaries of its chunks |
| Fine buckets of an old time gave fewer rows, or none, without a word | `clippedFrom` says from when on the answer is complete |
| `last` before an old time gave nothing | The newest value a summary knows |

A chunk summary that is gone is not made again from the segments: they also hold chunks that were deleted or replaced, and those would come back. No real database can need it: the engine is from October 2026.

## 3. The SQL

### 3.1 Tables

```sql
CREATE TABLE oven (
  time    TIMESTAMPTZ NOT NULL,
  machine TEXT NOT NULL,
  temp    DOUBLE PRECISION,
  kwh     DOUBLE PRECISION,
  status  TEXT,
  PRIMARY KEY (machine, time)
) WITH (tsdb.hypertable, tsdb.partition_column = 'time', tsdb.segmentby = 'machine');

SELECT add_retention_policy('oven', INTERVAL '5 years');
SELECT drop_chunks('oven', INTERVAL '5 years');
DROP TABLE oven;
```

- The older form is accepted too: `CREATE TABLE ...; SELECT create_hypertable('oven', by_range('time'));` *(check)*. A table is empty when it becomes one.
- `ALTER TABLE oven ADD COLUMN speed DOUBLE PRECISION` is supported: a new column is a new series, nothing is rewritten.
- **The primary key is required**: `segmentby` and `time`. The store holds one value for a series and a time. Timescale without a key would keep two rows of the same
  time; with this key both behave the same. A table without it is refused, and the error shows the line to add.
- Options that only tune Timescale's own storage (`tsdb.orderby`, `tsdb.chunk_interval`, compression policies) are accepted and ignored with a NOTICE.

| SQL type | Stored as | Limits |
| --- | --- | --- |
| `DOUBLE PRECISION`, `REAL` | number | NaN is refused |
| `SMALLINT`, `INTEGER`, `BIGINT` | number | checked against the type; a `BIGINT` past 2^53 is refused, never rounded |
| `BOOLEAN` | 0 / 1 | |
| `TEXT` | dictionary | for states and names; a column may have a limited number of different texts (setting, 100 000), then an error |
| `TIMESTAMPTZ` | the time | **milliseconds**; Timescale has microseconds. Finer digits are refused, not cut off |

`NUMERIC`, `JSONB`, `BYTEA` and arrays are not column types of a time series table. `JSONB` comes with ordinary tables (F5).

### 3.2 `samples`: every tag that is recorded already

```sql
SELECT time, value FROM samples WHERE tag = 'Plant1/Edge1/Press1/Temp' AND time > now() - INTERVAL '1 hour';
```

`samples (time, tag, value DOUBLE PRECISION, value_text TEXT, quality INTEGER)` is always there, without copying anything. SQL has one type for a column, so text is
in `value_text`; a boolean is 0 or 1 in `value`. `tag LIKE 'Plant1/%/Temp'` uses the list of tags, not a scan. Also `tags (tag, type, last_time)`.
`INSERT INTO samples` follows the same way as every other source.

### 3.3 Reading

`SELECT`, `WHERE` (`AND OR NOT = <> < > <= >= IN BETWEEN LIKE ILIKE IS NULL`), `GROUP BY` (names, numbers, expressions), `HAVING`, `ORDER BY`, `LIMIT`, `OFFSET`, `DISTINCT`,
`CASE`, `COALESCE`, `NULLIF`, `CAST` and `::`, arithmetic, `WITH`, subqueries in `FROM`, `UNION ALL`, `JOIN` and `LEFT JOIN`, `FILTER (WHERE ...)`,
`lag` / `lead ... OVER (PARTITION BY ... ORDER BY ...)`, `now()`, `INTERVAL`, `AT TIME ZONE`, `date_trunc`, `extract`, parameters `$1`.

| Kind | Functions |
| --- | --- |
| Buckets | `time_bucket(width, time)`, with a time zone, `origin` or `offset`; `time_bucket_gapfill`, `locf`, `interpolate` |
| Plain aggregates | `avg min max sum count stddev stddev_samp stddev_pop variance`, `first(value, time)`, `last(value, time)`, `percentile_cont(...) WITHIN GROUP (ORDER BY ...)`, `histogram` |
| Counters | `counter_agg(time, value)` with `delta`, `rate`, `num_resets`, `interpolated_delta` |
| Weighted by time | `time_weight('LOCF' or 'Linear', time, value)` with `average`, `integral`, `interpolated_average`, `interpolated_integral` |
| States | `state_agg(time, state)` with `duration_in`, `interpolated_duration_in`, `state_timeline` |
| Fewer points for a chart | `lttb(time, value, n)`, read with `unnest` *(check the exact form)* |

### 3.4 Editing

```sql
INSERT INTO oven (time, machine, temp) VALUES (now(), 'Oven1', 182.4);
INSERT INTO oven VALUES (...) ON CONFLICT (machine, time) DO UPDATE SET temp = EXCLUDED.temp;   -- also DO NOTHING
UPDATE oven SET temp = 80 WHERE machine = 'Oven1' AND time = '2026-12-30 10:00+07';
DELETE FROM oven WHERE machine = 'Oven1' AND time < '2026-01-01';
```

One statement is one step: all of it or nothing. `BEGIN ... COMMIT` is refused, so nobody believes to be in a transaction. An `UPDATE` or `DELETE` without a
condition on the time needs `confirm` from the caller, like the admin operations today.

### 3.5 Where "exact syntax" is not enough: the meaning

These give a different number than the JSON queries of today. In SQL Timescale's meaning counts, and the README explains the difference.

| | Our JSON query | Timescale |
| --- | --- | --- |
| Counter over buckets | `increase` counts the step from the last value before the bucket, so hours add up to the day | `delta(counter_agg())` knows only the values inside the bucket; the steps between buckets are missing. `interpolated_delta` with `lag` and `lead` closes them |
| Average by time | the interval is cut at the edges of the bucket | `average(time_weight())` goes from the first to the last value inside; `interpolated_average` reaches the edges |
| Weeks and months | `weekStart`, `tz` | `time_bucket` has its own origin *(check: weeks begin on Monday, months on the 1st)* |
| Integers | everything is a double | `5 / 2` is `2`; `avg` of integers is a `NUMERIC` |
| Nothing found | no row | an aggregate without `GROUP BY` gives one row, `count` 0 and the others NULL |

The first row is the one that hurts: somebody writes the obvious query for kWh per hour and gets too little. The Help shows the right one first, and the
SQL screen warns when `delta(counter_agg(...))` is grouped by a bucket.

## 4. How it is built

```
text ─► lexer ─► parser ─► tree ─► binder (tables, columns, types) ─► planner ─► executor ─► rows
                                                                         │
                                                                         └─► engine: summaries, chunks, edits
```

| Module | Task |
| --- | --- |
| `lib/sql/lexer.js`, `parser.js` | Text to a tree. Errors with line, column and what was expected |
| `lib/sql/catalog.js` | Tables, columns and types, kept in `catalog.json` in the database folder |
| `lib/sql/bind.js` | Names and types; everything that is wrong is found here, before anything is read |
| `lib/sql/plan.js` | Which series, which range, which work the summaries can do |
| `lib/sql/exec.js` | The rest: join, group, sort, expressions, on columns of typed arrays |
| `lib/sql/functions/` | One file for a family (buckets, plain, counter, weight, state, sampling), all in one registry |
| `lib/sql/worker.js` | The thread SQL runs in |

**A column is a series.** `oven`, `Oven1`, `temp` is the series `sql:oven/Oven1/temp` (parts percent-encoded, hidden from the tag lists). The engine, its compression and its
summaries stay as they are, and `avg(temp)` never touches `kwh`. Every table also has a hidden series of its rows: a row whose columns are all NULL exists, and `count(*)`
is answered from summaries. It costs a few bits a row; to be measured in F1.

**What the summaries may answer.** A group is a time bucket and series, every condition is on `time`, `segmentby` or `tag`, and the aggregates have a summary: then no value is
read. A condition on a value (`WHERE temp > 80`) needs the values. The planner decides per aggregate, and `EXPLAIN` shows what it chose.

**Never at the cost of recording.** SQL is parsed, joined and sorted in a thread of its own; the engine's thread only reads ranges, in pieces, and writes come between them.
Every query has limits: values read, memory, rows and time. Over a limit it ends with an error that says which one. A query on a time series table without a condition on the
time is refused when it would read more than the limit, with a hint; it is not refused when summaries answer it.

**Ways in.** `sql(text, params)` in `lib/client.js` and `lib/remote.js`, a new call in `lib/wire.js`, the node `tsdb-sql`, and an SQL screen in the Historian tab. Values go in as
parameters, never glued into the text. Reading and changing are two permissions (`tsdb.read`, `tsdb.write`).

## 5. Corrections, late values and quality (F4)

This is the hardest part, because a summary must not say something else than its values.

- **Edits are kept beside the chunks.** An entry has: series, time, kind (insert, replace, delete), the new value, the old one, who, when, why. It is in the WAL before the
  answer. Reading puts edits over the chunks.
- **A period with an edit does not answer from its summary.** The chunk, the hour and the day that contain it are read one level lower, until the merge.
- **The merge** runs in the background: it writes the chunk again with the machinery `deleteRange` uses (written aside, committed by one line in `ops.log`, renamed), then the
  chunk, hour and day summaries. A crash at any step leaves the old state or the new one.
- **The log of changes stays** after the merge: `SELECT * FROM sample_changes WHERE tag = ... AND time ...`. Corrections by a person are kept as long as the value. Late values are not
  corrections: they are counted, not logged one by one.
- **Many late values** (an edge that was offline for 8 hours) go through the same way, merged by the hour.
- **Behind the raw retention** only summaries exist. An edit there is refused with that reason.

**Quality.** The code of OPC UA (Good, Uncertain, Bad and their details) is a second series, written when it changes; no entry means Good. A Bad sample has `value` NULL and its
`quality`, so `avg(value)` leaves it out by the ordinary rules of SQL. An Uncertain one keeps its value. `WHERE quality >= 0` *(the number format is decided in F4, because an OPC UA code is unsigned)*.

## 6. Events and assets (F3): the contextual historian

```sql
SELECT e.topic, e.context->>'operator' AS operator,
       avg(s.value) FILTER (WHERE s.tag = 'Plant1/Oven1/Temp') AS temp,
       delta(counter_agg(s.time, s.value) FILTER (WHERE s.tag = 'Plant1/Oven1/kWh')) AS kwh
FROM events e
JOIN samples s ON s.time >= e.start_time AND s.time < e.stop_time
WHERE e.topic LIKE 'plant1/oven1/job/%' AND s.tag IN ('Plant1/Oven1/Temp', 'Plant1/Oven1/kWh')
GROUP BY e.id, e.topic, operator;
```

`events (id, topic, start_time, stop_time, context, rev)` reads the event engine, which runs in the same service. `stop_time` is NULL while an event runs, so a running one is asked with
`COALESCE(e.stop_time, now())`. The planner recognises a join on a time range and asks the engine one range for an event and a tag, from the summaries. Without this, the join
would read every value of the whole period. Events are changed with the event engine, not with SQL.

`assets (path, template, parent)` and `asset_attributes (path, template, attribute, tag, unit)` come from the asset engine:

```sql
SELECT a.path, max(s.value)
FROM asset_attributes a JOIN samples s ON s.tag = a.tag
WHERE a.template = 'Press' AND a.attribute = 'Temperature' AND s.time > now() - INTERVAL '1 day'
GROUP BY a.path;
```

### Assets, events and methods over OPC UA (the user's direction, 2026-12-30)

The asset framework is offered as an OPC UA server. OPC UA has a place for each part, so nothing has to be invented, and every client that speaks OPC UA can use it:

| Asset framework | In OPC UA |
| --- | --- |
| Template | ObjectType |
| Asset | Object of that type, in a tree |
| Attribute with a unit | Variable with `EngineeringUnits` and `EURange` |
| Its history | HistoryRead, answered by this historian |
| Command: start, reset, close a batch | Method on the asset |
| Alarm | Condition with acknowledge and confirm |
| Event with a start and a stop: batch, downtime, shift | **no such thing**: an OPC UA event is one moment |

The last row needs a decision. Proposed: the event engine stays the place where events are kept, and the server shows it. Opening and closing send an OPC UA event each, with the topic, the id, the
start, the stop and the context as fields; what is open now are objects below the asset; `OpenEvent`, `CloseEvent` and `AmendEvent` are methods. History of events then answers from the event engine.
If the events lived only in OPC UA's event history, a batch would be two unrelated rows, and the question "what was the temperature during it" would have to pair them first.

One source stays the truth: the asset engine for assets, the event engine for events, this historian for values. The OPC UA server is a window on them and keeps nothing itself.

### Compared with PI AF

| PI AF | Nexa | State |
| --- | --- | --- |
| PI Data Archive | this historian | there; SQL, quality and corrections missing |
| Elements and templates | asset engine | there |
| Attribute that points to a PI point | asset attribute to tag | there while running; asking history through it is F3 |
| Event frames | event engine | there |
| Values of an event frame | `event capture`, later the join above | there; with SQL in F3 |
| Analyses (calculated attributes) | scripts of the asset engine | there for new values; calculating the past again is missing |
| Units of measure | a unit as a text | conversion is missing |
| An attribute that pointed to another tag before | | missing: which tag it was from when to when. A replaced machine otherwise shows the history of the wrong one |
| Notifications | Node-RED flows | there |

The two "missing" of the asset engine need a design of their own in that package. They do not block F0 to F4.

## 7. Is it enough?

### For OPC UA

SQL alone is not enough. With F4 and F5 it is, except for values that are not scalars.

| OPC UA needs | Comes from |
| --- | --- |
| Values of a range, page by page, with bounds | F1 |
| 37 aggregates | the OPC UA package calculates them (checked with the official examples); the historian gives the values |
| Quality of every value | F4 |
| Insert, replace, update, delete; who changed what and when | F4, `sample_changes` |
| Values that come late | F4 |
| Annotations, history of events and alarms | F5, ordinary tables |
| Time of the server beside the time of the source | not kept; the time of the source is given for both |
| Arrays, structures, texts without limit | **not here**: that variable uses the file store of the OPC UA package |

The store of the OPC UA package is `NexaHistoryStore`, built on the shared reading code of its `history-slices.js`. The package itself stays without dependencies: it is given a client of this service.

### For the MES

For what happened to the process: yes. For the business of the MES: no, and it should not try.

| Here | In PostgreSQL (API Maker) |
| --- | --- |
| Values of machines, energy, states, counters | Orders, products, recipes, stock, people |
| Events: batch, downtime, shift | Everything that needs transactions and foreign keys |
| Questions like "temperature and kWh of batch 123" | Reports that join the results with orders |

The results of an event (one row for a batch) go to PostgreSQL with `event capture` and a flow. Whoever needs one query over both uses that table; the values themselves are not copied.

## 8. Phases

Each phase is useful by itself and ends with its tests, the README, the history and a demonstration to the user.

| | Phase | Done when |
| --- | --- | --- |
| **F0** | Safe for years: the bugs of 2.1 (done), a format version with migration, the run of many days begins | A 5 year rule gives values of 5 years. A database made today opens in every later version (a kept example is a test). An unknown newer version is refused |
| **F1** | `CREATE TABLE`, `INSERT`, `SELECT`, plain aggregates, `time_bucket`, `samples`, node and SQL screen | Every query of the list gives the recorded answer of a real TimescaleDB. Hourly averages of a year of one tag at 1 Hz: under 100 ms. Recording 5 000 values a second goes on during a heavy query |
| **F2** | Gapfill, counters, time weight, states, `lttb` | The same, for the Toolkit functions. The warning of 3.5 is there |
| **F3** | `events`, `assets`, `asset_attributes`, join on a time range | 1 000 batches with 3 tags each: under 1 s, without reading single values where summaries are enough |
| **F4** | Late values, `UPDATE`, `DELETE`, quality, log of changes | A random test with edits, crashes and merges against a simple model: 0 differences, also in every summary |
| **F5** | Ordinary tables, OPC UA on top | The history tests of the OPC UA package pass with `NexaHistoryStore` |
| **F6** | The protocol of PostgreSQL, so that Grafana, DBeaver and Power BI connect | Each of the three shows tables and a chart. Read only at first, off by default |

**Order, decided by the user on 2026-12-30:** F0 to F5 now. After that events get the model of this historian with SQL of their own (a design comes first); until then F3 reads the event engine as it is. F6 is on hold.

F6 is last because these programs ask hundreds of things about PostgreSQL's own tables before the first real query. If a customer needs it earlier, it can come after F2.

The speeds are targets, not measurements. A phase reports what was measured.

## 9. Open points for the user

1. **Keep raw values how long?** Said: more than a year. 5 000 tags every second are roughly 350 GB a year; storing only changes (10% of the values) about 30 GB. The rule of a tag decides (`raw`, `keep`, `deadband`).
2. **A real TimescaleDB for recording the right answers.** The server used for the old historian could do it, in a scratch database that is removed again. It needs the Toolkit extension, which may not be installed. Asked before it is touched.
3. **Who may correct values?** Proposed: `tsdb.write`, with the name of the person in the log and a reason that may be empty.

## Sources

[create_table](https://www.tigerdata.com/docs/reference/timescaledb/hypertables/create_table/) ·
[time_bucket_gapfill](https://www.tigerdata.com/docs/reference/timescaledb/hyperfunctions/time_bucket_gapfill) ·
[counter aggregation](https://www.tigerdata.com/docs/build/data-management/hyperfunctions/counter-aggregation) ·
[time_weight](https://www.tigerdata.com/docs/reference/toolkit/time_weight) ·
[state_agg](https://docs.timescale.com/api/latest/hyperfunctions/state-tracking/state_agg)
