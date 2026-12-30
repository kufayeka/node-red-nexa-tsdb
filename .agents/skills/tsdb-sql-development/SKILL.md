---
name: tsdb-sql-development
description: Adding or changing SQL in the Nexa Historian (TimescaleDB syntax) - lexer, parser, binder, planner, executor, time_bucket, gapfill, Toolkit functions (counter_agg, time_weight, state_agg, lttb), samples / events / assets tables, the tsdb-sql node, and tests against recorded TimescaleDB answers. Use for any SQL query, function, error message or slow query of the historian.
---

# SQL in the Nexa Historian

Read first: `rules/tsdb-rules.md` part 3, and parts 3 and 4 of the plan. If the feature is not in part 3 of the plan, ask the user before building it.

## Adding a function

1. **Read its page in the Timescale docs**: arguments, defaults, NULL, an empty group, one single value. Note the version it needs.
2. **Record the right answers** (below) for the cases of step 1, before writing code.
3. **Is there a summary for it?** See `lib/layout.js`: first, last, min, max with times, sum, count, `inc`, `integL`, `integS`, `m2`. If so, the function has two ways: from summaries and from values.
4. **Add it to the registry** in `lib/sql/functions/`: name, argument types, result type, `start / add / merge / finish`, and what it takes from a summary. `merge` is in time order for counters, weights and states.
5. **Test both ways**: the same query with and without summaries gives the same answer, and both give the recorded one.
6. Add it to the README's list, the completion of the SQL screen and the history.

## Adding syntax

Lexer, parser, binder, planner, executor, in this order. The parser only knows grammar. Names and types are checked in the binder, so that a wrong column is told with its
position before a value is read. For every new form write one test that works, one with a mistake (line, column, what was expected), and one of a neighbour that stays unsupported.

## The recorded answers

`test/sql/golden/<topic>.json` holds data, queries and the answers of a real TimescaleDB, with its version and that of the Toolkit. `npm run golden` records them and needs
`HIST_PG_HOST`, `HIST_PG_USER`, `HIST_PG_PASSWORD`; it makes a scratch database and removes it. `npm test` only reads the files, so it works offline.

- Ask the user before connecting to their server. Look whether `timescaledb_toolkit` is there before planning on it.
- Compare numbers with a relative tolerance of 1e-9, everything else exactly. Without an `ORDER BY` the order of rows does not count.
- Our answer is different: the recorded one is right. Do not record again to make a test pass.
- Data for every topic: a meter that resets, a plateau, zeros, gaps over several buckets, NULL, one value in a bucket, values exactly on an edge, a change to daylight saving time.

## Traps

- **`delta(counter_agg())` in buckets leaves out the steps between buckets.** Our JSON `increase` includes them. Do not "repair" the SQL function; teach `interpolated_delta`.
- **`average(time_weight())` goes from the first to the last value**, not from edge to edge.
- **`time_bucket` has its own origin** and is not `date_trunc`. A bucket of days without a time zone is UTC; `Asia/Jakarta` begins at 17:00 UTC.
- **`time_bucket_gapfill` needs a start and an end**, from its arguments or from the `WHERE` on the time.
- **A range is half open**: `>=` and `<`. The engine's `to` is inclusive; pass `to - 1`.
- **NULL**: `NOT IN` with a NULL, `count(x)` against `count(*)`, an aggregate over nothing, `NULL = NULL`, the place of NULL in `ORDER BY` (last when ascending).
- **Integers** divide as integers. `sum` and `avg` change the type.
- **Names** without quotes are lower case; with double quotes they are kept. Text has single quotes.
- **A condition on a value** forbids the summaries, also inside `FILTER`.
- **`now()` is one instant** for the whole statement.
- **A text series holds dictionary numbers.** Compare and sort the texts. The numbers have the order of their first appearance.
- **A LIKE on a tag** goes through the list of tags; `_` and `%` in a tag's own name need escaping.

## A slow query

`EXPLAIN` first. The usual reasons: no condition on the time, a condition on a value, `percentile_cont` (always reads values), a join that was not recognised as a time range, thousands of
tags through a wide `LIKE`. Measure with `bench/`, on data of a realistic size, and write down machine, size and whether the files were in the cache.

## Before it is done

- [ ] Recorded answers, both ways, error cases
- [ ] A heavy query while 5 000 values a second are written: none refused, none late
- [ ] Limits hold: the query ends with its reason and the memory is free again
- [ ] README, completion, plan status, history
