# `.agents/` of the Nexa Historian

| File | What |
| --- | --- |
| `plans/NEXA_HISTORIAN_SQL_PLAN.md` | The design of SQL in the historian: scope, storage, phases, what OPC UA, MES and the asset framework need |
| `rules/tsdb-rules.md` | Binding rules |
| `skills/tsdb-sql-development/SKILL.md` | How to add or change SQL: parser, planner, functions, tests against real TimescaleDB answers |
| `skills/tsdb-storage-development/SKILL.md` | How to change files, summaries, retention, edits, the service |
| `memory/MEMORY.md` | Decisions of the user |
| `memory/history.md` | What was done and why, the newest first |

The manual for users is the package's `README.md`. A phase that is finished updates the README, the status table of the plan and the history.

## The code today

| File | What |
| --- | --- |
| `lib/engine.js` | The core: tags, WAL, chunks, summaries, recovery, retention, reading |
| `lib/gorilla.js`, `chunk.js`, `layout.js` | The bytes: compression, a chunk with its CRC, a summary record |
| `lib/query.js`, `rollup.js`, `calendar.js` | JSON queries, aggregates in time order, calendar buckets |
| `lib/admin.js`, `backup.js` | Delete, compact, verify, backup and restore |
| `lib/worker.js`, `client.js` | The engine in a thread, and the side that talks to it |
| `lib/service.js`, `host.js`, `remote.js`, `wire.js`, `buffer.js` | The one historian process, its clients over TCP, store and forward |
| `lib/listener.js`, `spb.js`, `policy.js`, `settings.js` | Sparkplug B and the rules of what is stored |
| `nodes/` | Node-RED: only clients of the service |
