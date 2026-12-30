# History of the Nexa Historian, the newest first

Older work is in the git log and in the workspace's `.agents/memory/history.md`.

## 2026-12-30 A database that is older than a year

- **Why:** the user keeps values for more than a year. Trying that out showed that raw points were lost to reading after `indexDays`; looking for more of the kind found five others.
- **What:** the table in part 2.1 of the plan. `retention` (chunk summaries live as long as the raw points, and those of a tag's last day stay), `verify` / `repair` (`levelFrom` in `admin.js`), `pointBefore` and `last`, `sink.lost` and `clippedFrom`.
- **Also:** points of the open chunk count whatever their age; before, a bucket left them out when they were older than the raw keep.
- **Changed meaning:** `clippedFrom` now also appears when buckets are finer than what is kept. An answer with `format: "rows"` still cannot say it.
- **Tests:** `oldage.test.js`, 6 tests. `compact.test.js` and `winfs.test.js` use a shorter raw keep now: they had raw points of 100 years and summaries of one, which is what was wrong.

## 2026-12-30 Design of SQL with TimescaleDB's syntax; rules and skills

- **Why:** the user wants the TSDB to be asked and edited with SQL, for OPC UA, the MES and an asset framework.
- **What:** `plans/NEXA_HISTORIAN_SQL_PLAN.md`, `rules/tsdb-rules.md`, the skills `tsdb-sql-development` and `tsdb-storage-development`. No code was changed.
- **Not checked:** the Timescale syntax marked *(check)*; no real TimescaleDB was asked.
