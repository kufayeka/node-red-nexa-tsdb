---
name: tsdb-storage-development
description: Changing how the Nexa Historian stores data - WAL, chunks, Gorilla, summaries, recovery, retention, format version and migration, late values, corrections, quality, backup, the service and its protocol. Use for any change in lib/engine.js, admin.js, backup.js, worker.js, service.js, for data loss, corruption, disk usage, or data that cannot be found.
---

# Storage of the Nexa Historian

Read first: `rules/tsdb-rules.md` parts 1, 2 and 5, the comment at the top of `lib/engine.js`, and "Reliability" in the README.

## How it works, in short

A value goes to the WAL, then into the open chunk in memory. A checkpoint writes chunks to `seg/`, their summaries to `idx/<id>.r0` (chunk), `.r1` (hour), `.r2` (day), syncs, and only
then deletes the WAL. After a crash the last two segments are checked, the summaries are built again from them, and the WAL is replayed.

What everything rests on:

- The index records of a series are in the order of time, and so are the values in a chunk.
- `raw()` finds a chunk **only** through `.r0`. No index record means no values, even when the segment is there.
- One value for a series and a millisecond.
- A chunk never crosses a segment (1 hour).
- A summary that was used is never checked against its values again, except by `verify`.

## Changing something

1. **Say which file changes and what a crash leaves** after every single write, sync, rename and delete. Write it into the comment.
2. **Does a byte layout change?** Then: a new format version, a migration, and a small database of the old version kept in `test/fixtures/`. Migrating is restartable and leaves the old files until the new ones are committed.
3. **Write the test against the model first** (`fuzz.test.js`, `rollup.test.js` and `test/soak/model.js` show how).
4. **Crash it**: the hook `TSDB_TEST_FAULT`, `fault.test.js` for a file system that fails, `SIGKILL` of a real process.
5. **Check all the ways to read**: `raw`, buckets at every level, `last`, `pointBefore`, after a checkpoint, after reopening, after a retention pass, after a backup and restore.
6. Update "Layout", "Reliability" and "Capacity planning" in the README.

## Corrections and late values (F4)

- Edits go to the WAL first, then beside the chunks. Reading merges them; every reader does, also `pointBefore`, `last` and the state aggregates.
- A summary whose period has an edit is not used, on all three levels, and also for the period **after** it: `inc` and the integrals bridge to the next value.
- Changing the last value of a chunk changes `first`, `last`, `inc` and the integrals of its neighbours' bridge. Test edits on the first and the last value of a chunk, an hour and a day.
- Merging uses the way of `deleteRange`: aside, one line in `ops.log`, rename.
- An edit in the open hour, in the open chunk, on a value that is still in the WAL, and behind the raw retention are four different cases.

## Traps

- **Retention has several clocks**: raw values, chunk summaries, hours and days. Test on data of 800 and 100 days ago after a retention pass (`oldage.test.js`): most tests use young data and never see it.
- **Old hours and days cannot be made again.** Their chunks have no summary any more. Whatever rebuilds a level must keep what is older than the first chunk summary (`levelFrom`).
- **Windows refuses to rename over an open file.** Use `lib/fsx.js` and close our own handles first.
- **A segment is shared by all series.** One series with a long `raw` keeps the files of all.
- **Text series**: the dictionary only grows. No unique ids, no free text.
- **The clock can go back.** What is older than the last value is late, also when the clock is the reason.
- **A file for every series and level**: 10 000 series are 30 000 files. Think of opening, of handles and of antivirus.
- **The worker is one thread.** Work that takes long is cut into pieces with a time budget, like `retention(now, budgetMs)`.
- **A new call of the service** needs `wire.js`, `service.js`, `remote.js` and `client.js`; a client of the old version must get a clear error.

## Which tests

Run the related suites while working. For a change in the engine or the format run all of `npm test` in the background, then `npm run fuzz` and `npm run fault`. The soak (`npm run soak:gen`,
`soak:verify`) after changes to reading, summaries or retention.

## Before it is done

- [ ] Random test against the model with 0 differences, seed in the output
- [ ] Killed at every step, opened again, `verify` finds nothing
- [ ] A database of every earlier version opens
- [ ] Size on disk and speed measured before and after
- [ ] README, history
