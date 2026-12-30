# Rules of the Nexa Historian (binding)

## 1. Data
1. **Never a wrong answer without saying so.** Damaged, cut off, past the retention, over a limit: an error or a mark in the answer, never fewer rows in silence.
2. **An answer means "on disk".** A write is confirmed only after its WAL is synced.
3. **A summary equals its values.** Whatever changes a value also changes the chunk, hour and day summaries, or marks them as not to be used, in the same commit.
4. **A crash at any step leaves the old state or the new one.** Changes of files are written aside, synced, committed by one record, then renamed.
5. **A refused value is counted with its reason.** Nothing is dropped, rounded or converted in silence.
6. **What the summaries answer and what the raw values answer is the same.** Every aggregate is tested on both ways.

## 2. Files
1. From F0 on the format has a version. A change of any byte layout raises it and brings a migration, tested with a kept database of every earlier version.
2. A newer unknown version is refused before anything is written.
3. The core (`engine.js` and below) knows series, time and value. It knows no SQL, asset, event, Sparkplug or OPC UA.

## 3. SQL
1. **The syntax is PostgreSQL's and TimescaleDB's. Nothing is invented**: no function, keyword or option of our own. What Timescale cannot say is done outside of SQL.
2. **The meaning counts as well.** The same query on the same data gives the same answer as a real TimescaleDB. Differences that cannot be avoided are in one table of the README, and are refused rather than answered differently.
3. The right answers are **recorded from a real TimescaleDB**, never written by hand from memory or from what our code gives.
4. Not supported means an error with the position and the name of what is not supported, before anything is read or changed.
5. Values are parameters. No text is glued into SQL, in no node, screen or example.
6. Every query has limits for values, memory, rows and time. SQL never delays recording.
7. Clean room: from the public documentation and the behaviour. No code is copied from TimescaleDB, its Toolkit, PostgreSQL or another parser.
8. No new dependency without asking the user.

## 4. The service
1. One historian for an application, one process holds the folder. The nodes of Node-RED are clients, without logic of the core.
2. There is no "create database" for users.
3. Reading and changing need different permissions. A correction records who and when.

## 5. Tests
1. Every change has a test in `npm test`, written so that it fails without the change. A test is never weakened or deleted to pass.
2. Storage: against a simple model, with random data, through checkpoints, reopening and crashes. The seed is printed.
3. Never port 18930, never `data/` or `coba/`, never a real broker or PLC. Own free port, own folder, everything closed and removed in `finally`.
4. The user's PostgreSQL server only after asking, in a scratch database that is removed.
5. Numbers about speed and size say how they were measured. A target is called a target.

## 6. Working
1. Read the decisions in `memory/MEMORY.md` first. A design is agreed with the user before its phase is built.
2. Every change has an entry at the top of `memory/history.md`: why, what, choices, tests.
3. Code: readable names, whole-sentence comments that say why.
4. What the user sees is in simple words. Answers to the user in Indonesian; code, screens and these files in English.
5. Commit and push only when asked, author `kufayeka`, without AI attribution. Never the root repository.
