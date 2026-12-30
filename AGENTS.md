# Working on `@kufayeka/node-red-tsdb-engine` (the Nexa Historian)

Read in this order before you change anything:

1. [.agents/README.md](.agents/README.md): what is where.
2. [.agents/memory/MEMORY.md](.agents/memory/MEMORY.md): what the user decided. Never undone without asking.
3. The top entries of [.agents/memory/history.md](.agents/memory/history.md): the state of the work.
4. [.agents/rules/tsdb-rules.md](.agents/rules/tsdb-rules.md): binding.
5. The skill of the work: [SQL](.agents/skills/tsdb-sql-development/SKILL.md) or [storage](.agents/skills/tsdb-storage-development/SKILL.md).
6. [.agents/plans/NEXA_HISTORIAN_SQL_PLAN.md](.agents/plans/NEXA_HISTORIAN_SQL_PLAN.md): the design and its phases.

The five that cost the most when broken: never a wrong answer without saying so; the SQL is TimescaleDB's, nothing invented; tests never use port 18930 or
the user's `data/` or `coba/`; every change has a test and a history entry; commits are by `kufayeka`, without AI attribution, and only when asked.
