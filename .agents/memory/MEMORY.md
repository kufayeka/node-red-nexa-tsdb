# Decisions of the user

- **2026-12-30 Order of the work.** F0 to F5 first. Events will get the model of the historian and SQL of their own later: on hold until F5 is done. Grafana, DBeaver and Power BI (F6) are on hold too.
- **2026-12-30 The asset framework goes over OPC UA.** Assets are an OPC UA server, the event system uses OPC UA too, methods and the rest later. Open: where events with a start and a stop live (plan part 6, proposed: the event engine, shown by the server).
- **2026-12-30 SQL in the TSDB itself.** The historian runs SQL with exactly TimescaleDB's syntax, only what time series need: fetching, aggregation, sampling, editing, deletion. Not SQLite beside it, and nothing invented.
- **2026-12-30 The purpose.** Nexa TSDB is the historian for industrial IoT, later an asset framework in the manner of PI AF. It also has to serve OPC UA and the MES.
- **2026-12-30 Size.** Thousands of tags, kept for more than a year.
- **2026-12-30 Tag values must be reachable with SQL** for the MES.
- **2026-10-13 Sparkplug B is recorded by the service with its own rules.** The historian properties of a metric are not read.
- **2026-10-12 One historian for an application, like PI.** Its own process, started by Node-RED; the nodes are only clients; no "create database".
- **2026-10-07 The core is pure**: time, tag, value. Assets, events and their meaning are layers above.
