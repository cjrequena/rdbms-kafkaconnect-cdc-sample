# rdbms-kafkaconnect-cdc-sample

Trigger-based **Change Data Capture (CDC)** from any relational database to **Apache Kafka** using the
**Kafka Connect JDBC Source connector**. Ready-to-run examples are included for **PostgreSQL** and **Oracle**.
Any database with a JDBC driver (MySQL/MariaDB, SQL Server, Db2, …) follows the same pattern.

## Table of contents

- [How it works](#how-it-works)
- [Trigger-based CDC vs log-based CDC (Debezium)](#trigger-based-cdc-vs-log-based-cdc-debezium)
- [Project layout](#project-layout)
- [Prerequisites](#prerequisites)
- [Quick start](#quick-start)
- [Services and ports](#services-and-ports)
- [Data model](#data-model)
- [End-to-end test](#end-to-end-test)
- [Connector configuration](#connector-configuration)
- [Kafka Connect REST cheat sheet](#kafka-connect-rest-cheat-sheet)
- [Troubleshooting: "connector is RUNNING but no events arrive"](#troubleshooting-connector-is-running-but-no-events-arrive)
- [Adding another database](#adding-another-database)
- [Limitations and production notes](#limitations-and-production-notes)
- [Versions](#versions)

## How it works

```
 ┌──────────────── Relational DB (Postgres / Oracle / …) ───────────────┐
 │                                                                      │
 │  INSERT / UPDATE / DELETE                                            │
 │          │                                                           │
 │          ▼                                                           │
 │   ┌──────────────┐  AFTER ROW trigger   ┌──────────────────────────┐ │
 │   │    ORDERS    │ ───────────────────► │     CHANGE_TRACKING      │ │
 │   └──────────────┘  (same transaction)  │  id, type, data (JSON),  │ │
 │                                         │  data_base64, created_at │ │
 │                                         └────────────┬─────────────┘ │
 └──────────────────────────────────────────────────────┼───────────────┘
                                                        │ JDBC polling (every 1 s)
                                                        │ mode = timestamp+incrementing
                                                        ▼
                                    ┌──────────────────────────────────┐
                                    │  Kafka Connect                   │
                                    │  JdbcSourceConnector             │
                                    │  + ValueToKey / ExtractField SMT │
                                    └────────────────┬─────────────────┘
                                                     │ JSON, key = change id
                                                     ▼
                                    ┌──────────────────────────────────┐
                                    │  Kafka topics                    │
                                    │   cdc.postgres.change_tracking   │
                                    │   cdc.oracle.CHANGE_TRACKING     │
                                    └────────────────┬─────────────────┘
                                                     ▼
                                           downstream consumers
```

1. An `AFTER INSERT OR UPDATE OR DELETE … FOR EACH ROW` trigger on the business table (`ORDERS`) writes one row
   per change into `CHANGE_TRACKING`. It does this **in the same transaction**, so a change event exists only if
   the business change committed (transactional outbox).
2. The JDBC Source connector polls `CHANGE_TRACKING` with `mode=timestamp+incrementing`. It reads rows newer than
   the last `(created_at, id)` it committed to its offsets.
3. Each row becomes one Kafka record. The value is the row as JSON. The key is the change `id`.

## Trigger-based CDC vs log-based CDC (Debezium)

|                        | Trigger + JDBC source (this repo)                  | Log-based (Debezium)                                      |
|------------------------|----------------------------------------------------|-----------------------------------------------------------|
| DB privileges / setup  | Normal user, a table and a trigger                 | Logical replication / LogMiner / supplemental logging     |
| Works with any RDBMS   | Yes, anything with a JDBC driver                   | Only DBs with a Debezium connector                        |
| Event shape            | You design it (outbox-style payload)               | Raw row-level before/after images                         |
| Write overhead         | One extra insert per change                        | None on the write path                                    |
| Latency                | Poll interval + `timestamp.delay.interval.ms`      | Sub-second                                                |
| Deletes / before image | Only what the trigger writes                       | Built in                                                  |

Choose this approach when you can't get replication/LogMiner privileges, when you want a curated event payload
(outbox pattern), or when you need one approach that works for every database.

## Project layout

```
.docker/
├── .env                                  # versions, credentials, healthcheck timings
├── docker-compose.yml                    # core stack + one profile per database
├── kafka-connect/Dockerfile              # Connect worker with the JDBC connector + current drivers baked in
└── provision/
    ├── connectors/
    │   ├── postgres-cdc-source.json      # flat connector config (connector name = file name)
    │   └── oracle-cdc-source.json
    ├── postgres/01_init.sql              # ORDERS, CHANGE_TRACKING, trigger (runs on first start)
    ├── oracle/01_init.sql
    └── scripts/deploy-connector.sh       # idempotent PUT /connectors/<name>/config
```

## Prerequisites

- Docker with Compose v2 (`docker compose`). Give Docker Desktop at least **8 GB RAM** and **~15 GB disk**.
- Optional: `jq` and `psql` / `sqlplus` on the host. Every command below also works through `docker exec`.

All images are multi-arch, so they run natively on Apple Silicon. Oracle uses the community image
[`gvenzl/oracle-free`](https://hub.docker.com/r/gvenzl/oracle-free) (Oracle Database 23ai Free). It needs **no Oracle
registry login** and no amd64 emulation.

## Quick start

```bash
cd .docker

# PostgreSQL only (fastest)
docker compose --profile postgres up -d --build

# Oracle only
docker compose --profile oracle up -d --build

# Both
docker compose --profile postgres --profile oracle up -d --build
```

Each database profile also starts a one-shot `connect-init-<db>` container. It waits until Kafka Connect and the
database are healthy, then registers that database's connector. Check it with:

```bash
docker compose ps -a
docker logs connect-init-postgres      # or connect-init-oracle
```

Stop the stack and remove all data, including the database volumes and connector offsets:

```bash
docker compose --profile postgres --profile oracle down -v
```

> The SQL init scripts only run when a database volume is **empty**. After you change them, run `down -v`.

## Services and ports

| Service         | URL / host port                         | Notes                                             |
|-----------------|-----------------------------------------|---------------------------------------------------|
| Kafka broker    | `localhost:9092` (in Docker: `broker:29092`) | KRaft, single node                           |
| Schema Registry | http://localhost:8081                   | only used if you switch to Avro/Protobuf          |
| Kafka Connect   | http://localhost:8083                   | REST API                                          |
| kafbat UI       | http://localhost:8080                   | topics, messages, connectors                      |
| PostgreSQL      | `localhost:5432`, db `postgres`         | `postgres` / `postgres`                           |
| Oracle          | `localhost:1521`, service `FREEPDB1`    | app schema `APP` / `AppPassword123`; `SYSTEM` / `MySecurePassword123` |

Credentials are in [`.docker/.env`](.docker/.env). Connector configs never contain passwords: they use
`${env:…}` placeholders, which the Connect worker resolves through `EnvVarConfigProvider`.

### Connecting with a SQL client

| Field         | PostgreSQL  | Oracle                          |
|---------------|-------------|---------------------------------|
| Host / Port   | `localhost:5432` | `localhost:1521`           |
| Database      | `postgres`  | Service name **`FREEPDB1`** (not a SID) |
| User          | `postgres`  | `APP`                           |
| Password      | `postgres`  | `AppPassword123`                |
| JDBC URL      | `jdbc:postgresql://localhost:5432/postgres` | `jdbc:oracle:thin:@//localhost:1521/FREEPDB1` |

> **Oracle SQL Developer / DBeaver / IntelliJ often have autocommit OFF.** Changes you don't `COMMIT` are visible
> in your own session but **never** reach Kafka. See [Troubleshooting](#troubleshooting-connector-is-running-but-no-events-arrive).

## Data model

The same model is used for every database. Full DDL: [`postgres/01_init.sql`](.docker/provision/postgres/01_init.sql),
[`oracle/01_init.sql`](.docker/provision/oracle/01_init.sql).

`CHANGE_TRACKING` (the outbox table):

| Column              | Type                       | Description                                                   |
|---------------------|----------------------------|---------------------------------------------------------------|
| `id`                | bigint / `NUMBER(18,0)` identity | Monotonic id. Used as the **incrementing** column and the Kafka key |
| `table_name`        | varchar                    | Source table (`ORDERS`)                                       |
| `type`              | varchar                    | `INSERT` / `UPDATE` / `DELETE`                                |
| `data_content_type` | varchar                    | `application/json`                                            |
| `data`              | JSONB / CLOB `IS JSON`     | Row image: NEW for insert/update, OLD for delete              |
| `data_base64`       | text / CLOB                | `data` base64-encoded (single line)                           |
| `created_at`        | timestamp(6), **UTC**      | Used as the **timestamp** column                              |

`created_at` is always written in UTC by the database (`now() AT TIME ZONE 'UTC'` / `SYS_EXTRACT_UTC(SYSTIMESTAMP)`),
and the connector runs with `db.timezone=UTC`. So the result doesn't depend on the client's or server's time zone.

## End-to-end test

### 1. Check that the connectors are running

```bash
curl -s localhost:8083/connectors?expand=status | jq '.[].status | {name, connector: .connector.state, tasks: [.tasks[].state]}'
```

Each connector should be `RUNNING` with **one** `RUNNING` task.

### 2. Make some changes

PostgreSQL:

```bash
docker exec -i postgres psql -U postgres <<'SQL'
INSERT INTO orders (customer_id, total_amount) VALUES (101, 150.00);
UPDATE orders SET status = 'SHIPPED', total_amount = 175.00 WHERE customer_id = 101;
DELETE FROM orders WHERE customer_id = 101;
SELECT id, type, created_at, data FROM change_tracking ORDER BY id;
SQL
```

(`psql` runs in autocommit mode. In a GUI client, run `COMMIT`.)

Oracle:

```bash
docker exec -i oracle sqlplus -s APP/AppPassword123@FREEPDB1 <<'SQL'
INSERT INTO ORDERS (CUSTOMER_ID, TOTAL_AMOUNT) VALUES (101, 150.00);
UPDATE ORDERS SET STATUS = 'SHIPPED', TOTAL_AMOUNT = 175.00 WHERE CUSTOMER_ID = 101;
DELETE FROM ORDERS WHERE CUSTOMER_ID = 101;
COMMIT;
SELECT ID, TYPE, CREATED_AT FROM CHANGE_TRACKING ORDER BY ID;
SQL
```

### 3. Consume the events

Events show up about 5–6 s after the commit (`timestamp.delay.interval.ms` + `poll.interval.ms`).

```bash
docker exec broker kafka-console-consumer --bootstrap-server broker:29092 \
  --topic cdc.postgres.change_tracking --from-beginning \
  --formatter-property print.key=true --timeout-ms 10000

docker exec broker kafka-console-consumer --bootstrap-server broker:29092 \
  --topic cdc.oracle.CHANGE_TRACKING --from-beginning \
  --formatter-property print.key=true --timeout-ms 10000
```

Example record (key `1`):

```json
{"id":1,"table_name":"ORDERS","type":"INSERT","data_content_type":"application/json",
 "data":"{\"id\": 1, \"notes\": null, \"status\": \"PENDING\", \"currency\": \"USD\", ...}",
 "data_base64":"eyJpZCI6IDEsICJub3RlcyI6IG51bGws...","created_at":1765450000123}
```

Oracle records have the same shape, with upper-case field names (`ID`, `TYPE`, `DATA`, …) because Oracle
returns unquoted identifiers in upper case. Add a `ReplaceField` SMT with `renames` if you need identical
field names across databases.

You can also browse the messages in kafbat UI: http://localhost:8080 → *Topics*.

## Connector configuration

Reference: [JDBC Source connector configuration](https://docs.confluent.io/kafka-connectors/jdbc/current/source-connector/source_config_options.html).
These settings matter most:

| Property                          | Value                                   | Why                                                                                                  |
|-----------------------------------|-----------------------------------------|------------------------------------------------------------------------------------------------------|
| `table.include.list`              | `public\.change_tracking` / `APP\.CHANGE_TRACKING` | Regex on the **fully qualified** table name. Replaces the legacy `table.whitelist` + `schema.pattern`. |
| `mode`                            | `timestamp+incrementing`                | Picks up new rows reliably, even when several rows share a timestamp                                 |
| `timestamp.columns.mapping`       | `<table regex>:[created_at]`            | Timestamp column per table (replaces `timestamp.column.name`)                                         |
| `incrementing.column.mapping`     | `<table regex>:id`                      | Incrementing column per table (replaces `incrementing.column.name`)                                  |
| `db.timezone`                     | `UTC`                                   | Must match the time zone `created_at` is written in                                                  |
| `timestamp.delay.interval.ms`     | `5000`                                  | Waits before reading rows, so transactions that commit late with an earlier `created_at` are not skipped |
| `poll.interval.ms`                | `1000`                                  | Poll frequency                                                                                       |
| `numeric.mapping`                 | `best_fit`                              | Oracle `NUMBER(p,0)` with p ≤ 18 → `int64`. Without it (or with p ≥ 19) ids arrive as base64 Decimal bytes, e.g. `"Ag=="` |
| `topic.prefix`                    | `cdc.<db>.`                             | Topic = prefix + table name                                                                          |
| `transforms`                      | `ValueToKey` + `ExtractField$Key`       | Kafka key = change `id`                                                                              |

To redeploy after you edit a config (this is idempotent):

```bash
cd .docker
./provision/scripts/deploy-connector.sh provision/connectors/postgres-cdc-source.json http://localhost:8083
```

## Kafka Connect REST cheat sheet

`C=postgres-cdc-source` (or `oracle-cdc-source`)

```bash
curl -s localhost:8083/connector-plugins | jq '.[].class'      # installed plugins
curl -s localhost:8083/connectors | jq                          # list
curl -s localhost:8083/connectors/$C/status | jq                # status (+ task stack trace if FAILED)
curl -s localhost:8083/connectors/$C/config | jq                # config
curl -s localhost:8083/connectors/$C/offsets | jq               # committed source offsets
curl -s -X POST "localhost:8083/connectors/$C/restart?includeTasks=true&onlyFailed=false"
curl -s -X PUT  localhost:8083/connectors/$C/pause
curl -s -X PUT  localhost:8083/connectors/$C/resume
curl -s -X PUT  localhost:8083/connectors/$C/stop               # stop (needed before resetting offsets)
curl -s -X DELETE localhost:8083/connectors/$C/offsets          # reset offsets → re-read the whole table
curl -s -X DELETE localhost:8083/connectors/$C                  # delete

docker logs -f kafka-connect
docker exec broker kafka-topics --bootstrap-server broker:29092 --list
```

## Troubleshooting: "connector is RUNNING but no events arrive"

None of these causes produce an error. Check them in this order:

1. **The change was never committed.** SQL Developer and many IDE clients have autocommit **off**. You see the
   row in `CHANGE_TRACKING` in your own session, but the connector's session can't. Run `COMMIT`.
2. **The table isn't where the connector looks.**
   - `curl -s localhost:8083/connectors/$C/status` should show **one task**. Zero tasks, or the log line
     `No tables were found`, means `table.include.list` doesn't match. The regex is case-sensitive and matches
     the fully qualified name (Oracle: `APP\.CHANGE_TRACKING`, Postgres: `public\.change_tracking`).
   - Oracle: don't create application tables as `SYS` / `SYSTEM`, or in the root container (`CDB$ROOT` / `XE`)
     instead of the PDB (`FREEPDB1` / `XEPDB1`). Triggers on SYS-owned tables fail with **ORA-04089**, and that
     failure only shows in the database log. Init scripts in the official Oracle images run as SYS in the
     root container unless they `ALTER SESSION SET CONTAINER`.
3. **Time zone skew.** The connector only reads rows with `created_at < DB now() − delay`, compared in
   `db.timezone`. If `created_at` is written in a client's local zone (for example `CURRENT_TIMESTAMP` into a Postgres
   `TIMESTAMP` column from a UTC+1 laptop), rows look like they are "in the future" and are skipped until the clock
   catches up. Always write UTC (see [Data model](#data-model)).
4. **Late commits.** Without `timestamp.delay.interval.ms`, a long transaction can commit rows with a
   `created_at` older than the offset the connector already stored. Those rows are skipped **forever**.
5. **Old offsets.** After you recreate the tables, the stored offset (`created_at`, `id`) may be ahead of the new rows.
   Stop the connector and reset its offsets (see the cheat sheet), or run `docker compose down -v`.
6. **Driver not visible to the connector.** JDBC drivers must be in the connector's own `lib/` folder (this
   repo's Dockerfile puts them there). Jars dropped elsewhere on `plugin.path` sit in a different classloader and
   give `No suitable driver found`.

Useful logs:

```bash
docker logs kafka-connect 2>&1 | grep -iE 'jdbc|error|warn' | tail -50
docker logs oracle   2>&1 | grep -iE 'ORA-|error' | tail
docker logs postgres 2>&1 | tail
```

## Adding another database

1. Add a database service with its own profile to `docker-compose.yml`. Mount an init script that creates
   `CHANGE_TRACKING` and the trigger with the same columns, and write `created_at` in UTC.
2. If the connector doesn't already bundle the JDBC driver (it bundles PostgreSQL, Oracle, SQL Server, jTDS and
   SQLite), download it into the connector's `lib/` folder in `kafka-connect/Dockerfile`.
3. Add `provision/connectors/<db>-cdc-source.json`, plus a `connect-init-<db>` service that deploys it.

Example for MySQL 8 (the driver is not bundled: add `com.mysql:mysql-connector-j` to the Dockerfile):

```json
{
  "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
  "connection.url": "jdbc:mysql://mysql:3306/app",
  "connection.user": "${env:MYSQL_USER}",
  "connection.password": "${env:MYSQL_PASSWORD}",
  "table.include.list": "app\\.change_tracking",
  "mode": "timestamp+incrementing",
  "timestamp.columns.mapping": "app\\.change_tracking:[created_at]",
  "incrementing.column.mapping": "app\\.change_tracking:id",
  "db.timezone": "UTC",
  "timestamp.delay.interval.ms": "5000",
  "topic.prefix": "cdc.mysql."
}
```

## Limitations and production notes

- **The outbox grows forever.** Purge processed rows periodically (for example, delete rows older than N days), or
  partition the table by `created_at`.
- **Polling adds latency** (poll interval + delay). It also adds load: keep the `(created_at, id)` index.
- **At-least-once delivery.** After a restart the connector can re-send the last batch. Consumers should
  de-duplicate on the record key (`id`).
- **Ordering.** Topics have 1 partition here, so all changes are in order. With more partitions, key by the
  business id (e.g. order id) to keep per-entity ordering.
- **Payload size.** The Oracle trigger builds JSON in a `VARCHAR2(4000)`. Use `CLOB` / `DBMS_LOB` for larger rows.
- **Security.** The credentials in `.env` are for local use only. In production, use a secrets backend config provider
  (Vault, AWS Secrets Manager, files) and a dedicated read-only DB user for the connector.

## Versions

| Component                      | Version              |
|--------------------------------|----------------------|
| Confluent Platform (Kafka 4.x) | 8.4.1                |
| Kafka Connect JDBC             | 10.9.10              |
| PostgreSQL JDBC driver         | 42.7.15              |
| Oracle JDBC driver (`ojdbc17`) | 23.26.4.0.0          |
| PostgreSQL                     | 19                   |
| Oracle Database Free (23ai)    | 23.26.4              |
| kafbat UI                      | v1.5.1               |

To upgrade, change the version in `.docker/.env`, then run `docker compose … up -d --build`.

## License

See [LICENSE](LICENSE).
