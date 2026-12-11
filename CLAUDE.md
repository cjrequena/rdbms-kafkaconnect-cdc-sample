# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this repo is

A runnable sample of **trigger-based CDC** from relational databases to Kafka using the Confluent **Kafka Connect JDBC Source connector**. There is no application code: `pom.xml` is an empty Maven shell and `src/` has no Java sources. Everything lives under `.docker/` (Compose stack, Connect image, SQL init scripts, connector configs). `README.md` is the detailed user-facing reference (troubleshooting, REST cheat sheet, end-to-end test) — keep it in sync when behavior changes.

## Commands

All Compose commands run from `.docker/`. Core services (broker, schema-registry, kafka-connect, kafbat-ui) always start; each database is a Compose **profile**.

```bash
cd .docker
docker compose --profile postgres up -d --build                    # Postgres only (fastest)
docker compose --profile oracle up -d --build                      # Oracle only
docker compose --profile postgres --profile oracle up -d --build   # both
docker compose --profile postgres --profile oracle down -v         # wipe everything (DB volumes + connector offsets)

# Redeploy a connector after editing its JSON (idempotent PUT /connectors/<name>/config)
./provision/scripts/deploy-connector.sh provision/connectors/postgres-cdc-source.json http://localhost:8083

# Verify connectors: each should be RUNNING with exactly ONE RUNNING task
curl -s 'localhost:8083/connectors?expand=status' | jq '.[].status | {name, connector: .connector.state, tasks: [.tasks[].state]}'

# Consume events
docker exec broker kafka-console-consumer --bootstrap-server broker:29092 \
  --topic cdc.postgres.change_tracking --from-beginning --property print.key=true --timeout-ms 10000
```

There is no build/lint/unit-test suite. "Testing" = the end-to-end flow in README: bring up a profile, run INSERT/UPDATE/DELETE on `orders` (via `docker exec -i postgres psql -U postgres` or sqlplus in the `oracle` container as `APP@FREEPDB1`), then consume the topic.

## Architecture

```
ORDERS --AFTER ROW trigger (same txn)--> CHANGE_TRACKING (outbox) --JDBC poll--> Kafka Connect --> topic cdc.<db>.<table>
```

- **Outbox table** `CHANGE_TRACKING` (`id`, `table_name`, `type`, `data_content_type`, `data` JSON, `data_base64`, `created_at`) is identical in shape across databases. A row trigger on `ORDERS` writes NEW image for insert/update, OLD for delete.
- **Connector** polls with `mode=timestamp+incrementing` on `(created_at, id)`; SMTs `ValueToKey` + `ExtractField$Key` make the Kafka key the change `id`. Topic = `topic.prefix` + table name (`cdc.postgres.change_tracking`, `cdc.oracle.CHANGE_TRACKING`).
- **Connector deployment**: each profile has a one-shot `connect-init-<db>` container that waits for Connect + DB health, then runs `deploy-connector.sh`. The connector **name is the JSON file name** (configs are flat, not `{name, config}` wrapped).
- **Secrets**: connector JSON uses `${env:VAR}` placeholders resolved by the worker's `EnvVarConfigProvider`; the env vars are passed to the `kafka-connect` service in `docker-compose.yml` from `.docker/.env`. New credentials must be added in both places.
- **Custom Connect image** (`kafka-connect/Dockerfile`): downloads the JDBC connector, removes its bundled Oracle/Postgres drivers and drops current ones into the **connector's own `lib/`** (plugin classloader isolation — drivers elsewhere on `plugin.path` cause `No suitable driver found`). All versions are pinned in `.docker/.env`.

## Invariants that cause silent failures if broken

These were the root causes of past "connector RUNNING but no events" bugs; preserve them when editing SQL or connector configs:

- `created_at` must be written in **UTC** by the DB (`clock_timestamp() AT TIME ZONE 'UTC'` / `SYS_EXTRACT_UTC(SYSTIMESTAMP)`), matching `db.timezone=UTC`. Local-time values look "in the future" and are skipped.
- Keep `timestamp.delay.interval.ms` (late-committing transactions are otherwise skipped forever) and the `(created_at, id)` index.
- `table.include.list` / `*.column.mapping` are **case-sensitive regexes on the fully qualified name**: `public\.change_tracking` vs `APP\.CHANGE_TRACKING` (Oracle columns upper-case, so SMT fields are `ID` vs `id`).
- Oracle init SQL must `ALTER SESSION SET CONTAINER = FREEPDB1` and create objects in the `APP` schema — never SYS/SYSTEM (triggers on SYS-owned tables fail with ORA-04089, visible only in the DB log).
- Oracle needs `numeric.mapping=best_fit` and `NUMBER(18,0)` ids, otherwise ids arrive as base64 Decimal bytes.
- Init scripts only run on an **empty volume**: after changing `provision/*/01_init.sql`, `down -v`. Recreating tables without resetting connector offsets can leave the stored offset ahead of new rows.

## Adding a database

Add a profiled DB service + init script with the same `CHANGE_TRACKING` shape and UTC `created_at`; add its JDBC driver to the connector `lib/` in the Dockerfile if not bundled (bundled: Postgres, Oracle, SQL Server, jTDS, SQLite); add `provision/connectors/<db>-cdc-source.json` and a `connect-init-<db>` service. See README for a MySQL example.

## Repo notes

`.claude/` is gitignored, so files there (including project skills) are not committed.
