# Source files

| File | Purpose |
|------|---------|
| `main.rs` | CLI (`--config`, `--plain`, `--secrets-file`), tracing init, entry point |
| `config.rs` | YAML config parsing (serde), mandatory `timezone:` validation, publication/slot/table naming, `server:`/`role:` → `PgEndpoint`/`ChEndpoint` resolution |
| `secrets.rs` | Secrets file reader (`KEY=VALUE`), strict: missing file/key or malformed line is fatal |
| `orchestrator.rs` | Diff report, create tables, parallel initial loads with progress monitoring, snapshot LSN, partial load detection, drain CDC, post-CDC integrity check |
| `cdc.rs` | Replication protocol: start slot, read WAL, multi-table message routing, drain to target LSN |
| `clickhouse.rs` | HTTP(S) client (custom CA via `CH_<S>_CA_CERT`; pins `session_timezone` on every request), CdcBatch accumulator (source position columns when `emit_lsn`), TSV escaping, DateTime type-string timezone pinning |
| `pg.rs` | Thin libpq wrapper: `execute(sql)` and `query(sql) → Vec<Vec<String>>`; `conninfo()` quotes every value |
| `journal.rs` | Lifecycle journal `<db>._pg2ch_journal`: run/reload/truncate/recreate events, fail-closed, written before the act |
| `pgoutput.rs` | Binary pgoutput protocol parser (Relation/Insert/Update/Delete/Begin/Commit) |
| `types.rs` | PG→CH type conversion: text mode, binary wire format, numeric. Timestamps are forwarded verbatim — ClickHouse resolves them |

## pg2ch_diff (validation tool)

| File | Purpose |
|------|---------|
| `src/bin/pg2ch_diff/main.rs` | CLI (`--config`, `--plain`, `--secrets-file`, `--skip-snapshot`, `--keep-snapshot`), summary output |
| `src/bin/pg2ch_diff/config.rs` | Diff-specific YAML config: per-table diff levels, temp_database, decimal_tolerance |
| `src/bin/pg2ch_diff/diff.rs` | Diff engine: snapshot PG via `postgresql()`, chunked `FULL JOIN` + `sipHash64`, rounding drilldown |
| `src/bin/pg2ch_diff/col_types.rs` | Type-aware stringify expressions: float bit-masking, timestamp normalization, NULL handling |

## YAML config

One file per mirror in `mirrors/`. Example:

```yaml
mirror_name: cstat     # used for publication/slot naming: pg2ch_cstat
store_naive_timestamps_as_timezone: UTC   # defaults to UTC

source:                # host/port/user/password come from the secrets file
  server: pg_main        # PG_PG_MAIN_HOST, _PORT, [_SSLMODE]
  role: replication      # PG_PG_MAIN_REPLICATION_USER, _PASSWORD
  database: mydb
  schema: cstat

destination:
  server: ch_main        # CH_CH_MAIN_HOST, _PORT, _SECURE, [_CA_CERT]
  role: writer           # CH_CH_MAIN_WRITER_USER, _PASSWORD
  database: mydb_mirror

settings:
  batch_size: 1000           # CDC batch size before flush
  flush_interval_secs: 5     # max seconds between flushes
  parallel_loads: 2          # concurrent initial load threads
  binary: false              # pgoutput binary mode (PG 14+)
  ch_timeout_secs: 21600     # HTTP timeout for CH queries (6h for large tables)

tables:
  - table_a
  - name: table_b
    emit_lsn: true           # fill _pg2ch_lsn / _pg2ch_change_lsn (README "Source position columns")
  # - table_c              # commented = excluded
```

Secrets file: see README "Credentials". Literal `host`/`port`/`user`/`password`
in a section is the deprecated transition form, warned on every run; a section
must use exactly one of the two forms. Remove the legacy form once no deployed
config uses it.
