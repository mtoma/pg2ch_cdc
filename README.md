# pg2ch_cdc

rsync-like PostgreSQL to ClickHouse CDC replicator. Runs once, syncs everything, exits.

```
PostgreSQL ──► pg2ch_cdc ──► ClickHouse
```

---

# Usage

## What it does

```bash
pg2ch_cdc --config mirrors/my_mirror.yaml
```

1. Connects to PostgreSQL and ClickHouse
2. Validates all source tables have primary keys
3. Creates publication and replication slot if missing
4. For each table, compares source and destination:
   - Missing in ClickHouse → auto-create table
   - Empty in ClickHouse → initial bulk load
   - Partial load detected → truncate and reload
   - Already loaded → skip to CDC
5. Applies all pending changes (inserts, updates, deletes) from the WAL
6. Exits

Run it on a schedule. Every run picks up where the last one left off. Safe to kill mid-run.

## Quick start

### Configure

Create a YAML config in `mirrors/`:

```yaml
mirror_name: my_mirror
store_naive_timestamps_as_timezone: UTC   # defaults to UTC; see "Timestamps and timezones"

source:
  server: pg_main          # PG_PG_MAIN_* keys in the secrets file
  role: replication        # PG_PG_MAIN_REPLICATION_USER / _PASSWORD
  database: my_database
  schema: public

destination:
  server: ch_main          # CH_CH_MAIN_* keys in the secrets file
  role: writer             # CH_CH_MAIN_WRITER_USER / _PASSWORD
  database: my_ch_database

settings:
  batch_size: 100000         # CDC rows per HTTP POST to ClickHouse before flush
  flush_interval_secs: 30    # max seconds a batch can sit before flush (must be < wal_sender_timeout)
  parallel_loads: 2          # concurrent initial load threads
  binary: false              # pgoutput binary mode (PG 14+)
  ch_timeout_secs: 21600     # HTTP timeout for long-running loads

tables:
  - users
  - orders
  - name: products       # map form, for per-table options
    emit_lsn: true       # fill the source position columns (see below)
```

A table entry is a bare name or a map with `name:` and options; unknown keys
are rejected, and a table may be listed only once.

### Credentials

Hosts, ports, TLS settings, users and passwords never go in the YAML. The
config names a logical `server:` and a `role:`, and both are looked up in a
secrets file of `KEY=VALUE` lines (`#` comments allowed). Point at it with
`--secrets-file PATH`, or `PG2CH_SECRETS_FILE=PATH`. There is no default path.

```ini
# PostgreSQL server "pg_main"
PG_PG_MAIN_HOST=pg-host
PG_PG_MAIN_PORT=5432
PG_PG_MAIN_SSLMODE=verify-full            # optional; libpq default otherwise
PG_PG_MAIN_REPLICATION_USER=replication_user
PG_PG_MAIN_REPLICATION_PASSWORD=secret

# ClickHouse server "ch_main"
CH_CH_MAIN_HOST=ch-host
CH_CH_MAIN_PORT=8443
CH_CH_MAIN_SECURE=true                    # true = HTTPS, false = HTTP; required
CH_CH_MAIN_CA_CERT=/etc/ssl/my-ca.pem     # required when SECURE=true
CH_CH_MAIN_WRITER_USER=default
CH_CH_MAIN_WRITER_PASSWORD=secret
```

Server and role names are upper-cased into the key. A missing file, a missing
key or a malformed line stops the run and names what is missing. There are no
fallback values, because a fallback is how a stale password keeps being used
without anyone noticing. Rotating a password, moving to HTTPS or switching to
another server is then an edit of this one file.

`CH_<S>_CA_CERT` is trusted in addition to the system store, for a
certificate signed by a private CA. Every certificate in the file is trusted,
so during a CA rollover it can hold the old and the new CA together. Each run
logs the endpoint it uses (`destination: https://host:port (trusting CA …)`). `PG_<S>_SSLMODE` applies to pg2ch_cdc's
own connections. ClickHouse's `postgresql()` connections, used by initial
loads and diff snapshots, do not take it from there.

**Deprecated:** literal `host:` / `port:` / `user:` / `password:` in a
section are still accepted for one transition release, with a warning on
every run. A section must use exactly one of the two forms; both or neither
is an error.

### Run

```bash
# Normal run (with tracing timestamps)
./target/release/pg2ch_cdc --config mirrors/my_mirror.yaml

# Cron / Airflow (plain output, no ANSI)
./target/release/pg2ch_cdc --config mirrors/my_mirror.yaml --plain
```

## How it works

### Initial load

Bulk-loads data directly from PostgreSQL into ClickHouse with no intermediate staging. Tables are loaded in parallel (configurable via `parallel_loads`).

For tables over 1M rows, a progress monitor shows rows loaded, throughput, and ETA every 60 seconds.

### CDC (Change Data Capture)

After the initial load, applies all changes (inserts, updates, deletes) that occurred in PostgreSQL since the load started. On subsequent runs, picks up from where the last run left off — only new changes are applied.

### ClickHouse table schema

Every target table is auto-created as a `ReplacingMergeTree` with three extra columns:

```sql
CREATE TABLE my_table (
    -- ... source columns (types chosen by ClickHouse, timezone pinned) ...
    _pg2ch_synced_at DateTime64(9, 'UTC') DEFAULT now64(),
    _pg2ch_is_deleted UInt8 DEFAULT 0,
    _pg2ch_version UInt64 DEFAULT 0
) ENGINE = ReplacingMergeTree(_pg2ch_version, _pg2ch_is_deleted)
ORDER BY (primary_key_columns);
```

- **INSERT/UPDATE**: New row with `_pg2ch_is_deleted=0`, incrementing `_pg2ch_version`
- **DELETE**: Row with `_pg2ch_is_deleted=1` — filtered out by `FINAL`

Query with deduplication:
```sql
SELECT * FROM my_table FINAL WHERE _pg2ch_is_deleted = 0
```

### Source position columns (`emit_lsn: true`)

`_pg2ch_version` orders rows the way they were *applied*, and that is not
the order they happened in PostgreSQL. Two normal behaviours reorder them:
after a reload, the same run's CDC replays changes older than the reload's
snapshot; and after a failed run, the next one replays everything since the
last confirmed position, rows already written included. For the mirror
`FINAL` hides both. A consumer that reads every row — a materialized view
building history, say — cannot.

A table with `emit_lsn: true` gets two more columns, filled on every row:

| Column | CDC row | Reload row |
|---|---|---|
| `_pg2ch_lsn UInt64` | commit LSN of the transaction | the reload **bound** |
| `_pg2ch_change_lsn UInt64` | LSN of the change record itself | the same bound |

- `(_pg2ch_lsn, _pg2ch_change_lsn)` is a total source order per key, and
  replaying the WAL reproduces it exactly, so replayed duplicates compare
  equal. The commit LSN alone is not enough: one transaction can change a key
  twice, and a flush can fall between the two rows.
- The **bound** is `pg_current_wal_flush_lsn()` taken just before the
  table's load query. Every transaction committed below it is in the loaded
  rows, so a CDC row with a lower commit LSN is already contained in the
  reload. Transactions committing between the bound and the load's snapshot
  are in the reload *and* come back through CDC: duplicates, never gaps.
  One residual window: a commit whose WAL record is below the bound but which
  is not yet visible when the snapshot is taken (between flushing the commit
  record and publishing it in the proc array, normally well under a
  millisecond) would be treated as contained when it is not.
- Opting in is a metadata-only `ADD COLUMN … DEFAULT 0` at the start of the
  next run, with no reload. Rows written before keep 0 = "position unknown";
  pg2ch never writes 0 on an opted-in table, and refuses to (the run fails)
  if a position is ever unknown.
- Opting out stops filling the columns but leaves them in place. Drop
  anything that reads them first: a table later recreated for schema drift
  comes back without them.
- **Deploy the binary before the config that uses the map form**: an older
  binary cannot parse it and fails every run of that mirror.

### Lifecycle journal

Every run records what an insert-driven consumer cannot see in
`<destination database>._pg2ch_journal`, shared by every mirror writing to
that database:

| `event` | Written | `reason` | `lsn` / `change_lsn` | `rows` |
|---|---|---|---|---|
| `run_start` | before anything is truncated, dropped or loaded | | slot's confirmed LSN in | |
| `table_recreated` | before DROP + CREATE of a drifted table | `name drift` / `type drift` | | |
| `truncate` | before `TRUNCATE` of a table about to be reloaded | `reload` | | |
| `reload_begin` | before a table's load query | `CREATE + LOAD`, `LOAD`, `IncompleteLoad`, `ReAdded`, `SchemaDrift`, `type drift` | the bound | |
| `reload_end` | after the load succeeded | same | the bound | rows loaded |
| `truncate` | before applying a PostgreSQL `TRUNCATE` from the WAL — **no reload follows**, the transaction's re-inserts repopulate the table | `wal` | commit LSN / the TRUNCATE record's LSN | |
| `run_end` | after CDC and the integrity check | | slot's confirmed LSN out | |

A failed journal write fails the run. Events are written before the act they
announce, so an unmatched event means something: `run_start` without
`run_end` is a failed or killed run, `reload_begin` without `reload_end` an
interrupted load (which the next run may accept as complete under the 80 %
partial-load rule — the journal is where that stays visible). `at` is the
ClickHouse server clock. No TTL: it is a handful of rows per run.

### Timestamps and timezones

`timezone:` is **required** in every config. There is no default, on purpose.

PostgreSQL has two timestamp types with different meanings, and ClickHouse has
only one:

| PostgreSQL | Meaning | Stored in ClickHouse as |
|---|---|---|
| `timestamp` | a wall clock, no timezone | that wall clock, read in `timezone:` |
| `timestamptz` | an instant | the same instant, displayed in `timezone:` |

Every ClickHouse `DateTime64` is an instant plus a display timezone, and
`DESCRIBE TABLE postgresql(...)` never states one — so an unqualified column
silently inherits the ClickHouse **server** timezone. That default is invisible
from the config, differs between hosts, and changing it reinterprets every row
already stored. pg2ch_cdc therefore requires you to state the timezone and
writes it into the column type, so the convention travels with the data:

```sql
naive_ts Nullable(DateTime64(6, 'UTC'))
```

`SELECT toString(col)` then returns exactly what PostgreSQL holds, with no
timezone argument needed.

**Use UTC unless you have a concrete reason not to.** A timezone that observes
DST is rejected at startup, because it cannot represent the data:

- The hour a **spring-forward** skips does not exist. A PostgreSQL value inside
  it has no corresponding instant, so it lands on the hour before — where real
  data already lives. Two different source values then share one stored value
  and can no longer be told apart.
- The hour an **autumn fall-back** repeats occurs twice, so the stored instant
  is ambiguous.

Fixed-offset zones (`Asia/Kolkata`, `Etc/GMT+5`, …) are accepted if you need
local wall clocks.

A mirror that **already** holds data on a DST timezone can keep running by
opting in explicitly:

```yaml
timezone: Europe/Paris
timezone_allow_dst: true
```

This accepts the defect above rather than hiding it: every run prints a warning
naming the exposure. It exists so an existing deployment is not forced into a
full migration just to start up — not as a way to avoid choosing UTC for a new
one.

### The column type is the authority

`timezone:` sets the timezone for **newly created** tables. For a table that
already declares one, the column type wins — pg2ch_cdc adopts it. So a mirror
can be migrated one table at a time, with no config change and no reload.

This works because the two write paths differ. A TabSeparated insert (CDC) is
**column-aware**: a column declaring a timezone parses against that timezone and
ignores `session_timezone`, so CDC writes every column correctly whatever
convention each is on. The `postgresql()` initial load is **not** — it resolves
naive values once per request — so each table's load runs with
`SETTINGS session_timezone` set to that table's own timezone.

A table whose own DateTime columns disagree with each other gets a warning
rather than a stop: only its initial load is impossible, and migrating all of a
table's DateTime columns together avoids it. Columns that declare nothing are
pinned to the ClickHouse server default, because that is what their stored
instants actually mean.

See `.claude/rules/timezones.md` for the migration steps and their real cost
(a mutation rewrites only the columns it changes; a sorting-key column cannot be
`UPDATE`d and needs a table rebuild).

### Consistency model

pg2ch_cdc records the WAL position before starting any loads. After all tables are loaded, CDC replays from that position, catching any changes made during loading. This guarantees no data gaps without holding long transactions open on PostgreSQL.

### Partial load detection

If a load crashes mid-way, the next run detects it and automatically truncates and reloads the table.

### Dropped and recreated tables

If an external process drops and recreates a source table (e.g. a data loader that does `DROP TABLE` / `CREATE TABLE` as part of a nightly refresh), pg2ch_cdc handles it automatically. The table is detected as missing from the publication on the next run, re-added, and the ClickHouse side is truncated and reloaded with the new data. Stale WAL entries from the old table are safely ignored.

## Understanding the output

### Table status

At startup, pg2ch_cdc prints a diff of every table:

```
TABLE                          PG rows(est)      CH rows  ACTION
────────────────────────────────────────────────────────────────────
users                                 1500            0  LOAD
orders                             5000000            ✓  CDC
products                               800            ✓  CDC
audit_log                                0            0  SKIP (empty)
```

- **PG rows(est)**: Estimated row count from PostgreSQL statistics (instant, no table scan)
- **CH rows**: `✓` means rows exist, `0` means empty, `PARTIAL` means incomplete load detected
- **Actions**: `CREATE + LOAD` (new table), `LOAD` (empty), `RELOAD (partial)` (truncate + reload), `CDC` (already loaded), `SKIP` (empty on both sides)

### CDC progress

During WAL processing, a progress line is logged every 10 seconds:

```
CDC [4m34s] 63.4% — 905.9k msgs (3.3k/s, 150846I/149461U/1708D) [flushing 0.47 GB buffered, PG at 24.07 GB remaining]
```

| Field | Meaning |
|-------|---------|
| `[4m34s]` | Elapsed time since CDC started |
| `63.4%` | WAL progress — how far through the pending changes we are |
| `905.9k msgs` | Total WAL messages received from PostgreSQL |
| `3.3k/s` | Average message throughput since CDC started |
| `150846I/149461U/1708D` | Breakdown of applied changes: Inserts, Updates, Deletes |
| `[flushing ...]` or `[PG decoding ...]` | Current bottleneck state (see below) |

#### Bottleneck states

CDC alternates between two states depending on where the bottleneck is:

**PG decoding** — waiting for PostgreSQL to read and send WAL data:
```
CDC [10s] 11.3% — 0.0k msgs (0.0k/s, 0I/0U/0D) [PG decoding: 4.78 GB remaining]
```

**Flushing** — receiving data from PostgreSQL, writing to ClickHouse:
```
CDC [5m04s] 67.2% — 905.9k msgs (3.0k/s, 150846I/149461U/1708D) [flushing 2.97 GB buffered, PG at 21.57 GB remaining]
```

The `msgs` count may be larger than I+U+D because it includes protocol overhead (transaction boundaries, schema metadata) and changes for tables in the publication but not in your config.

### Initial load progress

For tables with over 1M estimated rows, a progress monitor logs every 60 seconds:

```
[W0] orders progress: 45.2% (2260000/5000000 rows, 37666 rows/s, ETA 1m)
```

The target count is an estimate from PostgreSQL statistics. The loaded count is read from ClickHouse in real time.

## PostgreSQL requirements

- Source tables **must have primary keys** (the tool validates this at startup)
- The PostgreSQL user must have **replication privileges**
- PostgreSQL 10+ (uses built-in logical replication)

---

# pg2ch_diff — Data validation tool

Validates that ClickHouse mirrors faithfully reflect PostgreSQL source tables. Compares data cross-database using progressive validation levels — from instant metadata checks to full row-level checksums on billion-row tables.

```bash
pg2ch_diff --config diffs/my_diff.yaml
```

## How it works

The key insight: ClickHouse is fast, PostgreSQL is the bottleneck. Rather than hashing rows on both sides independently, pg2ch_diff snapshots the PG table into a temporary ClickHouse table via `postgresql()`, then compares entirely within ClickHouse using `FULL JOIN` + `sipHash64`. This avoids expensive PG table scans for hash computation.

### Validation levels

Each table can be configured with a different validation level. Higher levels give more information but cost more.

| Level | What it checks | PG load | CH load |
|---|---|---|---|
| `metadata_count` | `pg_class.reltuples` vs `count()` without FINAL | Instant | Instant |
| `exact_count` | `count(*)` on both sides | Full seq scan | Moderate (FINAL) |
| `primary_keys` | PK set comparison via snapshot + sipHash64 on PK columns | Snapshot via `postgresql()` | FULL JOIN |
| `checksum` | Full row comparison via snapshot + sipHash64 on all columns | Snapshot via `postgresql()` | FULL JOIN |

### Snapshot + compare approach (levels 3-4)

1. Record `max(_pg2ch_version)` on the CDC table (stability marker)
2. Snapshot PG into a temp CH table: `INSERT INTO temp._diff_{table} SELECT * FROM postgresql(...)`
3. Compare snapshot vs CDC table in CH using chunked `FULL JOIN` with `sipHash64`
4. Drill down hash mismatches with rounding fallback (catches float ULP noise)
5. Verify `_pg2ch_version` didn't change during the process
6. Drop temp table (unless `--keep-snapshot`)

### Chunked comparison

For large tables (billions of rows), a single `FULL JOIN` would exceed memory. The tool splits the comparison into chunks of ~20M rows each, based on the leading primary key.

Chunk boundaries are computed using ClickHouse's approximate quantile function (`quantilesGK`), which scans the snapshot once without sorting. The accuracy parameter scales with the number of chunks: `max(100, num_chunks * 2)`.

Progress is reported per chunk:

```
[chunk 3/250]  20.1M rows  OK  1.2%  ETA 45m  (12s)
[chunk 4/250]  19.8M rows  OK  1.6%  ETA 44m  (11s)
```

### Float handling

The `postgresql()` table function can introduce small ULP (unit in the last place) differences in floating-point values compared to CDC. The tool handles this in two stages:

1. **Primary comparison**: bit-masks the last N mantissa bits of floats before hashing (Float32: 6 bits, Float64: 14 bits)
2. **Rounding fallback**: rows that still mismatch are re-checked with `round()` to catch mantissa overflow cases

Rows that match after rounding are reported as "ULP noise" (not real mismatches).

### Decimal tolerance

The snapshot can also introduce small rounding errors in `Decimal` columns at the scale boundary. Set `decimal_tolerance` in the config to absorb this:

```yaml
decimal_tolerance: 0.0001  # tolerates ±0.0001 difference
```

## Diff config

Diff configs live in `diffs/`. They reuse the same source/destination format as mirror configs, with per-table validation levels.

```yaml
mirror_name: my_mirror
store_naive_timestamps_as_timezone: UTC   # must match the mirror config

source:
  server: pg_main          # PG_PG_MAIN_* keys in the secrets file
  role: replication        # PG_PG_MAIN_REPLICATION_USER / _PASSWORD
  database: my_database
  schema: public

destination:
  server: ch_main          # CH_CH_MAIN_* keys in the secrets file
  role: writer             # CH_CH_MAIN_WRITER_USER / _PASSWORD
  database: my_ch_database

# Optional: separate database for temporary snapshot tables (default: destination database)
temp_database: temp

# Optional: ClickHouse HTTP timeout in seconds (default: 86400 = 24h)
ch_timeout_secs: 86400

# Optional: tolerance for Decimal column rounding noise
decimal_tolerance: 0.0001

tables:
  - name: small_table
    level: exact_count
  - name: big_table
    level: checksum
  - name: append_only_table
    level: primary_keys
```

## CLI flags

| Flag | Description |
|---|---|
| `--config <path>` | Path to the YAML diff config |
| `--plain` | Plain output without timestamps (for Airflow/cron) |
| `--skip-snapshot` | Reuse existing snapshot table from a previous run (errors if not found) |
| `--keep-snapshot` | Don't drop the snapshot table after comparison |

`--keep-snapshot` and `--skip-snapshot` are useful together: first run creates and keeps the snapshot, subsequent runs reuse it to iterate on comparison without re-reading PG.

## Output

The tool prints per-table progress and a summary:

```
═══ Summary ═══════════════════════════════════════════════════
TABLE                               LEVEL  RESULT
──────────────────────────────────────────────────────────────────────
small_table                    ExactCount  OK — both have 1.2M rows
big_table                        Checksum  OK — 2.1B matching, 0 mismatches
append_only_table              PrimaryKeys  OK — 500.0M matching, 0 mismatches
──────────────────────────────────────────────────────────────────────
3 tables checked: 3 ok, 0 mismatches, 0 errors
```

Exit code is 0 if all tables match, 1 if any mismatch or error.

## Source files

| File | Purpose |
|---|---|
| `src/bin/pg2ch_diff/main.rs` | CLI parsing, tracing init, summary output |
| `src/bin/pg2ch_diff/config.rs` | YAML config with per-table diff levels |
| `src/bin/pg2ch_diff/diff.rs` | Diff engine — snapshot, chunked comparison, hash drilldown |
| `src/bin/pg2ch_diff/col_types.rs` | Type-aware column expressions for cross-database hash comparison |

## Naming conventions

- Publication: `pg2ch_{mirror_name}`
- Replication slot: `pg2ch_{mirror_name}`
- ClickHouse table: `{destination.database}.{table_name}`

---

# Contributing

## Design choices

- **libpq FFI** for PostgreSQL — the replication protocol requires it
- **HTTP + TabSeparated** for ClickHouse — dynamic columns without compile-time Row structs
- **Fully synchronous** — no async runtime, single-threaded `poll()` loop
- **Stateless** — all state is derived from source and destination, no metadata tables
- **Type mapping** via `DESCRIBE TABLE postgresql()` — ClickHouse performs the PG→CH type conversion itself, so we never maintain a manual mapping

## Building

```bash
# Requires: rust toolchain, clang-devel, postgresql-devel
BINDGEN_EXTRA_CLANG_ARGS="-I/usr/include/pgsql" cargo build --release
```

### Build dependencies

- Rust toolchain (`rustc` / `cargo` via [rustup](https://rustup.rs/))
- `clang-devel` (for `libpq-sys` bindgen)
- `postgresql-devel` (for libpq headers)
- On openSUSE: `BINDGEN_EXTRA_CLANG_ARGS="-I/usr/include/pgsql"`

### Runtime dependencies

The binary dynamically links against system libraries:

- `libpq.so.5` — PostgreSQL client library
- `libssl.so` / `libcrypto.so` — OpenSSL
- `libgssapi_krb5.so` — Kerberos (via libpq)
- `libldap.so` — LDAP (via libpq)
- `libz.so` — zlib compression
- `libc.so.6` — glibc

The target machine must have these libraries installed. On most Linux distributions, installing `postgresql-libs` (or `libpq5`) and `openssl-libs` covers the non-standard dependencies.

## Source files

| File | Purpose |
|------|---------|
| `src/main.rs` | CLI argument parsing, config loading, entry point |
| `src/orchestrator.rs` | Table diffing, initial loads, CDC orchestration, integrity checks |
| `src/cdc.rs` | CDC event loop — `poll()`, WAL consumption, progress monitoring |
| `src/pgoutput.rs` | Pure Rust pgoutput binary protocol parser (Relation/Insert/Update/Delete/Begin/Commit) |
| `src/pg.rs` | PostgreSQL client (libpq FFI wrapper, two methods: `execute`, `query`) |
| `src/clickhouse.rs` | ClickHouse HTTP client and CDC batch accumulator |
| `src/config.rs` | YAML config deserialization |
| `src/journal.rs` | Lifecycle journal (`_pg2ch_journal`): run, reload and truncate events |

## License

MIT
