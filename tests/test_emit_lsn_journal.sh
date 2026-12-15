#!/bin/bash
set -euo pipefail

# Test: per-table source position columns (`emit_lsn: true`) and the
# lifecycle journal (`<db>._pg2ch_journal`).
#
# Covers:
#   1. A table without emit_lsn gets no LSN columns; one with it gets both,
#      filled with the reload bound on the initial load.
#   2. Several changes in one transaction: same commit LSN, change LSNs in
#      source order, all inside the transaction's WAL span. This is the
#      assumption the whole ordering rests on (the change LSN is the CopyData
#      'w' dataStart).
#   3. A PostgreSQL TRUNCATE + re-insert in one transaction: the journal's
#      `truncate` event sorts before the re-inserted row, at the same commit
#      LSN.
#   4. The journal records run_start / reload_begin / reload_end / run_end
#      with the expected reasons, and a truncate for the plain table too.
#   5. Opting a table in later adds the columns without a reload; old rows
#      keep 0, new rows are filled.
#   6. An unknown key in a table entry fails the run before it touches anything.

BIN_DIR="${BIN_DIR:-target/release}"
SCHEMA="test_emit_lsn"
MIRROR_NAME="test_emit_lsn"
CH_DATABASE="test_emit_lsn_ch"

export PGPASSWORD="$TEST_PG_PASSWORD"
PSQL="psql -h $TEST_PG_HOST -p $TEST_PG_PORT -U $TEST_PG_USER -d $TEST_PG_DATABASE -v ON_ERROR_STOP=1"
pg_val() { $PSQL -At -c "$1"; }
ch_query() {
    local response http_code
    response=$(curl -s -w "\n%{http_code}" "http://$TEST_CH_HOST:$TEST_CH_PORT" --data-binary "$1")
    http_code=$(echo "$response" | tail -1)
    response=$(echo "$response" | sed '$d')
    if [ "$http_code" -ge 400 ]; then
        echo "ClickHouse error ($http_code): $response" >&2
        return 1
    fi
    echo "$response"
}
ch_val() { ch_query "$1" | tr -d '[:space:]'; }
fail() { echo "FAIL: $*"; exit 1; }
expect() { # name expected actual
    if [ "$2" != "$3" ]; then fail "$1: expected '$2', got '$3'"; fi
    echo "  ok: $1 = $3"
}

echo "=== Cleaning up from previous runs ==="
$PSQL -c "DROP SCHEMA IF EXISTS $SCHEMA CASCADE;"
$PSQL -c "DROP PUBLICATION IF EXISTS pg2ch_$MIRROR_NAME;"
$PSQL -c "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'pg2ch_$MIRROR_NAME';"
ch_query "DROP DATABASE IF EXISTS $CH_DATABASE SYNC"

echo "=== Creating PG tables ==="
$PSQL <<SQL
CREATE SCHEMA $SCHEMA;
CREATE TABLE $SCHEMA.plain   (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
CREATE TABLE $SCHEMA.tracked (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
INSERT INTO $SCHEMA.plain   SELECT g, 'p' || g FROM generate_series(1, 5) g;
INSERT INTO $SCHEMA.tracked SELECT g, 't' || g FROM generate_series(1, 5) g;
SQL

write_config() { # $1 = tables block
    cat > "$MIRROR_CONFIG" <<EOF
mirror_name: $MIRROR_NAME
store_naive_timestamps_as_timezone: UTC

source:
  host: $TEST_PG_HOST
  port: $TEST_PG_PORT
  database: $TEST_PG_DATABASE
  user: $TEST_PG_USER
  password: $TEST_PG_PASSWORD
  schema: $SCHEMA

destination:
  host: $TEST_CH_HOST
  port: $TEST_CH_PORT
  database: $CH_DATABASE
  user: $TEST_CH_USER
  password: $TEST_CH_PASSWORD

settings:
  batch_size: 100
  flush_interval_secs: 1
  parallel_loads: 1
  binary: false
  ch_timeout_secs: 60

tables:
$1
EOF
}
MIRROR_CONFIG=$(mktemp /tmp/test_emit_lsn_XXXXXX.yaml)
trap 'rm -f "$MIRROR_CONFIG"' EXIT

echo "=== Step 1: unknown key in a table entry is rejected ==="
write_config "  - plain
  - name: tracked
    emit_lns: true"
if out=$("$BIN_DIR/pg2ch_cdc" --config "$MIRROR_CONFIG" --plain 2>&1); then
    fail "a config with a typo'd table option was accepted"
fi
echo "$out" | grep -q "emit_lns" || fail "error does not name the bad key: $out"
EXISTS=$(ch_val "EXISTS DATABASE $CH_DATABASE")
expect "nothing created by the rejected run" "0" "$EXISTS"

echo "=== Step 2: initial load, emit_lsn on 'tracked' only ==="
write_config "  - plain
  - name: tracked
    emit_lsn: true"
"$BIN_DIR/pg2ch_cdc" --config "$MIRROR_CONFIG" --plain

N=$(ch_val "SELECT count() FROM system.columns WHERE database='$CH_DATABASE' AND table='plain' AND name LIKE '_pg2ch_%lsn'")
expect "plain has no LSN columns" "0" "$N"
N=$(ch_val "SELECT count() FROM system.columns WHERE database='$CH_DATABASE' AND table='tracked' AND name IN ('_pg2ch_lsn','_pg2ch_change_lsn')")
expect "tracked has both LSN columns" "2" "$N"

# Reload rows: both columns = the bound, nonzero, and equal to the journal's.
BOUNDS=$(ch_val "SELECT uniqExact((_pg2ch_lsn, _pg2ch_change_lsn)) FROM $CH_DATABASE.tracked WHERE _pg2ch_lsn > 0 AND _pg2ch_lsn = _pg2ch_change_lsn")
expect "one nonzero bound pair on all reload rows" "1" "$BOUNDS"
N=$(ch_val "SELECT count() FROM $CH_DATABASE.tracked WHERE _pg2ch_lsn > 0 AND _pg2ch_lsn = _pg2ch_change_lsn")
expect "every reload row carries the bound" "5" "$N"
ZERO=$(ch_val "SELECT count() FROM $CH_DATABASE.tracked WHERE _pg2ch_lsn = 0")
expect "no reload row without a position" "0" "$ZERO"
J_BOUND=$(ch_val "SELECT lsn FROM $CH_DATABASE._pg2ch_journal WHERE table_name='tracked' AND event='reload_end'")
R_BOUND=$(ch_val "SELECT any(_pg2ch_lsn) FROM $CH_DATABASE.tracked")
expect "journal bound = row bound" "$J_BOUND" "$R_BOUND"

JOURNAL=$(ch_query "SELECT event, table_name, reason, rows FROM $CH_DATABASE._pg2ch_journal WHERE mirror='$MIRROR_NAME' ORDER BY at, event FORMAT CSV")
echo "$JOURNAL"
for line in '"run_start","","",0' \
            '"reload_begin","plain","CREATE + LOAD",0' '"reload_end","plain","CREATE + LOAD",5' \
            '"reload_begin","tracked","CREATE + LOAD",0' '"reload_end","tracked","CREATE + LOAD",5' \
            '"run_end","","",0'; do
    echo "$JOURNAL" | grep -qxF "$line" || fail "journal is missing: $line"
done
RS=$(ch_val "SELECT countIf(event='run_start') - countIf(event='run_end') FROM $CH_DATABASE._pg2ch_journal")
expect "every run_start has a run_end" "0" "$RS"

echo "=== Step 3: several changes in one transaction ==="
# Keys 1 and 2 are updated in one transaction, key 1 twice. ClickHouse
# collapses same-key rows inside one INSERT block (ReplacingMergeTree with
# optimize_on_insert, the default), so key 1's intermediate 'x' never reaches
# the mirror table; the ordering is asserted across keys 2 and 1 instead.
BEFORE=$(pg_val "SELECT (pg_current_wal_lsn() - '0/0'::pg_lsn)::numeric")
$PSQL <<SQL
BEGIN;
UPDATE $SCHEMA.tracked SET v = 'x' WHERE id = 1;
UPDATE $SCHEMA.tracked SET v = 'z' WHERE id = 2;
UPDATE $SCHEMA.tracked SET v = 'y' WHERE id = 1;
COMMIT;
SQL
AFTER=$(pg_val "SELECT (pg_current_wal_lsn() - '0/0'::pg_lsn)::numeric")
"$BIN_DIR/pg2ch_cdc" --config "$MIRROR_CONFIG" --plain

ROWS=$(ch_query "SELECT id, v, _pg2ch_lsn, _pg2ch_change_lsn FROM $CH_DATABASE.tracked WHERE id IN (1, 2) AND _pg2ch_version > 0 ORDER BY id FORMAT TSV")
echo "$ROWS"
read -r _ V1 L1 C1 <<<"$(echo "$ROWS" | grep -P '^1\t')"
read -r _ V2 L2 C2 <<<"$(echo "$ROWS" | grep -P '^2\t')"
expect "key 1 ends on its last value" "y" "$V1"
expect "key 2 value" "z" "$V2"
expect "same commit LSN for the whole transaction" "$L1" "$L2"
# Key 2's update comes between key 1's two updates, so it sorts before key 1's
# surviving (last) change.
[ "$C2" -lt "$C1" ] || fail "change LSNs out of source order: key 2 at $C2, key 1's last at $C1"
[ "$BEFORE" -lt "$C2" ] || fail "change LSN $C2 is not after the pre-transaction position $BEFORE"
[ "$C1" -lt "$L1" ] || fail "change LSN $C1 is not below the commit LSN $L1"
[ "$L1" -le "$AFTER" ] || fail "commit LSN $L1 is after the post-commit position $AFTER"
echo "  ok: $BEFORE < $C2 (key 2) < $C1 (key 1, last) < $L1 (commit) <= $AFTER"
ZERO=$(ch_val "SELECT count() FROM $CH_DATABASE.tracked WHERE _pg2ch_version > 0 AND (_pg2ch_lsn = 0 OR _pg2ch_change_lsn = 0)")
expect "no CDC row without a position" "0" "$ZERO"

echo "=== Step 4: TRUNCATE + re-insert in one transaction ==="
$PSQL <<SQL
BEGIN;
UPDATE $SCHEMA.tracked SET v = 'before-truncate' WHERE id = 2;
TRUNCATE $SCHEMA.tracked, $SCHEMA.plain;
INSERT INTO $SCHEMA.tracked VALUES (100, 'reinserted');
INSERT INTO $SCHEMA.plain   VALUES (100, 'reinserted');
COMMIT;
SQL
"$BIN_DIR/pg2ch_cdc" --config "$MIRROR_CONFIG" --plain

read -r TL TC <<<"$(ch_query "SELECT lsn, change_lsn FROM $CH_DATABASE._pg2ch_journal WHERE table_name='tracked' AND event='truncate' FORMAT TSV")"
read -r RL RC <<<"$(ch_query "SELECT _pg2ch_lsn, _pg2ch_change_lsn FROM $CH_DATABASE.tracked WHERE id = 100 FORMAT TSV")"
expect "truncate and re-insert share the commit LSN" "$TL" "$RL"
[ "$TC" -gt 0 ] && [ "$TC" -lt "$RC" ] || fail "truncate change LSN $TC does not sort before the re-insert's $RC"
echo "  ok: truncate ($TL, $TC) < re-insert ($RL, $RC)"
N=$(ch_val "SELECT count() FROM $CH_DATABASE._pg2ch_journal WHERE table_name='plain' AND event='truncate' AND reason='wal' AND lsn > 0")
expect "plain table's truncate is journaled too" "1" "$N"
N=$(ch_val "SELECT count() FROM $CH_DATABASE.tracked FINAL WHERE _pg2ch_is_deleted = 0")
expect "mirror holds only the re-inserted row" "1" "$N"

echo "=== Step 5: opt 'plain' in later, without a reload ==="
write_config "  - name: plain
    emit_lsn: true
  - name: tracked
    emit_lsn: true"
$PSQL -c "INSERT INTO $SCHEMA.plain VALUES (101, 'after-opt-in');"
RELOADS_BEFORE=$(ch_val "SELECT count() FROM $CH_DATABASE._pg2ch_journal WHERE table_name='plain' AND event='reload_begin'")
"$BIN_DIR/pg2ch_cdc" --config "$MIRROR_CONFIG" --plain
RELOADS_AFTER=$(ch_val "SELECT count() FROM $CH_DATABASE._pg2ch_journal WHERE table_name='plain' AND event='reload_begin'")
expect "opting in did not reload" "$RELOADS_BEFORE" "$RELOADS_AFTER"
OLD=$(ch_val "SELECT _pg2ch_lsn FROM $CH_DATABASE.plain WHERE id = 100")
NEW=$(ch_val "SELECT _pg2ch_lsn > 0 AND _pg2ch_change_lsn > 0 FROM $CH_DATABASE.plain WHERE id = 101")
expect "row written before opt-in keeps 0" "0" "$OLD"
expect "row written after opt-in has a position" "1" "$NEW"

RS=$(ch_val "SELECT countIf(event='run_start') - countIf(event='run_end') FROM $CH_DATABASE._pg2ch_journal")
expect "every run_start has a run_end" "0" "$RS"

echo "=== Cleaning up ==="
$PSQL -c "DROP PUBLICATION IF EXISTS pg2ch_$MIRROR_NAME;"
$PSQL -c "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = 'pg2ch_$MIRROR_NAME';"
$PSQL -c "DROP SCHEMA $SCHEMA CASCADE;"
ch_query "DROP DATABASE $CH_DATABASE SYNC"

echo "=== PASS: emit_lsn and journal ==="
