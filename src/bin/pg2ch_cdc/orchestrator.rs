//! Mirror orchestrator — idempotent, resilient, rsync-like.
//!
//! Inspects source (PG) and destination (CH), prints a clear diff of the
//! situation for each table, then takes the right action:
//!
//!   - CH table missing          → create it
//!   - CH empty, PG has rows     → initial load
//!   - CH partial load detected  → truncate + reload
//!   - CH has rows               → skip to CDC
//!   - Slot has pending WAL      → CDC will consume it
//!   - Nothing to do             → idle

use anyhow::{bail, Context, Result};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tracing::{info, warn, error};

use crate::cdc::{CdcConfig, drain_cdc};
use pg2ch_cdc::clickhouse::{strip_datetime_timezone, 
    datetime_timezone, has_datetime, pin_datetime_timezone, ChClient,
};
use pg2ch_cdc::clickhouse::{postgresql_args, LSN_COLUMNS};
use pg2ch_cdc::config::{ChEndpoint, MirrorConfig, PgEndpoint};
use pg2ch_cdc::journal::{Entry, Event, Journal};
use pg2ch_cdc::pg::PgClient;
use pg2ch_cdc::typemap::{ch_type_for, PgColumn};

pub fn run_mirror(config: &MirrorConfig, pg_ep: &PgEndpoint, ch_ep: &ChEndpoint) -> Result<()> {
    let src = &config.source;
    let dst = &config.destination;

    // ── Connect ─────────────────────────────────────────────────────────
    let pg = PgClient::connect(pg_ep)?;
    let ch = ChClient::new(ch_ep, config.settings.ch_timeout_secs, &config.store_naive_timestamps_as_timezone)?;

    // ── Validate the configured timezone against ClickHouse ─────────────
    validate_timezone_in_ch(&ch, &config.store_naive_timestamps_as_timezone, config.timezone_allow_dst)?;
    // The server default is what an unpinned DateTime column is stored on,
    // so we need it to judge pre-existing tables.
    let ch_server_tz = ch
        .query("SELECT serverTimeZone() FORMAT TabSeparated")?
        .trim()
        .to_string();

    // ── Ensure destination database exists ───────────────────────────────
    ch.query(&format!("CREATE DATABASE IF NOT EXISTS {}", dst.database))?;

    // ── Lifecycle journal (see journal.rs) ───────────────────────────────
    let journal = Journal::new(&dst.database, &config.mirror_name);
    journal.ensure(&ch)?;

    // ── Validate replica identity keys ──────────────────────────────────
    // Priority for identity-column selection:
    //   1. PRIMARY KEY if present
    //   2. else: smallest UNIQUE non-partial non-expression index with all
    //      columns NOT NULL
    //   3. else: bail
    // After selection, verify PG's relreplident actually carries those
    // columns in WAL OLD images (bail with a fix-it ALTER otherwise).
    info!("Validating replica identity keys...");
    let mut table_pks: Vec<(String, Vec<String>)> = Vec::new();
    for table in config.table_names() {
        let rows = pg.query(&format!(
            "WITH pick AS ( \
               SELECT i.indrelid, i.indkey, i.indisprimary, \
                      i.indexrelid::regclass::text AS index_name \
               FROM pg_index i \
               WHERE i.indrelid = '{}.{}'::regclass \
                 AND (i.indisprimary OR ( \
                       i.indisunique AND i.indexprs IS NULL AND i.indpred IS NULL \
                       AND NOT EXISTS ( \
                         SELECT 1 FROM pg_attribute a \
                         WHERE a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) \
                           AND NOT a.attnotnull))) \
               ORDER BY i.indisprimary DESC, array_length(i.indkey, 1) ASC \
               LIMIT 1 \
             ) \
             SELECT a.attname, p.indisprimary, p.index_name \
             FROM pick p \
             JOIN pg_attribute a ON a.attrelid = p.indrelid AND a.attnum = ANY(p.indkey) \
             ORDER BY array_position(p.indkey, a.attnum)",
            src.schema, table
        ))?;

        if rows.is_empty() {
            bail!(
                "Table {}.{} has no primary key and no usable unique index \
                 (a usable unique index is non-partial, non-expression, with all NOT NULL columns)",
                src.schema, table
            );
        }

        let pk_cols: Vec<String> = rows.iter().map(|r| r[0].clone()).collect();
        let is_pk = rows[0][1] == "t";
        let index_name = rows[0][2].clone();

        // Verify the chosen index's columns will actually be in WAL OLD images.
        let ri_rows = pg.query(&format!(
            "SELECT c.relreplident::text, \
                    COALESCE((SELECT i.indexrelid::regclass::text \
                              FROM pg_index i \
                              WHERE i.indrelid = c.oid AND i.indisreplident), '') \
             FROM pg_class c WHERE c.oid = '{}.{}'::regclass",
            src.schema, table
        ))?;
        let relreplident = ri_rows[0][0].as_str();
        let ri_index = ri_rows[0][1].as_str();

        let compatible = match (is_pk, relreplident) {
            // PK is in WAL for DEFAULT or FULL
            (true, "d") | (true, "f") => true,
            // Chosen unique index is in WAL if PG points at THAT index, or FULL (carries all)
            (false, "i") if ri_index == index_name => true,
            (false, "f") => true,
            _ => false,
        };

        if !compatible {
            let fix = if is_pk {
                format!("ALTER TABLE {}.{} REPLICA IDENTITY DEFAULT;", src.schema, table)
            } else {
                format!(
                    "ALTER TABLE {}.{} REPLICA IDENTITY USING INDEX {};",
                    src.schema, table, index_name.rsplit('.').next().unwrap_or(&index_name)
                )
            };
            bail!(
                "Table {}.{}: chosen identity {} ({}) won't be in WAL OLD images \
                 (relreplident='{}'). Fix on PG side: {}",
                src.schema, table,
                if is_pk { "PK" } else { "UNIQUE index" },
                index_name,
                relreplident,
                fix
            );
        }

        table_pks.push((table.to_string(), pk_cols));
    }

    // ── Publication ─────────────────────────────────────────────────────
    let pub_name = config.publication_name();
    let mut readded_tables: HashSet<String> = HashSet::new();
    let pub_exists = pg.query(&format!(
        "SELECT 1 FROM pg_publication WHERE pubname = '{}'", pub_name
    ))?;
    if pub_exists.is_empty() {
        let table_list: Vec<String> = config.table_names()
            .map(|t| format!("{}.{}", src.schema, t))
            .collect();
        pg.execute(&format!(
            "CREATE PUBLICATION {} FOR TABLE {}",
            pub_name, table_list.join(", ")
        ))?;
        info!("Created publication '{}'", pub_name);
    } else {
        info!("Publication '{}' exists", pub_name);
        let existing = pg.query(&format!(
            "SELECT schemaname || '.' || tablename FROM pg_publication_tables WHERE pubname = '{}'",
            pub_name
        ))?;
        let existing_set: std::collections::HashSet<String> =
            existing.into_iter().map(|r| r[0].clone()).collect();
        let mut missing: Vec<String> = Vec::new();
        for table in config.table_names() {
            let fqn = format!("{}.{}", src.schema, table);
            if !existing_set.contains(&fqn) {
                missing.push(fqn);
                readded_tables.insert(table.to_string());
            }
        }
        if !missing.is_empty() {
            pg.execute(&format!(
                "ALTER PUBLICATION {} ADD TABLE {}", pub_name, missing.join(", ")
            ))?;
            info!("Added to publication: {}", missing.join(", "));
        }
    }

    // ── Replication slot ────────────────────────────────────────────────
    let slot_name = config.slot_name();
    let slot_rows = pg.query(&format!(
        "SELECT active, restart_lsn, confirmed_flush_lsn, \
                pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS lag \
         FROM pg_replication_slots WHERE slot_name = '{}'",
        slot_name
    ))?;
    if slot_rows.is_empty() {
        pg.execute(&format!(
            "SELECT pg_create_logical_replication_slot('{}', 'pgoutput')", slot_name
        ))?;
        info!("Created replication slot '{}'", slot_name);
    } else {
        let r = &slot_rows[0];
        info!(
            "Slot '{}': active={}, restart_lsn={}, confirmed_flush_lsn={}, lag={}",
            slot_name, r[0], r[1], r[2], r[3]
        );
    }

    // Before anything in ClickHouse is truncated, dropped or loaded. A
    // run_start with no run_end is a run that failed or was killed.
    journal.record(&ch, Event::RunStart, Entry {
        lsn: slot_confirmed_lsn(&pg, &slot_name)?,
        ..Default::default()
    })?;

    // ── Snapshot LSN BEFORE initial loads ────────────────────────────────
    // This ensures CDC will replay any changes that happen during loading.
    // ReplacingMergeTree deduplication makes replaying already-loaded rows harmless.
    let target_lsn_rows = pg.query("SELECT pg_current_wal_flush_lsn()::text")?;
    let target_lsn_str = target_lsn_rows[0][0].trim().to_string();
    info!("Snapshotted target LSN: {} (before initial loads)", target_lsn_str);

    // ── Per-table diff report + actions ─────────────────────────────────
    #[derive(Clone, Copy, PartialEq)]
    enum ReloadReason {
        None,
        IncompleteLoad,
        ReAdded,
        SchemaDrift,
    }

    struct TableInfo {
        table: String,
        pk_cols: Vec<String>,
        pg_rows_est: i64,
        ch_table_exists: bool,
        ch_has_rows: bool,
        reload_reason: ReloadReason,
        /// Timezone this table's timestamps are stored in — read from the
        /// column types, not the config. `None` if its columns disagree.
        timezone: Option<String>,
    }

    let mut table_infos: Vec<TableInfo> = Vec::new();
    for (table, pk_cols) in &table_pks {
        let ch_table = config.ch_table_name(table);


        let ch_exists = ch.query(&format!(
            "EXISTS TABLE {} FORMAT TabSeparated", ch_table
        ))?.trim().to_string();
        let ch_table_exists = ch_exists == "1";

        // Adopt whatever timezone this table already stores, pinning it into
        // the column types where it was only implied. A table on a different
        // convention from the config is legitimate — that is how an
        // incremental migration looks midway through.
        let table_timezone = if ch_table_exists {
            resolve_table_timezone(&ch, &ch_table, &config.store_naive_timestamps_as_timezone, &ch_server_tz)?
        } else {
            // Created below with the configured timezone.
            Some(config.store_naive_timestamps_as_timezone.clone())
        };

        let pg_est_rows = pg.query(&format!(
            "SELECT reltuples::bigint FROM pg_class \
             WHERE oid = '{}.{}'::regclass",
            src.schema, table
        ))?;
        let pg_rows: i64 = pg_est_rows[0][0].parse().unwrap_or(-1);

        let ch_has_rows = if ch_table_exists {
            let check = ch.query(&format!(
                "SELECT 1 FROM {} LIMIT 1 FORMAT TabSeparated", ch_table
            ))?.trim().to_string();
            !check.is_empty()
        } else {
            false
        };

        // Detect partial loads: table has data, but max version is 0 (no CDC yet)
        // and CH row count is way below PG estimate
        let mut reload_reason = if ch_has_rows && pg_rows > 1000 {
            let max_ver = ch.query(&format!(
                "SELECT max(_pg2ch_version) FROM {} SETTINGS final = 0 FORMAT TabSeparated", ch_table
            ))?.trim().to_string();
            if max_ver == "0" {
                // No CDC has ever run — check if load was complete
                let ch_count_str = ch.query(&format!(
                    "SELECT count() FROM {} SETTINGS final = 0 FORMAT TabSeparated", ch_table
                ))?.trim().to_string();
                let ch_count: i64 = ch_count_str.parse().unwrap_or(0);
                // If CH has less than 80% of PG estimate, it's a partial load
                if ch_count < (pg_rows as f64 * 0.8) as i64 {
                    ReloadReason::IncompleteLoad
                } else {
                    ReloadReason::None
                }
            } else {
                ReloadReason::None // CDC has run, row diff is legitimate
            }
        } else {
            ReloadReason::None
        };

        // Table was dropped+recreated (re-added to publication this run)
        // and already has data in CH → needs full reload
        if ch_has_rows && readded_tables.contains(table) {
            warn!(
                "Table {} was re-added to publication (dropped+recreated externally) — scheduling reload",
                table
            );
            reload_reason = ReloadReason::ReAdded;
        }

        // Schema drift: CH and PG data-column lists no longer match.
        // Compare column NAMES in order (lightweight check, runs for every
        // existing CH table). On mismatch, schedule a reload — the existing
        // create + truncate loop below will DROP+CREATE with the current PG
        // schema and the loader will repopulate from postgresql().
        if ch_table_exists && reload_reason == ReloadReason::None {
            let (ch_db, ch_tbl) = ch_table.split_once('.').unwrap_or(("default", &ch_table));
            let ch_cols_raw = ch.query(&format!(
                "SELECT name FROM system.columns \
                 WHERE database='{}' AND table='{}' AND name NOT LIKE '_pg2ch_%' \
                 ORDER BY position FORMAT TabSeparated",
                ch_db, ch_tbl
            ))?;
            let ch_names: Vec<String> = ch_cols_raw.lines()
                .filter(|l| !l.is_empty())
                .map(|s| s.to_string())
                .collect();

            let pg_cols_raw = pg.query(&format!(
                "SELECT a.attname FROM pg_attribute a \
                 JOIN pg_class c ON c.oid = a.attrelid \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = '{}' AND c.relname = '{}' \
                   AND a.attnum > 0 AND NOT a.attisdropped \
                 ORDER BY a.attnum",
                src.schema, table
            ))?;
            let pg_names: Vec<String> = pg_cols_raw.iter().map(|r| r[0].clone()).collect();

            if ch_names != pg_names {
                warn!(
                    "Schema drift on {}: CH columns {:?} differ from PG {:?} — scheduling reload",
                    table, ch_names, pg_names
                );
                reload_reason = ReloadReason::SchemaDrift;
            }
        }

        table_infos.push(TableInfo {
            table: table.clone(),
            pk_cols: pk_cols.clone(),
            pg_rows_est: pg_rows,
            ch_table_exists,
            ch_has_rows,
            reload_reason,
            timezone: table_timezone,
        });
    }

    // Sort by estimated row count ascending (small tables first, big ones last)
    table_infos.sort_by_key(|t| t.pg_rows_est);

    // Print status table
    info!("─── Table status (sorted by PG rows ascending) ────────────────");
    info!("{:<30} {:>12} {:>12}  {}", "TABLE", "PG rows(est)", "CH rows", "ACTION");
    info!("{}", "─".repeat(80));

    let mut tables_to_load: Vec<&TableInfo> = Vec::new();
    let mut load_reasons: HashMap<String, &'static str> = HashMap::new();

    for ti in &table_infos {
        let (action, ch_display) = if ti.reload_reason != ReloadReason::None {
            let reason = match ti.reload_reason {
                ReloadReason::IncompleteLoad => "RELOAD (incomplete load)",
                ReloadReason::ReAdded => "RELOAD (re-added)",
                ReloadReason::SchemaDrift => "RELOAD (schema drift)",
                ReloadReason::None => unreachable!(),
            };
            (reason, "STALE".to_string())
        } else if !ti.ch_table_exists {
            ("CREATE + LOAD", "—".to_string())
        } else if !ti.ch_has_rows && ti.pg_rows_est > 0 {
            ("LOAD", "0".to_string())
        } else if ti.ch_has_rows {
            ("CDC", "✓".to_string())
        } else {
            ("SKIP (empty)", "0".to_string())
        };

        let pg_display = if ti.pg_rows_est >= 0 {
            format!("{}", ti.pg_rows_est)
        } else {
            "?".to_string()
        };
        info!("{:<30} {:>12} {:>12}  {}", ti.table, pg_display, ch_display, action);

        if ti.reload_reason != ReloadReason::None || !ti.ch_table_exists || (!ti.ch_has_rows && ti.pg_rows_est > 0) {
            tables_to_load.push(ti);
            // Why this table is (re)loaded, as the journal reports it. Keyed on
            // membership of tables_to_load, not on ReloadReason: a missing or
            // empty CH table is loaded too and has no enum value.
            load_reasons.insert(ti.table.clone(), match ti.reload_reason {
                ReloadReason::IncompleteLoad => "IncompleteLoad",
                ReloadReason::ReAdded => "ReAdded",
                ReloadReason::SchemaDrift => "SchemaDrift",
                ReloadReason::None if !ti.ch_table_exists => "CREATE + LOAD",
                ReloadReason::None => "LOAD",
            });
        }
    }
    info!("{}", "─".repeat(80));

    // ── Create CH tables + truncate partial loads + heal schema drift ───
    for ti in &tables_to_load {
        let ch_table = config.ch_table_name(&ti.table);

        if !ti.ch_table_exists {
            create_ch_table(&ch, &pg, config, &ti.table, &ch_table, &ti.pk_cols)?;
            continue;
        }

        // CH table exists. Before loading, compare its current schema (data
        // cols only — ignoring _pg2ch_* meta) against PG's current schema.
        // If they differ (column added/removed/renamed/retyped on PG),
        // drop + recreate to match the latest PG schema. Safe because the
        // table is either empty (LOAD) or about to be wiped (RELOAD).
        let (ch_db, ch_tbl) = ch_table.split_once('.').unwrap_or(("default", &ch_table));
        // TabSeparatedRaw, not TabSeparated: the latter escapes the quotes inside
        // a timezone-qualified type, yielding Nullable(DateTime64(6, \'UTC\'))
        // which can never compare equal to anything we construct.
        let ch_schema_raw = ch.query(&format!(
            "SELECT name, type FROM system.columns \
             WHERE database='{}' AND table='{}' AND name NOT LIKE '_pg2ch_%' \
             ORDER BY position FORMAT TabSeparatedRaw",
            ch_db, ch_tbl
        ))?;
        let ch_schema: Vec<(String, String)> = ch_schema_raw.lines()
            .filter(|l| !l.is_empty())
            .filter_map(|line| {
                let mut p = line.split('\t');
                Some((p.next()?.to_string(), p.next()?.to_string()))
            })
            .collect();

        // Compare against the types WE would create, not against
        // DESCRIBE's. Both sides must go through the same mapping, including
        // any per-column override, or the adjusted column reads as drift
        // forever and the next load silently reverts it. That has now bitten
        // this codebase twice — a pinned timezone (9e2d57f) and a widened
        // decimal — so the comparison is deliberately the same call the
        // CREATE makes.
        let pg_schema: Vec<(String, String)> = ch_columns_for(&pg, config, &ti.table, &ti.pk_cols)?;

        // Compare with the timezone stripped from every DateTime. A timezone
        // difference on an EXISTING column is not drift: the stored instants
        // are what they are, `resolve_table_timezone` already treats the
        // column type as the authority, and converting a mirror's convention
        // as a side effect of a type comparison is not a decision this check
        // gets to make. A Paris -> UTC migration is scheduled work — it starts
        // when someone drops the table.
        //
        // Measured when type selection moved to `typemap` on 2026-09-14:
        // comparing raw would have recreated 39 tables — 11.89 billion rows,
        // 85.25 GiB — for 70 timezone-only column differences, with the
        // replication slot unable to confirm for the duration.
        let tz_blind = |v: &Vec<(String, String)>| -> Vec<(String, String)> {
            v.iter()
                .map(|(n, t)| (n.clone(), strip_datetime_timezone(t)))
                .collect()
        };
        let real_drift = tz_blind(&ch_schema) != tz_blind(&pg_schema);

        if !real_drift && ch_schema != pg_schema {
            let n = ch_schema
                .iter()
                .zip(pg_schema.iter())
                .filter(|((_, a), (_, b))| a != b)
                .count();
            info!(
                "{}: {} column(s) differ only by timezone — left as they are. \
                 Drop the table to migrate it.",
                ch_table, n
            );
        }

        if real_drift {
            warn!(
                "Schema drift on {}: dropping and recreating from current PG schema",
                ch_table
            );
            warn!("  CH had ({} cols): {:?}", ch_schema.len(), ch_schema);
            warn!("  PG now ({} cols): {:?}", pg_schema.len(), pg_schema);
            // A name-level drift was already detected above; otherwise only
            // the types moved, and that is why this table is reloaded.
            let drift = if ti.reload_reason == ReloadReason::SchemaDrift {
                "name drift"
            } else {
                load_reasons.insert(ti.table.clone(), "type drift");
                "type drift"
            };
            journal.record(&ch, Event::TableRecreated, Entry {
                table: &ti.table, reason: drift, ..Default::default()
            })?;
            ch.query(&format!("DROP TABLE {} SYNC", ch_table))?;
            create_ch_table(&ch, &pg, config, &ti.table, &ch_table, &ti.pk_cols)?;
        } else if ti.reload_reason != ReloadReason::None {
            warn!("Truncating {} (reload scheduled)", ch_table);
            journal.record(&ch, Event::Truncate, Entry {
                table: &ti.table, reason: "reload", ..Default::default()
            })?;
            ch.query(&format!("TRUNCATE TABLE {}", ch_table))?;
        }
    }

    // ── Migrate existing tables: add _pg2ch_rel_id column if missing ──
    for ti in &table_infos {
        if ti.ch_table_exists {
            let ch_table = config.ch_table_name(&ti.table);
            let (ch_db, ch_tbl) = ch_table.split_once('.').unwrap_or(("default", &ch_table));
            let has_rel_id = ch.query(&format!(
                "SELECT count() FROM system.columns \
                 WHERE database='{}' AND table='{}' AND name='_pg2ch_rel_id' \
                 FORMAT TabSeparated",
                ch_db, ch_tbl
            ))?.trim() == "1";
            if !has_rel_id {
                ch.query(&format!(
                    "ALTER TABLE {} ADD COLUMN _pg2ch_rel_id UInt32 DEFAULT 0", ch_table
                ))?;
                info!("Added _pg2ch_rel_id column to {}", ch_table);
            }
        }
    }

    // ── Source position columns for tables with emit_lsn ────────────────
    // Every table exists by now (missing ones were created above). Adding the
    // columns is metadata-only: no rewrite, no reload. Rows written before
    // keep 0 = "position unknown". Turning emit_lsn off leaves the columns in
    // place, unfilled — dropping them would break whatever reads them.
    for ti in &table_infos {
        if !config.emits_lsn(&ti.table) {
            continue;
        }
        let ch_table = config.ch_table_name(&ti.table);
        let (ch_db, ch_tbl) = ch_table.split_once('.').unwrap_or(("default", &ch_table));
        let present = ch.query(&format!(
            "SELECT count() FROM system.columns \
             WHERE database='{}' AND table='{}' AND name IN ('{}', '{}') \
             FORMAT TabSeparated",
            ch_db, ch_tbl, LSN_COLUMNS[0], LSN_COLUMNS[1]
        ))?.trim().to_string();
        if present != "2" {
            ch.query(&format!(
                "ALTER TABLE {} ADD COLUMN IF NOT EXISTS {} UInt64 DEFAULT 0, \
                 ADD COLUMN IF NOT EXISTS {} UInt64 DEFAULT 0",
                ch_table, LSN_COLUMNS[0], LSN_COLUMNS[1]
            ))?;
            info!("Added source position columns to {} (emit_lsn)", ch_table);
        }
    }

    // ── Initial loads (parallel with progress monitoring) ────────────────
    if !tables_to_load.is_empty() {
        let parallel = config.settings.parallel_loads.max(1);
        info!(
            "Loading {} tables ({} parallel)...",
            tables_to_load.len(), parallel
        );

        // Queue includes pg_rows_est for progress monitoring, the table's own
        // timezone for the load, and what the journal needs: why it is loaded,
        // and whether its rows carry a source position.
        type LoadItem = (String, String, String, String, i64, Option<String>, &'static str, bool);
        let load_items: Vec<LoadItem> = tables_to_load.iter()
            .map(|ti| {
                let ch_table = config.ch_table_name(&ti.table);
                let (ch_db, ch_tbl) = ch_table.split_once('.').unwrap_or(("default", &ch_table));
                (ti.table.clone(), ch_table.clone(), ch_db.to_string(), ch_tbl.to_string(), ti.pg_rows_est,
                 ti.timezone.clone(), load_reasons[&ti.table], config.emits_lsn(&ti.table))
            })
            .collect();

        let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let queue: Arc<Mutex<std::collections::VecDeque<LoadItem>>> =
            Arc::new(Mutex::new(load_items.into_iter().collect()));

        let mut handles = Vec::new();
        for worker_id in 0..parallel {
            let queue = Arc::clone(&queue);
            let errors = Arc::clone(&errors);
            let pg_ep = pg_ep.clone();
            let ch_ep = ch_ep.clone();
            let src_schema = src.schema.clone();
            let dst_timezone = config.store_naive_timestamps_as_timezone.clone();
            let ch_timeout = config.settings.ch_timeout_secs;
            let journal = journal.clone();

            handles.push(std::thread::spawn(move || {
                let ch = ChClient::new(&ch_ep, ch_timeout, &dst_timezone)
                    .expect("Worker CH client failed");
                let worker_pg = PgClient::connect(&pg_ep)
                    .expect("Worker PG connect failed");
                loop {
                    let item = {
                        let mut q = queue.lock().unwrap();
                        q.pop_front()
                    };
                    let (table, ch_table, ch_db, ch_tbl, pg_rows_est, table_tz, load_reason, emit_lsn) = match item {
                        Some(item) => item,
                        None => break,
                    };
                    // The load resolves naive PG timestamps once for the whole
                    // INSERT, so it needs one unambiguous timezone. A table whose
                    // DateTime columns disagree with each other has none, and is
                    // skipped — only this table; the rest of the mirror is fine.
                    if table_tz.is_none() {
                        let msg = format!(
                            "{}: cannot initial-load a table whose DateTime columns declare \
                             different timezones — migrate them together first",
                            table
                        );
                        error!("[W{}] {}", worker_id, msg);
                        errors.lock().unwrap().push(msg);
                        continue;
                    }

                    // Use the CONFIGURED timezone, not the one captured before the
                    // create/reload loop ran. That loop may have dropped and recreated
                    // this table with the configured value, and loading with the
                    // pre-recreate value writes every row an offset out — it corrupted
                    // ciqfininstancedateunc (4.7M rows, every one wrong) on 2026-09-07.
                    // Safe because the drift check now normalises both sides, so a table
                    // disagreeing with the config is always recreated before it is
                    // loaded: the configured value IS this table's value here.
                    let table_tz = dst_timezone.clone();

                    // Name AND type: the type list becomes the structure of the
                    // PostgreSQL-engine source below, so the reader parses into the
                    // types we chose rather than the ones it would have guessed.
                    // TabSeparatedRaw, not TabSeparated — the latter escapes the
                    // quotes inside DateTime64(6, 'UTC').
                    let col_response = match ch.query(&format!(
                        "SELECT name, type FROM system.columns \
                         WHERE database = '{}' AND table = '{}' \
                         AND name NOT LIKE '_pg2ch_%' ORDER BY position FORMAT TabSeparatedRaw",
                        ch_db, ch_tbl
                    )) {
                        Ok(r) => r,
                        Err(e) => {
                            error!("[W{}] Failed to get columns for {}: {:#}", worker_id, ch_table, e);
                            errors.lock().unwrap().push(format!("{}: {}", table, e));
                            continue;
                        }
                    };
                    let mut columns: Vec<String> = Vec::new();
                    let mut proxy_defs: Vec<String> = Vec::new();
                    for line in col_response.lines().filter(|l| !l.is_empty()) {
                        let mut it = line.split('\t');
                        match (it.next(), it.next()) {
                            (Some(n), Some(t)) => {
                                columns.push(format!("`{}`", n));
                                proxy_defs.push(format!("`{}` {}", n, t));
                            }
                            _ => {}
                        }
                    }
                    if proxy_defs.is_empty() {
                        let e = format!("no data columns found for {}", ch_table);
                        error!("[W{}] {}", worker_id, e);
                        errors.lock().unwrap().push(format!("{}: {}", table, e));
                        continue;
                    }

                    // Query OID right before the load to minimize the race window
                    // between OID capture and postgresql() reading the table.
                    let pg_oid: u32 = match worker_pg.query(&format!(
                        "SELECT '{}.{}'::regclass::oid", src_schema, table
                    )) {
                        Ok(rows) => rows[0][0].parse().unwrap_or(0),
                        Err(e) => {
                            error!("[W{}] Failed to get OID for {}: {:#}", worker_id, table, e);
                            0
                        }
                    };

                    // session_timezone must match THIS table's timezone: unlike a
                    // TabSeparated insert (where each column parses against its own
                    // declared timezone), postgresql() resolves naive timestamps once
                    // per request, and the resulting instant is merely copied into the
                    // column. A query-level SETTINGS overrides the client-wide default.
                    //
                    // KNOWN LIMITATION — PostgreSQL `timestamptz` (OID 1184) cannot be
                    // loaded correctly by this path at any session_timezone.
                    // ClickHouse/ClickHouse#89128: the postgresql() reader parses the
                    // output of `COPY (SELECT ...) TO STDOUT` and DISCARDS the offset, so
                    // `1999-12-31 19:00:00-05` is read as the naive `19:00:00` and then
                    // localised into session_timezone. Declaring the target column
                    // `DateTime64(p,'UTC')` does not help — the offset is already gone
                    // before the column type is consulted. Measured on 26.4.2.10: a PG
                    // value whose true instant is 1788535905 read back as 1788543104
                    // under session_timezone='UTC' (out by the PG server's +02 offset),
                    // and correctly only when session_timezone happened to equal the PG
                    // server's TimeZone.
                    //
                    // The CDC path is NOT affected: pgoutput hands us PG's text with the
                    // offset intact and `date_time_input_format=best_effort` honours it,
                    // which is the same thing the issue recommends as a workaround. So an
                    // initial load and CDC would write DIFFERENT instants into the same
                    // 1184 column — old rows wrong, new rows right, nothing flagging it.
                    //
                    // Harmless today: every one of the 1,016 timestamp columns in the
                    // mirrored schemas is `timestamp without time zone` (OID 1114), and
                    // 1114 is exactly what session_timezone is here to resolve. It would
                    // bite the first time a `timestamptz` column appears in a mirrored
                    // table. The fixes, in increasing order of cost:
                    //   - ClickHouse >= 26.7 accepts a pass-through query, so the load can
                    //     cast 1184 to text in PG and parse it here explicitly:
                    //     postgresql(..., query('SELECT ts::text ... '), ...) then
                    //     parseDateTimeBestEffort(ts, 'UTC'). Verified unavailable on 26.4.
                    //   - On 26.4, the same via `CREATE TABLE ... ENGINE = PostgreSQL`
                    //     with the 1184 columns declared String. Verified to work,
                    //     including under a deliberately mismatched session_timezone.
                    // See .claude/rules/timezones.md, "timestamptz on the load path".
                    // Read through a PostgreSQL-engine table whose structure we
                    // declare, rather than the postgresql() table function whose
                    // types ClickHouse infers. Two reasons, both measured:
                    //
                    //   - The function maps an unconstrained PG `numeric` to
                    //     Decimal(38, 19) and dies on any value >= 10^19, taking the
                    //     whole run with it. cstat.sec_dtrt.trfd did exactly that on
                    //     2026-09-14. Declaring the type ourselves reads all
                    //     2,382,042 rows, oversized value included.
                    //   - It is faster: 1481 ms against 4760 ms server-side over the
                    //     same 2.38M rows, because the reader parses into the target
                    //     type once instead of inferring and re-converting.
                    //
                    // The structure is the target table's own data columns, so the
                    // two can never disagree.
                    let proxy = format!("{}.`__pg2ch_src_{}`", ch_db, ch_tbl);
                    let create_proxy = format!(
                        "CREATE TABLE {} ({}) ENGINE = PostgreSQL({})",
                        proxy,
                        proxy_defs.join(", "),
                        postgresql_args(&pg_ep, &table, &src_schema)
                    );
                    // The reload bound: a WAL position taken before ClickHouse opens
                    // its PostgreSQL snapshot, so every transaction committed below
                    // it is in the loaded rows. Downstream, CDC rows with a lower
                    // commit LSN — replayed after this load in the same run — are
                    // then known to be already contained in it. The FLUSH position,
                    // the lower of the two: a bound that is too low only costs a few
                    // duplicate rows downstream; one that is too high would make a
                    // consumer drop a change the snapshot did not see.
                    let bound: u64 = match worker_pg
                        .query("SELECT (pg_current_wal_flush_lsn() - '0/0'::pg_lsn)::numeric::text")
                        .and_then(|r| r[0][0].parse::<u64>().context("unparseable WAL position"))
                    {
                        Ok(b) => b,
                        Err(e) => {
                            error!("[W{}] Failed to take the reload bound for {}: {:#}", worker_id, table, e);
                            errors.lock().unwrap().push(format!("{}: {:#}", table, e));
                            continue;
                        }
                    };
                    let lsn_cols = if emit_lsn {
                        (format!(", {}, {}", LSN_COLUMNS[0], LSN_COLUMNS[1]), format!(", {}, {}", bound, bound))
                    } else {
                        (String::new(), String::new())
                    };
                    let insert = format!(
                        "INSERT INTO {} ({}, _pg2ch_rel_id, _pg2ch_synced_at, _pg2ch_is_deleted, _pg2ch_version{}) \
                         SELECT *, {}, now64(), 0, 0{} FROM {} \
                         SETTINGS session_timezone = '{}'",
                        ch_table,
                        columns.join(", "),
                        lsn_cols.0,
                        pg_oid,
                        lsn_cols.1,
                        proxy,
                        table_tz
                    );
                    if let Err(e) = journal.record(&ch, Event::ReloadBegin, Entry {
                        table: &table, reason: load_reason, lsn: bound, change_lsn: bound, rows: 0,
                    }) {
                        error!("[W{}] {:#}", worker_id, e);
                        errors.lock().unwrap().push(format!("{}: {:#}", table, e));
                        continue;
                    }
                    // A proxy left over from a killed run would make CREATE fail.
                    let _ = ch.query(&format!("DROP TABLE IF EXISTS {} SYNC", proxy));
                    if let Err(e) = ch.query(&create_proxy) {
                        error!("[W{}] Failed to create load source {}: {:#}", worker_id, proxy, e);
                        errors.lock().unwrap().push(format!("{}: {}", table, e));
                        continue;
                    }

                    info!("[W{}] Loading {}.{} → {} (~{} rows)...", worker_id, src_schema, table, ch_table, pg_rows_est);

                    // Spawn progress monitor for tables with > 1M estimated rows
                    let stop_monitor = Arc::new(AtomicBool::new(false));
                    let monitor_handle = if pg_rows_est > 1_000_000 {
                        let stop = Arc::clone(&stop_monitor);
                        let mon_ch = ChClient::new(&ch_ep, 30, &dst_timezone)
                            .expect("Monitor CH client failed");
                        let mon_ch_table = ch_table.clone();
                        let mon_table = table.clone();
                        let mon_wid = worker_id;
                        let mon_est = pg_rows_est;
                        let mon_start = Instant::now();
                        Some(std::thread::spawn(move || {
                            // Rate over a sliding window, not a cumulative average.
                            //
                            // `loaded / elapsed` is the average since the load began,
                            // and a load's rate is not constant: ciqestimatenumericdata
                            // on 2026-09-14 ramped from 109k to 535k rows/s over its
                            // first hour, then plateaued. A cumulative average can only
                            // crawl toward the truth from below — it read 310k/s while
                            // the table was actually taking 519k/s — and it RISES while
                            // throughput falls, which is the opposite of what a rate is
                            // for. It also cannot track the decline at the end.
                            //
                            // The CDC path already uses a sliding window for this. This
                            // one predates it.
                            const WINDOW: Duration = Duration::from_secs(300);
                            let mut samples: std::collections::VecDeque<(Instant, u64)> =
                                std::collections::VecDeque::new();

                            std::thread::sleep(Duration::from_secs(60)); // first check after 1 min
                            while !stop.load(Ordering::Relaxed) {
                                if let Ok(count_str) = mon_ch.query(&format!(
                                    "SELECT count() FROM {} SETTINGS final = 0 FORMAT TabSeparated", mon_ch_table
                                )) {
                                    let ch_count: u64 = count_str.trim().parse().unwrap_or(0);
                                    if ch_count > 0 {
                                        let now = Instant::now();
                                        samples.push_back((now, ch_count));
                                        while let Some((t, _)) = samples.front() {
                                            if now.duration_since(*t) > WINDOW { samples.pop_front(); } else { break; }
                                        }

                                        // Needs two samples far enough apart to mean
                                        // anything. Until then say so rather than
                                        // inventing a number.
                                        let rate = match (samples.front(), samples.back()) {
                                            (Some((t0, c0)), Some((t1, c1))) => {
                                                let dt = t1.duration_since(*t0).as_secs_f64();
                                                if dt >= 30.0 && c1 > c0 {
                                                    Some((c1 - c0) as f64 / dt)
                                                } else {
                                                    None
                                                }
                                            }
                                            _ => None,
                                        };

                                        let rate_str = match rate {
                                            Some(r) => format!("{:.0}k rows/s", r / 1000.0),
                                            None => "rate pending".to_string(),
                                        };

                                        // mon_est is pg_class.reltuples — a planner
                                        // ESTIMATE, and a stale one wherever autoanalyze
                                        // has never run. Measured 6.3% low on
                                        // ciqestimatenumericdata (5.17G vs an exact
                                        // 5.52G). So the percentage is approximate, the
                                        // total is marked `~`, and the value is NOT
                                        // clamped to 100: a load that passes the
                                        // estimate should say 106%, not sit at a false
                                        // 100% for the last 17 minutes of real work.
                                        let eta = match rate {
                                            _ if mon_est <= 0 => String::new(),
                                            Some(r) if (ch_count as i64) < mon_est && r > 0.0 => {
                                                let left = (mon_est as u64 - ch_count) as f64;
                                                let secs = left / r;
                                                if secs >= 3600.0 {
                                                    format!(", ETA {:.1}h", secs / 3600.0)
                                                } else {
                                                    format!(", ETA {:.0}m", secs / 60.0)
                                                }
                                            }
                                            Some(_) => ", past estimate".to_string(),
                                            None => String::new(),
                                        };
                                        let pct = if mon_est > 0 {
                                            ch_count as f64 / mon_est as f64 * 100.0
                                        } else {
                                            0.0
                                        };
                                        info!(
                                            "[W{}] {} progress: {:.1}% ({}/~{} rows, {}{})",
                                            mon_wid, mon_table, pct, ch_count, mon_est,
                                            rate_str, eta
                                        );
                                    }
                                }
                                // Sleep 60s in 1s increments to check stop flag
                                for _ in 0..60 {
                                    if stop.load(Ordering::Relaxed) { break; }
                                    std::thread::sleep(Duration::from_secs(1));
                                }
                            }
                        }))
                    } else {
                        None
                    };

                    // Initial bulk load via postgresql() can take many hours on
                    // billion-row tables. Override the configured timeout to 24h
                    // so a slow PG side doesn't kill the load and force a restart.
                    let result = ch.query_with_timeout(&insert, 86400);
                    stop_monitor.store(true, Ordering::Relaxed);
                    if let Some(h) = monitor_handle {
                        let _ = h.join();
                    }

                    // The proxy holds no data — it is a foreign-table definition,
                    // 0 parts and 0 bytes — but leaving one behind would litter the
                    // database and block the next load's CREATE. Drop it on both
                    // paths, before the error return.
                    let _ = ch.query(&format!("DROP TABLE IF EXISTS {} SYNC", proxy));

                    if let Err(e) = result {
                        error!("[W{}] Failed to load {}: {:#}", worker_id, ch_table, e);
                        errors.lock().unwrap().push(format!("{}: {:#}", table, e));
                        continue;
                    }

                    // reload_end carries the row count, so the count must succeed: a
                    // reload_end without it would claim a completion it cannot
                    // describe. On failure the journal keeps an unmatched
                    // reload_begin, which is what an unconfirmed load is.
                    let loaded = ch.query(&format!(
                        "SELECT count() FROM {} SETTINGS final = 0 FORMAT TabSeparated", ch_table
                    ))
                    .and_then(|c| c.trim().parse::<u64>().context("unparseable count()"))
                    .and_then(|rows| {
                        journal.record(&ch, Event::ReloadEnd, Entry {
                            table: &table, reason: load_reason, lsn: bound, change_lsn: bound, rows,
                        })?;
                        Ok(rows)
                    });
                    match loaded {
                        Ok(rows) => info!("[W{}] Loaded {} rows into {}", worker_id, rows, ch_table),
                        Err(e) => {
                            error!("[W{}] Loaded {} but could not record its completion: {:#}", worker_id, ch_table, e);
                            errors.lock().unwrap().push(format!("{}: {:#}", table, e));
                        }
                    }
                }
            }));
        }

        for handle in handles {
            handle.join().expect("Worker thread panicked");
        }

        let errs = errors.lock().unwrap();
        if !errs.is_empty() {
            bail!("Initial load failed for {} tables:\n  {}", errs.len(), errs.join("\n  "));
        }
    }

    // ── Apply pending CDC changes ──────────────────────────────────────
    // Uses the LSN snapshotted BEFORE initial loads, so CDC replays any
    // changes made during loading. ReplacingMergeTree deduplicates harmlessly.
    info!("Applying pending WAL changes...");
    let cdc_tables: Vec<(String, String)> = config.table_names()
        .map(|t| (t.to_string(), config.ch_table_name(t)))
        .collect();
    let cfg = CdcConfig {
        timezone: config.store_naive_timestamps_as_timezone.clone(),
        pg: pg_ep.clone(),
        ch: ch_ep.clone(),
        slot: slot_name.clone(),
        publication: pub_name,
        tables: cdc_tables,
        emit_lsn: config.tables.iter().filter(|t| t.emit_lsn).map(|t| t.name.clone()).collect(),
        journal: journal.clone(),
        batch_size: config.settings.batch_size,
        flush_interval: Duration::from_secs(config.settings.flush_interval_secs),
        binary: config.settings.binary,
        ch_timeout_secs: config.settings.ch_timeout_secs,
        target_lsn: Some(target_lsn_str),
    };
    let applied = drain_cdc(&cfg)?;
    if applied == 0 {
        info!("No pending changes — everything is in sync.");
    }

    // ── Post-CDC integrity check ────────────────────────────────────────
    // After CDC, verify tables that were loaded this run. If a load was
    // partial (crashed mid-INSERT), CDC won't fix missing rows.
    // Next run will detect via max(_pg2ch_version)=0 check and reload.
    info!("Post-CDC integrity check...");
    let mut integrity_issues = 0;
    for ti in &table_infos {
        if !ti.ch_has_rows && ti.pg_rows_est > 1000 {
            // This table was loaded this run — verify it
            let ch_table = config.ch_table_name(&ti.table);
            let ch_count_str = ch.query(&format!(
                "SELECT count() FROM {} SETTINGS final = 0 FORMAT TabSeparated", ch_table
            ))?.trim().to_string();
            let ch_count: i64 = ch_count_str.parse().unwrap_or(0);
            if ch_count < (ti.pg_rows_est as f64 * 0.8) as i64 {
                warn!(
                    "Integrity: {} has {} CH rows vs ~{} PG estimate ({:.1}%) — possible partial load, will reload next run",
                    ti.table, ch_count, ti.pg_rows_est,
                    ch_count as f64 / ti.pg_rows_est as f64 * 100.0
                );
                integrity_issues += 1;
            }
        }
    }
    if integrity_issues == 0 {
        info!("All tables passed integrity check.");
    }

    journal.record(&ch, Event::RunEnd, Entry {
        lsn: slot_confirmed_lsn(&pg, &slot_name)?,
        ..Default::default()
    })?;

    Ok(())
}

/// The slot's `confirmed_flush_lsn` as a number, for the journal.
fn slot_confirmed_lsn(pg: &PgClient, slot: &str) -> Result<u64> {
    let rows = pg.query(&format!(
        "SELECT (confirmed_flush_lsn - '0/0'::pg_lsn)::numeric::text \
         FROM pg_replication_slots WHERE slot_name = '{}'",
        slot
    ))?;
    let v = rows.first().and_then(|r| r.first())
        .with_context(|| format!("Replication slot '{}' not found", slot))?;
    v.parse::<u64>()
        .with_context(|| format!("Unparseable confirmed_flush_lsn for slot '{}': {:?}", slot, v))
}

/// Check the configured timezone exists in ClickHouse and does not observe DST.
///
/// Both halves are load-bearing. An unknown timezone name makes ClickHouse
/// error out here rather than at the first insert. A DST-observing timezone
/// cannot faithfully store naive PostgreSQL `timestamp` values: the
/// spring-forward hour does not exist in it, so values inside that hour
/// collapse onto the hour before (two distinct PostgreSQL values become one
/// stored instant, irrecoverably), and the autumn fall-back hour occurs twice
/// so its instant is ambiguous.
fn validate_timezone_in_ch(ch: &ChClient, tz: &str, allow_dst: bool) -> Result<()> {
    // An unknown timezone makes ClickHouse fail this query.
    let observes_dst = ch
        .query(&format!(
            "SELECT timeZoneOffset(toDateTime('2024-01-15 12:00:00', '{tz}')) \
             != timeZoneOffset(toDateTime('2024-07-15 12:00:00', '{tz}')) \
             FORMAT TabSeparated"
        ))
        .with_context(|| {
            format!(
                "ClickHouse does not recognise timezone '{tz}' \
                 (see `SELECT * FROM system.time_zones`)"
            )
        })?;

    if observes_dst.trim() == "1" && allow_dst {
        // Deliberate, written-down choice — but never a quiet one.
        warn!("─────────────────────────────────────────────────────────────");
        warn!("timezone: {} observes DST (timezone_allow_dst: true)", tz);
        warn!("PostgreSQL `timestamp` values inside the spring-forward hour");
        warn!("cannot be represented in {} and are stored one hour early,", tz);
        warn!("indistinguishable from real values at that earlier hour.");
        warn!("Fall-back-hour instants are ambiguous. Both are unfixable in");
        warn!("place — repair needs a re-read from PostgreSQL by primary key.");
        warn!("See .claude/rules/timezones.md for the detection query and the");
        warn!("migration to a fixed-offset timezone.");
        warn!("─────────────────────────────────────────────────────────────");
        return Ok(());
    }

    if observes_dst.trim() == "1" {
        bail!(
            "timezone: {tz} observes daylight saving time, which cannot store \
             PostgreSQL `timestamp` values faithfully.\n\n\
             In {tz} the spring-forward hour does not exist. A PostgreSQL value \
             inside it has no representable instant, so ClickHouse folds it onto \
             the hour before — where real data already lives. Two different \
             source values then share one stored value and cannot be told apart \
             afterwards. The autumn fall-back hour has the mirror-image problem: \
             it occurs twice, so the stored instant is ambiguous.\n\n\
             Use a fixed-offset timezone. UTC is the right answer almost always:\n\n    \
             timezone: UTC\n\n\
             If this mirror already holds data on {tz} and you need it to keep \
             running while you plan a migration, opt in explicitly:\n\n    \
             timezone_allow_dst: true\n\n\
             That accepts the defect above for every future run and warns on each \
             one. Do not set it for a new mirror."
        );
    }

    info!("Timezone: {} (no DST — timestamps round-trip exactly)", tz);
    Ok(())
}

/// Resolve which timezone an existing ClickHouse table stores timestamps in,
/// and make that choice explicit in the column types.
///
/// The column type is the authority, not the config. A column that declares a
/// timezone parses and renders against that timezone no matter what the
/// session or the config says, so a table already migrated to another
/// convention is not a problem to be refused — it is a fact to be adopted.
/// That is what lets a mirror be migrated one table at a time.
///
/// Returns the table's timezone, or `None` if its DateTime columns disagree
/// with each other (which only obstructs an initial load — see the loader).
fn resolve_table_timezone(
    ch: &ChClient,
    ch_table: &str,
    config_tz: &str,
    server_tz: &str,
) -> Result<Option<String>> {
    let (ch_db, ch_tbl) = ch_table.split_once('.').unwrap_or(("default", ch_table));
    // TabSeparatedRaw: TabSeparated escapes the quotes inside the type string.
    let rows = ch.query(&format!(
        "SELECT name, type FROM system.columns \
         WHERE database='{}' AND table='{}' ORDER BY position FORMAT TabSeparatedRaw",
        ch_db, ch_tbl
    ))?;

    let mut declared: Vec<(String, String)> = Vec::new();
    let mut bare: Vec<(String, String)> = Vec::new();
    for line in rows.lines().filter(|l| !l.trim().is_empty()) {
        let Some((name, ch_type)) = line.split_once('\t') else { continue };
        if !has_datetime(ch_type) {
            continue;
        }
        match datetime_timezone(ch_type) {
            Some(tz) => declared.push((name.to_string(), tz)),
            None => bare.push((name.to_string(), ch_type.to_string())),
        }
    }

    if declared.is_empty() && bare.is_empty() {
        // No DateTime columns; the value is irrelevant for this table.
        return Ok(Some(config_tz.to_string()));
    }

    // A table whose columns disagree cannot be initial-loaded correctly: the
    // load resolves naive values once per INSERT, so only the columns matching
    // that one timezone come out right. CDC is unaffected (it parses per
    // column), so warn rather than stop.
    let distinct: HashSet<&str> = declared.iter().map(|(_, tz)| tz.as_str()).collect();
    if distinct.len() > 1 {
        warn!(
            "{} mixes timezones across its DateTime columns ({}). CDC handles this \
             correctly — each column parses against its own timezone — but an initial \
             load of this table cannot. Migrate all of a table's DateTime columns together.",
            ch_table,
            declared.iter()
                .map(|(n, tz)| format!("{}={}", n, tz))
                .collect::<Vec<_>>().join(", ")
        );
        return Ok(None);
    }

    // The table's convention: what its columns already declare, else — for a
    // table created before timezones were pinned — whatever the ClickHouse
    // server default was when it was written.
    let table_tz = match distinct.into_iter().next() {
        Some(tz) => tz.to_string(),
        None => {
            if server_tz != config_tz {
                warn!(
                    "{} predates timezone pinning, so its timestamps are stored on the \
                     ClickHouse server default '{}', not the configured '{}'. Pinning it to \
                     '{}' to record what the data actually is. To move it to '{}', rewrite it \
                     first — see .claude/rules/timezones.md — and this run will then adopt it.",
                    ch_table, server_tz, config_tz, server_tz, config_tz
                );
            }
            server_tz.to_string()
        }
    };

    if !bare.is_empty() {
        // Metadata-only: ClickHouse rewrites no data for a timezone-only
        // change, so this is safe on a table of any size.
        let clauses: Vec<String> = bare
            .iter()
            .map(|(name, ty)| {
                format!("MODIFY COLUMN `{}` {}", name, pin_datetime_timezone(ty, &table_tz))
            })
            .collect();
        ch.query(&format!("ALTER TABLE {} {}", ch_table, clauses.join(", ")))?;
        info!(
            "  Pinned timezone '{}' on {} column(s) of {} (metadata-only)",
            table_tz, bare.len(), ch_table
        );
    }

    // Reported whether or not anything was pinned above: a disagreement between
    // the table and the config is either a migration in progress or a mistake,
    // and the two are indistinguishable from here. Warn rather than inform so
    // the mistake is visible — a wrong `timezone:` no longer stops the run, and
    // silence would let it create new tables on a second convention unnoticed.
    if table_tz != config_tz {
        warn!(
            "{} stores timestamps in '{}' but the config says timezone: {} — \
             using the table's own '{}'. The column type is the authority, so this \
             is expected part-way through a per-table migration. If it is not \
             deliberate then the config is wrong: any NEW table will be created in \
             '{}', leaving the mirror on two conventions.",
            ch_table, table_tz, config_tz, table_tz, config_tz
        );
    }

    Ok(Some(table_tz))
}

/// Create CH table from PG schema using DESCRIBE TABLE postgresql().

/// The ClickHouse columns for a source table: PostgreSQL's own catalog put
/// through `typemap`, with any configured per-column override winning.
///
/// Read from `information_schema.columns` rather than
/// `DESCRIBE TABLE postgresql(...)` so the types are ours to choose. See the
/// module docs in `typemap.rs` for why that matters.
fn ch_columns_for(
    pg: &PgClient,
    config: &MirrorConfig,
    table: &str,
    pk_cols: &[String],
) -> Result<Vec<(String, String)>> {
    let rows = pg.query(&format!(
        "SELECT column_name, data_type, is_nullable, \
                coalesce(numeric_precision::text, ''), coalesce(numeric_scale::text, '') \
         FROM information_schema.columns \
         WHERE table_schema = '{}' AND table_name = '{}' \
         ORDER BY ordinal_position",
        config.source.schema, table
    ))?;
    if rows.is_empty() {
        bail!("no columns found for {}.{}", config.source.schema, table);
    }
    let tz = &config.store_naive_timestamps_as_timezone;
    let mut out = Vec::with_capacity(rows.len());
    for r in &rows {
        let name = r[0].clone();
        let col = PgColumn {
            name: name.clone(),
            data_type: r[1].clone(),
            is_nullable: r[2] == "YES",
            numeric_precision: r[3].parse().ok(),
            numeric_scale: r[4].parse().ok(),
        };
        let ty = match config.column_type_override(table, &name) {
            Some(t) => t.to_string(),
            None => ch_type_for(&col, tz, pk_cols.iter().any(|p| p == &name))
                .with_context(|| format!("{}.{}", table, name))?,
        };
        out.push((name, ty));
    }
    Ok(out)
}

fn create_ch_table(
    ch: &ChClient,
    pg: &PgClient,
    config: &MirrorConfig,
    table: &str,
    ch_table: &str,
    pk_cols: &[String],
) -> Result<()> {
    let tz = &config.store_naive_timestamps_as_timezone;
    let cols = ch_columns_for(pg, config, table, pk_cols)?;
    let mut col_defs: Vec<String> = cols
        .iter()
        .map(|(n, t)| format!("    `{}` {}", n, t))
        .collect();

    col_defs.push("    _pg2ch_rel_id UInt32 DEFAULT 0".to_string());
    col_defs.push(format!(
        "    _pg2ch_synced_at DateTime64(9, '{}') DEFAULT now64()", tz
    ));
    col_defs.push("    _pg2ch_is_deleted UInt8 DEFAULT 0".to_string());
    col_defs.push("    _pg2ch_version UInt64 DEFAULT 0".to_string());

    let ddl = format!(
        "CREATE TABLE {} (\n{}\n) ENGINE = ReplacingMergeTree(_pg2ch_version, _pg2ch_is_deleted)\nORDER BY ({})",
        ch_table,
        col_defs.join(",\n"),
        pk_cols.join(", ")
    );

    ch.query(&ddl)?;
    info!("  Created {} ({} cols, PK: ({}))", ch_table, col_defs.len() - 4, pk_cols.join(", "));
    Ok(())
}
