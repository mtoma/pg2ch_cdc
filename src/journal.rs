//! Lifecycle journal: `<destination db>._pg2ch_journal`.
//!
//! A ClickHouse materialized view on a mirror table sees every row pg2ch
//! inserts, the server-side reload `INSERT … SELECT` included. What it cannot
//! see is everything that is *not* an insert: a TRUNCATE, a DROP + CREATE, a
//! reload starting or finishing, a run failing half-way. The journal records
//! exactly those, so a downstream consumer can tell "no rows arrived" from "the
//! table was emptied", and an interrupted reload from a finished one.
//!
//! Rules, all load-bearing:
//!
//! - **Fail-closed.** A failed journal write fails the run, like a failed
//!   flush. A consumer that trusts the journal must be able to trust its
//!   silence too.
//! - **Written before the act** it announces (`reload_end` and `run_end`
//!   after, by their nature). A crash between the event and the act leaves an
//!   announced act that did not happen — harmless — never the reverse.
//! - **No TTL.** It is a handful of rows per run.
//! - **Unmatched events mean something:** `run_start` without `run_end` is a
//!   failed or killed run; `reload_begin` without `reload_end` is an
//!   interrupted reload, which the next run may treat as complete (the 80 %
//!   partial-load heuristic), so this is the only place it stays visible.
//!
//! One journal per destination database, shared by every mirror writing into
//! it — mirrors that share a database run concurrently, hence `mirror` on
//! every row. `at` is the ClickHouse server clock, not this host's.

use anyhow::{Context, Result};

use crate::clickhouse::{sql_string, ChClient};

pub const JOURNAL_TABLE: &str = "_pg2ch_journal";

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Event {
    RunStart,
    RunEnd,
    ReloadBegin,
    ReloadEnd,
    Truncate,
    TableRecreated,
}

impl Event {
    fn as_str(self) -> &'static str {
        match self {
            Event::RunStart => "run_start",
            Event::RunEnd => "run_end",
            Event::ReloadBegin => "reload_begin",
            Event::ReloadEnd => "reload_end",
            Event::Truncate => "truncate",
            Event::TableRecreated => "table_recreated",
        }
    }
}

/// One journal row. Fields that do not apply to an event stay 0 / empty.
#[derive(Debug, Clone, Default)]
pub struct Entry<'a> {
    pub table: &'a str,
    pub reason: &'a str,
    pub lsn: u64,
    pub change_lsn: u64,
    pub rows: u64,
}

#[derive(Debug, Clone)]
pub struct Journal {
    /// `db._pg2ch_journal`
    table: String,
    mirror: String,
}

impl Journal {
    pub fn new(database: &str, mirror: &str) -> Self {
        Journal { table: format!("{}.{}", database, JOURNAL_TABLE), mirror: mirror.to_string() }
    }

    pub fn create_sql(&self) -> String {
        format!(
            "CREATE TABLE IF NOT EXISTS {} (\n\
             \x20   at          DateTime64(9, 'UTC') DEFAULT now64(9),\n\
             \x20   mirror      LowCardinality(String),\n\
             \x20   table_name  String,\n\
             \x20   event       Enum8('run_start' = 1, 'run_end' = 2, 'reload_begin' = 3,\n\
             \x20                     'reload_end' = 4, 'truncate' = 5, 'table_recreated' = 6),\n\
             \x20   reason      LowCardinality(String),\n\
             \x20   lsn         UInt64,\n\
             \x20   change_lsn  UInt64,\n\
             \x20   rows        UInt64\n\
             ) ENGINE = MergeTree ORDER BY (mirror, table_name, at)",
            self.table
        )
    }

    pub fn ensure(&self, ch: &ChClient) -> Result<()> {
        ch.query(&self.create_sql())
            .with_context(|| format!("Failed to create journal {}", self.table))?;
        Ok(())
    }

    pub fn insert_sql(&self, event: Event, e: &Entry) -> String {
        format!(
            "INSERT INTO {} (mirror, table_name, event, reason, lsn, change_lsn, rows) \
             VALUES ({}, {}, '{}', {}, {}, {}, {})",
            self.table,
            sql_string(&self.mirror),
            sql_string(e.table),
            event.as_str(),
            sql_string(e.reason),
            e.lsn,
            e.change_lsn,
            e.rows
        )
    }

    /// Record one event. An error here must fail the caller: see module docs.
    pub fn record(&self, ch: &ChClient, event: Event, e: Entry) -> Result<()> {
        ch.query(&self.insert_sql(event, &e)).with_context(|| {
            format!("Failed to write journal event {} for '{}' to {}", event.as_str(), e.table, self.table)
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_lives_in_the_destination_database() {
        let j = Journal::new("db_x", "cstat");
        assert!(j.create_sql().starts_with("CREATE TABLE IF NOT EXISTS db_x._pg2ch_journal ("));
        assert!(j.create_sql().contains("ORDER BY (mirror, table_name, at)"));
        assert!(!j.create_sql().contains("TTL"));
    }

    #[test]
    fn insert_quotes_strings_and_fills_every_column() {
        let j = Journal::new("db", "m'1");
        let sql = j.insert_sql(
            Event::ReloadEnd,
            &Entry { table: "t", reason: "CREATE + LOAD", lsn: 10, change_lsn: 11, rows: 12 },
        );
        assert_eq!(
            sql,
            "INSERT INTO db._pg2ch_journal (mirror, table_name, event, reason, lsn, change_lsn, rows) \
             VALUES ('m\\'1', 't', 'reload_end', 'CREATE + LOAD', 10, 11, 12)"
        );
    }

    #[test]
    fn every_event_name_is_in_the_enum() {
        let ddl = Journal::new("d", "m").create_sql();
        for ev in [Event::RunStart, Event::RunEnd, Event::ReloadBegin, Event::ReloadEnd, Event::Truncate, Event::TableRecreated] {
            assert!(ddl.contains(&format!("'{}'", ev.as_str())), "{:?}", ev);
        }
    }
}
