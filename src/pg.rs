//! Thin PostgreSQL client for metadata queries.
//!
//! Two methods: execute(sql) for DDL, query(sql) for SELECTs.
//! All logic lives in SQL strings — no ORM, no abstractions.

use anyhow::{bail, Result};
use tracing::info;

use crate::config::PgEndpoint;

pub struct PgClient {
    conn: libpq::Connection,
}

fn pg_error(r: &libpq::PQResult) -> String {
    r.error_message()
        .ok()
        .flatten()
        .unwrap_or_else(|| "unknown error".to_string())
}

impl PgClient {
    pub fn connect(ep: &PgEndpoint) -> Result<Self> {
        let conn = libpq::Connection::new(&conninfo(ep, &[]))
            .map_err(|e| anyhow::anyhow!("PG connect failed: {}", e))?;
        if conn.status() != libpq::connection::Status::Ok {
            bail!("PG connect failed: {}", conn.error_message().unwrap_or("unknown"));
        }
        info!("Connected to PostgreSQL {}:{}/{}", ep.host, ep.port, ep.database);
        Ok(Self { conn })
    }

    /// Run a DDL/DML statement (CREATE, ALTER, INSERT, ...). Crashes on error.
    pub fn execute(&self, sql: &str) -> Result<()> {
        let r = self.conn.exec(sql);
        match r.status() {
            libpq::Status::CommandOk | libpq::Status::TuplesOk => Ok(()),
            s => bail!("PG exec failed ({:?}): {}\nSQL: {}", s, pg_error(&r), sql),
        }
    }

    /// Run a SELECT. Returns rows as Vec<Vec<String>>. Crashes on error.
    pub fn query(&self, sql: &str) -> Result<Vec<Vec<String>>> {
        let r = self.conn.exec(sql);
        match r.status() {
            libpq::Status::TuplesOk => {},
            s => bail!("PG query failed ({:?}): {}\nSQL: {}", s, pg_error(&r), sql),
        }
        let mut rows = Vec::with_capacity(r.ntuples());
        for i in 0..r.ntuples() {
            let mut row = Vec::with_capacity(r.nfields());
            for j in 0..r.nfields() {
                let val = r.value(i, j)
                    .map(|b| String::from_utf8_lossy(b).into_owned())
                    .unwrap_or_default();
                row.push(val);
            }
            rows.push(row);
        }
        Ok(rows)
    }
}

/// libpq conninfo string for `ep`, plus `extra` keywords (replication,
/// keepalives, ...). Every value is quoted, so a password containing spaces,
/// quotes or backslashes reaches the server intact.
pub fn conninfo(ep: &PgEndpoint, extra: &[(&str, &str)]) -> String {
    let port = ep.port.to_string();
    let mut parts: Vec<(&str, &str)> = vec![
        ("host", &ep.host),
        ("port", &port),
        ("dbname", &ep.database),
        ("user", &ep.user),
        ("password", &ep.password),
    ];
    if let Some(sslmode) = &ep.sslmode {
        parts.push(("sslmode", sslmode));
    }
    parts.extend_from_slice(extra);
    parts.iter()
        .map(|(k, v)| format!("{}={}", k, conninfo_quote(v)))
        .collect::<Vec<_>>()
        .join(" ")
}

/// `'value'` with `\` and `'` backslash-escaped, as libpq's parser expects.
fn conninfo_quote(v: &str) -> String {
    format!("'{}'", v.replace('\\', "\\\\").replace('\'', "\\'"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ep(password: &str, sslmode: Option<&str>) -> PgEndpoint {
        PgEndpoint {
            host: "h".into(), port: 5432, database: "d".into(), user: "u".into(),
            password: password.into(), sslmode: sslmode.map(String::from),
        }
    }

    #[test]
    fn quotes_every_value() {
        assert_eq!(
            conninfo(&ep(r"a b'c\d", None), &[]),
            r"host='h' port='5432' dbname='d' user='u' password='a b\'c\\d'"
        );
    }

    #[test]
    fn sslmode_and_extras_appended() {
        assert_eq!(
            conninfo(&ep("p", Some("verify-full")), &[("replication", "database")]),
            "host='h' port='5432' dbname='d' user='u' password='p' sslmode='verify-full' replication='database'"
        );
    }
}
