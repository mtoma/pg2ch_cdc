//! YAML mirror configuration parsing.

use anyhow::{bail, Context, Result};
use serde::Deserialize;
use std::path::{Path, PathBuf};
use tracing::{info, warn};

use crate::secrets::{key, Secrets};

#[derive(Debug, Deserialize)]
pub struct MirrorConfig {
    pub mirror_name: String,
    /// Timezone that PostgreSQL's naive `timestamp` (OID 1114) values are
    /// stored in. Defaults to UTC, which is the only sensible default: it is
    /// the choice under which every wall clock round-trips.
    ///
    /// Accepts the old name `timezone:` as an alias so existing configs keep
    /// working. Set it explicitly to the value a pre-existing mirror is
    /// already on, or its tables migrate to UTC the next time each is loaded.
    ///
    /// This governs *created* tables. It says nothing about `timestamptz`
    /// (OID 1184), which the initial load cannot handle at any value — see the
    /// KNOWN LIMITATION note at the load path in orchestrator.rs.
    #[serde(default = "default_naive_timestamp_timezone", alias = "timezone")]
    pub store_naive_timestamps_as_timezone: String,
    /// Opt in to a DST-observing timezone, accepting that PostgreSQL values
    /// in the spring-forward gap cannot be stored faithfully.
    ///
    /// Exists for mirrors that already hold data on a DST timezone, where
    /// refusing to start would be worse than continuing with a known, bounded
    /// defect. Never defaulted on: the caller has to write it down, and every
    /// run warns. Do not set it for a new mirror.
    #[serde(default)]
    pub timezone_allow_dst: bool,
    /// Per-column ClickHouse type overrides, for the exceptions the mapping
    /// in `typemap.rs` should not be bent to accommodate.
    ///
    /// ```yaml
    /// column_types:
    ///   sec_dtrt:
    ///     trfd: Nullable(Decimal(76, 19))
    /// ```
    ///
    /// The value is written verbatim into the CREATE, into the load's
    /// PostgreSQL-engine source, and into the drift comparison — all three, or
    /// the override reads as drift and the next load silently reverts it.
    #[serde(default)]
    pub column_types: std::collections::HashMap<String, std::collections::HashMap<String, String>>,
    pub source: SourceConfig,
    pub destination: DestinationConfig,
    #[serde(default)]
    pub settings: Settings,
    pub tables: Vec<TableEntry>,
}

/// One entry of `tables:`. Either a bare name, as every config has always
/// written it, or a map carrying per-table options:
///
/// ```yaml
/// tables:
///   - plain_table
///   - name: tracked_table
///     emit_lsn: true
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct TableEntry {
    pub name: String,
    /// Fill `_pg2ch_lsn` / `_pg2ch_change_lsn` on every row written to this
    /// table: the source position of the change, deterministic on replay.
    /// Opt-in, so a mirror pays for the two columns only where a consumer
    /// needs source order. See README "Source position columns".
    pub emit_lsn: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TableOptions {
    name: String,
    #[serde(default)]
    emit_lsn: bool,
}

impl<'de> Deserialize<'de> for TableEntry {
    // Hand-written rather than `#[serde(untagged)]`: untagged reports every
    // mistake in a map entry (a typo'd key, a non-bool) as the useless "did not
    // match any variant". Here the map goes through `TableOptions`, whose
    // `deny_unknown_fields` names the offending key.
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = TableEntry;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a table name, or a map with `name:` and options")
            }
            fn visit_str<E: serde::de::Error>(self, s: &str) -> Result<TableEntry, E> {
                Ok(TableEntry { name: s.to_string(), emit_lsn: false })
            }
            fn visit_map<M: serde::de::MapAccess<'de>>(self, m: M) -> Result<TableEntry, M::Error> {
                let o = TableOptions::deserialize(serde::de::value::MapAccessDeserializer::new(m))?;
                Ok(TableEntry { name: o.name, emit_lsn: o.emit_lsn })
            }
        }
        d.deserialize_any(V)
    }
}

/// Reject an explicitly-empty timezone at config-load time.
///
/// PostgreSQL `timestamp` carries no timezone; ClickHouse `DateTime64` is
/// always an instant plus a display timezone. Something has to say which
/// timezone the wall clocks are in, and the alternative to this setting is the
/// ClickHouse server's own default — invisible in the config, different between
/// deployments, and silently changing the meaning of stored data if altered.
/// So the setting always has a value: absent means UTC, never "the server's".
///
/// The value must not observe DST. In a zone that springs forward, one hour a
/// year does not exist, so the naive PostgreSQL values inside it cannot be
/// represented at all and collapse onto the hour before; the autumn fall-back
/// hour occurs twice and is stored ambiguously. `validate_timezone_in_ch`
/// enforces this against ClickHouse's own timezone database.
pub fn validate_timezone(tz: &str) -> Result<()> {
    if tz.trim().is_empty() {
        anyhow::bail!(
            "`store_naive_timestamps_as_timezone:` is set but empty.\n\n\
             Either remove the key entirely — it defaults to UTC, which is the value\n\
             under which every PostgreSQL wall clock round-trips — or name a\n\
             timezone. An empty string would fall back to the ClickHouse server's\n\
             own default, which is invisible from this config, differs between\n\
             deployments, and silently reinterprets stored data if it is changed.\n\n\
             For a mirror that ALREADY holds data, set this to the timezone that\n\
             data is on, or its tables migrate the next time each one is loaded.\n\n\
             A zone that observes DST cannot represent one hour per year and is\n\
             rejected unless `timezone_allow_dst: true` is also set."
        );
    }
    if tz != tz.trim() {
        anyhow::bail!(
            "`store_naive_timestamps_as_timezone:` must not have leading or trailing whitespace: {:?}",
            tz
        );
    }
    Ok(())
}

/// The `source:` section. Connection details come in exactly one of two forms:
///
/// - `server:` + `role:` — looked up in the secrets file (see `secrets.rs`).
/// - `host:` / `port:` / `user:` / `password:` written in the YAML. **Legacy**,
///   accepted for one transition release so a rebuilt binary keeps running
///   configs that have not been rewritten yet; it warns on every run.
///
/// Both forms, or neither, is an error: a section that could silently take its
/// password from either place is how a stale one keeps being used.
/// Resolve with `MirrorConfig::endpoints` (or `resolve_endpoints`).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceConfig {
    #[serde(default)]
    pub server: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub host: Option<String>,
    #[serde(default)]
    pub port: Option<u16>,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default, deserialize_with = "present_or_null")]
    pub password: Option<String>,
    pub database: String,
    pub schema: String,
}

/// The `destination:` section. Same two forms as `SourceConfig`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DestinationConfig {
    #[serde(default)]
    pub server: Option<String>,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub host: Option<String>,
    #[serde(default)]
    pub port: Option<u16>,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default, deserialize_with = "present_or_null")]
    pub password: Option<String>,
    pub database: String,
}

/// A legacy `password:` written with nothing after it (YAML null) has always
/// meant the empty password, so a present-but-null key is `Some("")`; only an
/// absent key is `None`.
fn present_or_null<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    Ok(Some(Option::<String>::deserialize(d)?.unwrap_or_default()))
}

// Hand-written so a `{:?}` of the config can never print a password.
impl std::fmt::Debug for SourceConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SourceConfig")
            .field("server", &self.server).field("role", &self.role)
            .field("host", &self.host).field("port", &self.port).field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("database", &self.database).field("schema", &self.schema)
            .finish()
    }
}

impl std::fmt::Debug for DestinationConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DestinationConfig")
            .field("server", &self.server).field("role", &self.role)
            .field("host", &self.host).field("port", &self.port).field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("database", &self.database)
            .finish()
    }
}

/// A resolved PostgreSQL connection.
#[derive(Clone, PartialEq)]
pub struct PgEndpoint {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
    pub password: String,
    /// libpq `sslmode`; `None` leaves libpq's own default.
    pub sslmode: Option<String>,
}

/// A resolved ClickHouse HTTP(S) connection.
#[derive(Clone, PartialEq)]
pub struct ChEndpoint {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    /// HTTPS instead of HTTP.
    pub secure: bool,
    /// PEM file of a CA to trust in addition to the system store. Always set
    /// when `secure` is, for an endpoint resolved from the secrets file.
    pub ca_cert: Option<PathBuf>,
}

impl ChEndpoint {
    /// `http://host:port`, or `https://` for a secure endpoint.
    pub fn base_url(&self) -> String {
        let scheme = if self.secure { "https" } else { "http" };
        format!("{}://{}:{}", scheme, self.host, self.port)
    }
}

impl std::fmt::Debug for PgEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgEndpoint")
            .field("host", &self.host).field("port", &self.port)
            .field("database", &self.database).field("user", &self.user)
            .field("password", &"<redacted>").field("sslmode", &self.sslmode)
            .finish()
    }
}

impl std::fmt::Debug for ChEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChEndpoint")
            .field("host", &self.host).field("port", &self.port).field("user", &self.user)
            .field("password", &"<redacted>").field("secure", &self.secure)
            .field("ca_cert", &self.ca_cert)
            .finish()
    }
}

/// Environment variable naming the secrets file when `--secrets-file` is not given.
pub const SECRETS_FILE_ENV: &str = "PG2CH_SECRETS_FILE";

/// Where the secrets file is: the `--secrets-file` flag, else `$PG2CH_SECRETS_FILE`.
/// No default path — `None` here is only an error if a section asks for it.
pub fn secrets_file_path(flag: Option<&Path>) -> Option<PathBuf> {
    flag.map(Path::to_path_buf)
        .or_else(|| std::env::var_os(SECRETS_FILE_ENV).map(PathBuf::from))
}

/// Which of the two forms a section is written in.
enum Form<'a> {
    Secrets { server: &'a str, role: &'a str },
    Literal { host: &'a str, port: Option<u16>, user: &'a str, password: &'a str },
}

fn section_form<'a>(
    section: &str,
    server: &'a Option<String>,
    role: &'a Option<String>,
    host: &'a Option<String>,
    port: &Option<u16>,
    user: &'a Option<String>,
    password: &'a Option<String>,
) -> Result<Form<'a>> {
    let named = server.is_some() || role.is_some();
    let literal = host.is_some() || port.is_some() || user.is_some() || password.is_some();
    match (named, literal) {
        (true, true) => bail!(
            "`{section}:` has both `server:`/`role:` and literal host/port/user/password. \
             Use exactly one form; `server:` + `role:` is the supported one."
        ),
        (false, false) => bail!(
            "`{section}:` has no connection details: set `server:` and `role:` \
             (resolved from the secrets file)."
        ),
        (true, false) => match (server, role) {
            (Some(server), Some(role)) => Ok(Form::Secrets { server, role }),
            _ => bail!("`{section}:` needs both `server:` and `role:`"),
        },
        (false, true) => match (host, user, password) {
            (Some(host), Some(user), Some(password)) => {
                Ok(Form::Literal { host, port: *port, user, password })
            }
            _ => bail!("`{section}:` (legacy literal form) needs `host:`, `user:` and `password:`"),
        },
    }
}

/// Resolve both sections to connections. The secrets file is read only if a
/// section uses `server:` + `role:`, and then it must exist.
pub fn resolve_endpoints(
    source: &SourceConfig,
    destination: &DestinationConfig,
    secrets_file: Option<&Path>,
) -> Result<(PgEndpoint, ChEndpoint)> {
    let src_form = section_form(
        "source", &source.server, &source.role,
        &source.host, &source.port, &source.user, &source.password,
    )?;
    let dst_form = section_form(
        "destination", &destination.server, &destination.role,
        &destination.host, &destination.port, &destination.user, &destination.password,
    )?;

    let needs_secrets = matches!(src_form, Form::Secrets { .. }) || matches!(dst_form, Form::Secrets { .. });
    let secrets = if needs_secrets {
        let path = secrets_file.with_context(|| format!(
            "`server:`/`role:` needs a secrets file: pass --secrets-file or set {}",
            SECRETS_FILE_ENV
        ))?;
        Some(Secrets::load(path)?)
    } else {
        None
    };

    let pg = match src_form {
        Form::Secrets { server, role } => {
            let s = secrets.as_ref().expect("loaded above");
            info!("source: server={} role={} from {}", server, role, s.path().display());
            PgEndpoint {
                host: s.get(&key(&["PG", server, "HOST"]))?.to_string(),
                port: s.get_port(&key(&["PG", server, "PORT"]))?,
                database: source.database.clone(),
                user: s.get(&key(&["PG", server, role, "USER"]))?.to_string(),
                password: s.get(&key(&["PG", server, role, "PASSWORD"]))?.to_string(),
                sslmode: s.get_optional(&key(&["PG", server, "SSLMODE"])).map(str::to_string),
            }
        }
        Form::Literal { host, port, user, password } => {
            warn!("source: DEPRECATED literal host/user/password in the YAML — use `server:` + `role:`");
            PgEndpoint {
                host: host.to_string(),
                port: port.unwrap_or(5432),
                database: source.database.clone(),
                user: user.to_string(),
                password: password.to_string(),
                sslmode: None,
            }
        }
    };

    let ch = match dst_form {
        Form::Secrets { server, role } => {
            let s = secrets.as_ref().expect("loaded above");
            info!("destination: server={} role={} from {}", server, role, s.path().display());
            let secure = s.get_bool(&key(&["CH", server, "SECURE"]))?;
            let ca_cert = if secure {
                Some(PathBuf::from(s.get(&key(&["CH", server, "CA_CERT"]))?))
            } else {
                None
            };
            ChEndpoint {
                host: s.get(&key(&["CH", server, "HOST"]))?.to_string(),
                port: s.get_port(&key(&["CH", server, "PORT"]))?,
                user: s.get(&key(&["CH", server, role, "USER"]))?.to_string(),
                password: s.get(&key(&["CH", server, role, "PASSWORD"]))?.to_string(),
                secure,
                ca_cert,
            }
        }
        Form::Literal { host, port, user, password } => {
            warn!("destination: DEPRECATED literal host/user/password in the YAML — use `server:` + `role:`");
            ChEndpoint {
                host: host.to_string(),
                port: port.unwrap_or(8123),
                user: user.to_string(),
                password: password.to_string(),
                secure: false,
                ca_cert: None,
            }
        }
    };
    // The endpoint actually used, so a log proves which listener a run talked
    // to rather than leaving it to be inferred from the secrets file.
    match &ch.ca_cert {
        Some(ca) => info!("destination: {} (trusting CA {})", ch.base_url(), ca.display()),
        None => info!("destination: {}", ch.base_url()),
    }
    Ok((pg, ch))
}

#[derive(Debug, Deserialize)]
pub struct Settings {
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    #[serde(default = "default_flush_interval")]
    pub flush_interval_secs: u64,
    #[serde(default = "default_parallel_loads")]
    pub parallel_loads: usize,
    #[serde(default)]
    pub binary: bool,
    /// HTTP timeout in seconds for ClickHouse queries (initial load can be slow)
    #[serde(default = "default_ch_timeout")]
    pub ch_timeout_secs: u64,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            batch_size: default_batch_size(),
            flush_interval_secs: default_flush_interval(),
            parallel_loads: default_parallel_loads(),
            binary: false,
            ch_timeout_secs: default_ch_timeout(),
        }
    }
}

pub fn default_naive_timestamp_timezone() -> String { "UTC".to_string() }
fn default_batch_size() -> usize { 100_000 }
fn default_flush_interval() -> u64 { 30 }
fn default_parallel_loads() -> usize { 4 }
fn default_ch_timeout() -> u64 { 3600 }

impl MirrorConfig {
    /// The configured ClickHouse type for `table.column`, if one is declared.
    pub fn column_type_override(&self, table: &str, column: &str) -> Option<&str> {
        self.column_types.get(table)?.get(column).map(|s| s.as_str())
    }

    pub fn load(path: &Path) -> Result<Self> {
        let contents = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read config file: {}", path.display()))?;
        let config: MirrorConfig = serde_yaml::from_str(&contents)
            .with_context(|| format!("Failed to parse config file: {}", path.display()))?;

        config.validate().with_context(|| format!("In config file: {}", path.display()))?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        if self.tables.is_empty() {
            anyhow::bail!("No tables specified");
        }
        // A table listed twice could carry two different `emit_lsn` values,
        // and which one won would depend on lookup order.
        let mut seen = std::collections::HashSet::new();
        for t in &self.tables {
            if !seen.insert(t.name.as_str()) {
                anyhow::bail!("Table `{}` is listed more than once in `tables:`", t.name);
            }
        }
        validate_timezone(&self.store_naive_timestamps_as_timezone)
    }

    /// Source table names, in config order.
    pub fn table_names(&self) -> impl Iterator<Item = &str> {
        self.tables.iter().map(|t| t.name.as_str())
    }

    /// Whether `table` opted in to the source position columns.
    pub fn emits_lsn(&self, table: &str) -> bool {
        self.tables.iter().any(|t| t.name == table && t.emit_lsn)
    }

    /// Resolve `source:` and `destination:` to connections.
    pub fn endpoints(&self, secrets_file: Option<&Path>) -> Result<(PgEndpoint, ChEndpoint)> {
        resolve_endpoints(&self.source, &self.destination, secrets_file)
    }

    /// Publication name: pg2ch_{mirror_name}
    pub fn publication_name(&self) -> String {
        format!("pg2ch_{}", self.mirror_name)
    }

    /// Slot name: pg2ch_{mirror_name}
    pub fn slot_name(&self) -> String {
        format!("pg2ch_{}", self.mirror_name)
    }

    /// ClickHouse table name for a given source table: {database}.{table}
    pub fn ch_table_name(&self, table: &str) -> String {
        format!("{}.{}", self.destination.database, table)
    }
}

#[cfg(test)]
mod endpoint_tests {
    use super::*;
    use std::io::Write;

    const SECRETS: &str = "\
PG_PROVIDERS_HOST=pg.example
PG_PROVIDERS_PORT=5433
PG_PROVIDERS_SSLMODE=require
PG_PROVIDERS_CLICKHOUSE_USER=pguser
PG_PROVIDERS_CLICKHOUSE_PASSWORD=pg pass'\\
CH_MAIN_HOST=ch.example
CH_MAIN_PORT=8443
CH_MAIN_SECURE=true
CH_MAIN_CA_CERT=/etc/ca.pem
CH_MAIN_WRITER_USER=chuser
CH_MAIN_WRITER_PASSWORD=chpass
CH_PLAIN_HOST=ch2
CH_PLAIN_PORT=8123
CH_PLAIN_SECURE=false
CH_PLAIN_WRITER_USER=u
CH_PLAIN_WRITER_PASSWORD=p
CH_NOCA_HOST=ch3
CH_NOCA_PORT=8443
CH_NOCA_SECURE=true
CH_NOCA_WRITER_USER=u
CH_NOCA_WRITER_PASSWORD=p
";

    fn secrets_file(text: &str) -> tempfile_path::TempPath {
        tempfile_path::write(text)
    }

    // Minimal temp file without a new dependency.
    mod tempfile_path {
        use super::*;
        pub struct TempPath(pub PathBuf);
        impl Drop for TempPath {
            fn drop(&mut self) { let _ = std::fs::remove_file(&self.0); }
        }
        pub fn write(text: &str) -> TempPath {
            static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
            let p = std::env::temp_dir().join(format!(
                "pg2ch_secrets_test_{}_{}.env",
                std::process::id(),
                N.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            ));
            std::fs::File::create(&p).unwrap().write_all(text.as_bytes()).unwrap();
            TempPath(p)
        }
    }

    fn sections(yaml: &str) -> (SourceConfig, DestinationConfig) {
        #[derive(Deserialize)]
        struct Both { source: SourceConfig, destination: DestinationConfig }
        let b: Both = serde_yaml::from_str(yaml).unwrap();
        (b.source, b.destination)
    }

    fn resolve(yaml: &str, secrets: Option<&Path>) -> Result<(PgEndpoint, ChEndpoint)> {
        let (s, d) = sections(yaml);
        resolve_endpoints(&s, &d, secrets)
    }

    #[test]
    fn server_role_resolves_every_field() {
        let f = secrets_file(SECRETS);
        let (pg, ch) = resolve(
            "source: { server: providers, role: clickhouse, database: db, schema: s }\n\
             destination: { server: main, role: writer, database: chdb }",
            Some(&f.0),
        ).unwrap();
        assert!(pg == PgEndpoint {
            host: "pg.example".into(), port: 5433, database: "db".into(),
            user: "pguser".into(), password: "pg pass'\\".into(), sslmode: Some("require".into()),
        });
        assert!(ch == ChEndpoint {
            host: "ch.example".into(), port: 8443, user: "chuser".into(), password: "chpass".into(),
            secure: true, ca_cert: Some(PathBuf::from("/etc/ca.pem")),
        });
    }

    #[test]
    fn insecure_ch_needs_no_ca() {
        let f = secrets_file(SECRETS);
        let (_, ch) = resolve(
            "source: { server: providers, role: clickhouse, database: db, schema: s }\n\
             destination: { server: plain, role: writer, database: chdb }",
            Some(&f.0),
        ).unwrap();
        assert!(!ch.secure && ch.ca_cert.is_none());
    }

    #[test]
    fn secure_without_ca_names_the_key() {
        let f = secrets_file(SECRETS);
        let e = resolve(
            "source: { server: providers, role: clickhouse, database: db, schema: s }\n\
             destination: { server: noca, role: writer, database: chdb }",
            Some(&f.0),
        ).err().unwrap().to_string();
        assert!(e.starts_with("CH_NOCA_CA_CERT is not set in"), "{}", e);
    }

    #[test]
    fn missing_role_key_names_the_key() {
        let f = secrets_file(SECRETS);
        let e = resolve(
            "source: { server: providers, role: adm, database: db, schema: s }\n\
             destination: { server: main, role: writer, database: chdb }",
            Some(&f.0),
        ).err().unwrap().to_string();
        assert!(e.starts_with("PG_PROVIDERS_ADM_USER is not set in"), "{}", e);
    }

    #[test]
    fn server_role_without_secrets_file_is_an_error() {
        let e = resolve(
            "source: { server: providers, role: clickhouse, database: db, schema: s }\n\
             destination: { server: main, role: writer, database: chdb }",
            None,
        ).err().unwrap().to_string();
        assert!(e.contains("--secrets-file") && e.contains(SECRETS_FILE_ENV), "{}", e);
    }

    #[test]
    fn legacy_form_still_resolves_without_a_secrets_file() {
        let (pg, ch) = resolve(
            "source: { host: pg, user: u, password: p, database: db, schema: s }\n\
             destination: { host: ch, port: 9000, user: u, password: p, database: chdb }",
            None,
        ).unwrap();
        assert_eq!((pg.port, pg.sslmode.as_deref()), (5432, None));
        assert_eq!((ch.port, ch.secure), (9000, false));
    }

    #[test]
    fn legacy_empty_password_is_the_empty_string() {
        // How tests/*.sh write it when TEST_CH_PASSWORD is "".
        let (_, ch) = resolve(
            "source: { host: pg, user: u, password: p, database: db, schema: s }\n\
             destination:\n  host: ch\n  user: default\n  password: \n  database: chdb\n",
            None,
        ).unwrap();
        assert_eq!(ch.password, "");
    }

    #[test]
    fn both_forms_is_an_error() {
        let e = resolve(
            "source: { server: providers, role: clickhouse, host: pg, database: db, schema: s }\n\
             destination: { host: ch, user: u, password: p, database: chdb }",
            None,
        ).err().unwrap().to_string();
        assert!(e.contains("`source:` has both"), "{}", e);
    }

    #[test]
    fn neither_form_is_an_error() {
        let e = resolve(
            "source: { host: pg, user: u, password: p, database: db, schema: s }\n\
             destination: { database: chdb }",
            None,
        ).err().unwrap().to_string();
        assert!(e.contains("`destination:` has no connection details"), "{}", e);
    }

    #[test]
    fn half_a_form_is_an_error() {
        let e = resolve(
            "source: { server: providers, database: db, schema: s }\n\
             destination: { host: ch, user: u, password: p, database: chdb }",
            None,
        ).err().unwrap().to_string();
        assert!(e.contains("needs both `server:` and `role:`"), "{}", e);
        let e = resolve(
            "source: { host: pg, password: p, database: db, schema: s }\n\
             destination: { host: ch, user: u, password: p, database: chdb }",
            None,
        ).err().unwrap().to_string();
        assert!(e.contains("needs `host:`, `user:` and `password:`"), "{}", e);
    }

    #[test]
    fn unknown_key_is_rejected() {
        #[derive(Deserialize, Debug)]
        #[allow(dead_code)]
        struct Both { source: SourceConfig }
        assert!(serde_yaml::from_str::<Both>("source: { sever: x, role: r, database: d, schema: s }").is_err());
    }

    #[test]
    fn debug_never_prints_a_password() {
        let (s, d) = sections(
            "source: { host: pg, user: u, password: SECRETXYZ, database: db, schema: s }\n\
             destination: { host: ch, user: u, password: SECRETXYZ, database: chdb }",
        );
        let (pg, ch) = resolve_endpoints(&s, &d, None).unwrap();
        for out in [format!("{:?}", s), format!("{:?}", d), format!("{:?}", pg), format!("{:?}", ch)] {
            assert!(!out.contains("SECRETXYZ"), "{}", out);
        }
    }
}

#[cfg(test)]
mod table_entry_tests {
    use super::*;

    fn tables(yaml: &str) -> Result<Vec<TableEntry>, serde_yaml::Error> {
        serde_yaml::from_str(yaml)
    }

    #[test]
    fn plain_names_still_parse() {
        let t = tables("- a\n- b\n").unwrap();
        assert_eq!(t, vec![
            TableEntry { name: "a".into(), emit_lsn: false },
            TableEntry { name: "b".into(), emit_lsn: false },
        ]);
    }

    #[test]
    fn map_entry_carries_emit_lsn() {
        let t = tables("- a\n- name: b\n  emit_lsn: true\n- name: c\n").unwrap();
        assert!(!t[0].emit_lsn);
        assert_eq!(t[1], TableEntry { name: "b".into(), emit_lsn: true });
        assert_eq!(t[2], TableEntry { name: "c".into(), emit_lsn: false });
    }

    #[test]
    fn typo_in_a_map_entry_names_the_key() {
        let e = tables("- name: b\n  emit_lns: true\n").unwrap_err().to_string();
        assert!(e.contains("emit_lns"), "{}", e);
    }

    #[test]
    fn map_entry_without_name_is_an_error() {
        assert!(tables("- emit_lsn: true\n").is_err());
    }

    fn config(tables_yaml: &str) -> MirrorConfig {
        serde_yaml::from_str(&format!(
            "mirror_name: m\n\
             source: {{ server: s, role: r, database: d, schema: sc }}\n\
             destination: {{ server: c, role: w, database: db }}\n\
             tables:\n{}",
            tables_yaml
        )).unwrap()
    }

    #[test]
    fn emits_lsn_is_per_table() {
        let c = config("  - a\n  - name: b\n    emit_lsn: true\n");
        c.validate().unwrap();
        assert!(!c.emits_lsn("a"));
        assert!(c.emits_lsn("b"));
        assert!(!c.emits_lsn("not_listed"));
        assert_eq!(c.table_names().collect::<Vec<_>>(), vec!["a", "b"]);
    }

    #[test]
    fn duplicate_table_is_rejected() {
        let c = config("  - a\n  - name: a\n    emit_lsn: true\n");
        let e = c.validate().unwrap_err().to_string();
        assert!(e.contains("more than once"), "{}", e);
    }
}
