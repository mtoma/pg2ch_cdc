//! Credentials file: hosts, ports, TLS settings, users and passwords for every
//! connection, kept out of the mirror YAML so that a password rotation, a move
//! to TLS or a switch to another server is an edit of one file.
//!
//! Format: `KEY=VALUE` lines. Blank lines and `#` comments are skipped; key
//! and value are trimmed. Any other line without `=`, or with an empty key, is
//! an error naming `file:line`.
//!
//! Keys, for a logical server name `<S>` and a role `<R>` (both upper-cased):
//!
//! ```text
//! PG_<S>_HOST  PG_<S>_PORT  [PG_<S>_SSLMODE]  PG_<S>_<R>_USER  PG_<S>_<R>_PASSWORD
//! CH_<S>_HOST  CH_<S>_PORT  CH_<S>_SECURE (true|false)  [CH_<S>_CA_CERT]
//! CH_<S>_<R>_USER  CH_<S>_<R>_PASSWORD
//! ```
//!
//! `CH_<S>_CA_CERT` (a PEM file) is required when `CH_<S>_SECURE` is true.
//!
//! There are deliberately no default values. A missing file or key is fatal
//! and names what is missing: a fallback is how a stale password or server
//! keeps being used silently.

use anyhow::{bail, Context, Result};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

pub struct Secrets {
    path: PathBuf,
    values: HashMap<String, String>,
}

impl Secrets {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read secrets file: {}", path.display()))?;
        Self::parse(&text, path)
    }

    pub fn parse(text: &str, path: &Path) -> Result<Self> {
        let mut values = HashMap::new();
        for (i, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            match line.split_once('=') {
                Some((key, value)) if !key.trim().is_empty() => {
                    values.insert(key.trim().to_string(), value.trim().to_string());
                }
                _ => bail!("{}:{}: expected KEY=VALUE", path.display(), i + 1),
            }
        }
        Ok(Self { path: path.to_path_buf(), values })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Value of `key`; an error naming the key if it is not set.
    pub fn get(&self, key: &str) -> Result<&str> {
        match self.values.get(key) {
            Some(v) => Ok(v),
            None => bail!("{} is not set in {}", key, self.path.display()),
        }
    }

    /// Value of an optional key. Unset and empty both mean "not set".
    pub fn get_optional(&self, key: &str) -> Option<&str> {
        self.values.get(key).map(|v| v.as_str()).filter(|v| !v.is_empty())
    }

    pub fn get_port(&self, key: &str) -> Result<u16> {
        let v = self.get(key)?;
        v.parse()
            .with_context(|| format!("{} in {} is not a valid port", key, self.path.display()))
    }

    pub fn get_bool(&self, key: &str) -> Result<bool> {
        match self.get(key)?.to_ascii_lowercase().as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            other => bail!(
                "{} in {} must be true or false, got {:?}",
                key, self.path.display(), other
            ),
        }
    }
}

/// `PG_PROVIDERS_CLICKHOUSE_USER` from ("PG", "providers", "clickhouse", "USER").
pub fn key(parts: &[&str]) -> String {
    parts.iter().map(|p| p.to_uppercase()).collect::<Vec<_>>().join("_")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Result<Secrets> {
        Secrets::parse(text, Path::new("test.env"))
    }

    #[test]
    fn parses_trims_and_skips_comments() {
        let s = parse("# comment\n\n  A = 1 \nB=x=y\nC=\n").unwrap();
        assert_eq!(s.get("A").unwrap(), "1");
        assert_eq!(s.get("B").unwrap(), "x=y");
        assert_eq!(s.get("C").unwrap(), "");
        assert_eq!(s.get_optional("C"), None);
    }

    #[test]
    fn malformed_line_names_file_and_line() {
        let e = parse("A=1\nnot a pair\n").err().unwrap().to_string();
        assert_eq!(e, "test.env:2: expected KEY=VALUE");
        let e = parse(" =1\n").err().unwrap().to_string();
        assert_eq!(e, "test.env:1: expected KEY=VALUE");
    }

    #[test]
    fn missing_key_names_the_key() {
        let e = parse("A=1").unwrap().get("PG_X_HOST").err().unwrap().to_string();
        assert_eq!(e, "PG_X_HOST is not set in test.env");
    }

    #[test]
    fn missing_file_is_an_error() {
        let e = Secrets::load(Path::new("/nonexistent/secrets.env")).err().unwrap();
        assert!(e.to_string().contains("/nonexistent/secrets.env"));
    }

    #[test]
    fn bool_is_strict() {
        let s = parse("T=true\nF=FALSE\nY=yes\n").unwrap();
        assert!(s.get_bool("T").unwrap());
        assert!(!s.get_bool("F").unwrap());
        assert!(s.get_bool("Y").is_err());
    }

    #[test]
    fn key_upper_cases_every_part() {
        assert_eq!(key(&["PG", "providers", "clickhouse", "USER"]), "PG_PROVIDERS_CLICKHOUSE_USER");
    }
}
