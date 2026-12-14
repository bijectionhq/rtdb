//! Server version strings for clients that rely on the PostgreSQL and XTDB compatibility identity.

use std::sync::OnceLock;

use super::ServerIdentity;

pub(crate) const XTDB_VERSION_SETTING: &str = "xtdb.version";

/// The reference version this engine is compatible with.
pub const XTDB_COMPATIBLE_VERSION: &str = "2.x-SNAPSHOT";

pub fn runtime_version() -> &'static str { XTDB_COMPATIBLE_VERSION }

/// Returns up to seven characters of the build revision, when it identifies a revision.
pub fn runtime_revision() -> Option<&'static str> {
    static REVISION: OnceLock<Option<String>> = OnceLock::new();
    REVISION.get_or_init(|| {
        option_env!("RTDB_REVISION")
            .map(str::trim)
            .filter(|revision| !revision.is_empty() && *revision != "unknown")
            .map(|revision| revision.chars().take(7).collect())
    }).as_deref()
}

impl ServerIdentity {
    pub fn current() -> Self {
        let raw = runtime_version();
        let engine_version = match runtime_revision() {
            Some(revision) => format!("XTDB @ {raw} [{revision}]"),
            None => format!("XTDB @ {raw}"),
        };
        Self {
            version: format!("PostgreSQL 16 (XTDB {raw})"),
            version_num: "160000".into(),
            engine_version,
            raw_version: raw.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_identity_matches_runtime_version() {
        let identity = ServerIdentity::current();
        assert_eq!(identity.raw_version, "2.x-SNAPSHOT");
        assert_eq!(identity.version, "PostgreSQL 16 (XTDB 2.x-SNAPSHOT)");
        assert_eq!(identity.version_num, "160000");
        let engine_version = match runtime_revision() {
            Some(revision) => format!("XTDB @ 2.x-SNAPSHOT [{revision}]"),
            None => "XTDB @ 2.x-SNAPSHOT".to_owned(),
        };
        assert_eq!(identity.engine_version, engine_version);
    }
}
