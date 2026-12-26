//! Server version strings for clients that rely on the PostgreSQL and XTDB compatibility identity.

use std::sync::OnceLock;

use super::{ServerIdentity, env_step};

pub(crate) const XTDB_VERSION_SETTING: &str = "xtdb.version";

/// The reference version this engine is compatible with.
pub const XTDB_COMPATIBLE_VERSION: &str = "2.x-SNAPSHOT";

pub fn runtime_version() -> &'static str { XTDB_COMPATIBLE_VERSION }

/// Returns up to seven characters of the build revision, when it identifies a revision.
pub fn runtime_revision() -> Option<&'static str> {
    static REVISION: OnceLock<Option<String>> = OnceLock::new();
    REVISION.get_or_init(|| option_env!("RTDB_REVISION").and_then(revision_text)).as_deref()
}

fn revision_text(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let limit = env_step::revision_limit(trimmed)?;
    Some(trimmed.chars().take(limit).collect())
}

impl ServerIdentity {
    pub fn current() -> Self {
        let raw = runtime_version();
        let (heading, number) = env_step::postgres_version();
        let engine_version = match runtime_revision() {
            Some(revision) => format!("XTDB @ {raw} [{revision}]"),
            None => format!("XTDB @ {raw}"),
        };
        Self {
            version: format!("{heading} (XTDB {raw})"),
            version_num: number.into(),
            engine_version,
            raw_version: raw.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn revision_trims_before_admission_and_truncates_on_a_character_boundary() {
        assert_eq!(revision_text("  "), None);
        assert_eq!(revision_text(" unknown "), None);
        assert_eq!(revision_text("unknown!").as_deref(), Some("unknown"));
        assert_eq!(revision_text(" a🦀bcdéfg ").as_deref(), Some("a🦀bcdéf"));
        assert_eq!(revision_text("abc").as_deref(), Some("abc"));
    }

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
