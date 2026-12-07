use std::collections::BTreeSet;

use rtdb_source::{PgErrorInput, SourceFault, classify_pg};
use rtdb_source_state::{PgSite, RtdbCheck};
use serde::{Deserialize, Serialize};

/// Secret-free PostgreSQL source settings folded on the binding (`#[serde(deny_unknown_fields)]`).
/// Carries NO `remote` alias and NO operator-chosen `slot_name` (derived from `(database_id, generation)`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgSourceSettings {
    pub publication: String,
    #[serde(default)]
    pub ignore_tables: BTreeSet<String>,
    #[serde(default = "default_snapshot_batch_size")]
    pub snapshot_batch_size: usize,
}

fn default_snapshot_batch_size() -> usize {
    1024
}

impl PgSourceSettings {
    pub fn decode_and_validate(bytes: &[u8]) -> Result<Self, SourceFault> {
        let settings: Self = serde_json::from_slice(bytes).map_err(|_| {
            classify_pg(
                PgSite::Session,
                PgErrorInput::Check(RtdbCheck::InvalidSettings),
                false,
            )
        })?;
        if settings.publication.is_empty() || settings.snapshot_batch_size == 0 {
            return Err(classify_pg(
                PgSite::Session,
                PgErrorInput::Check(RtdbCheck::InvalidSettings),
                false,
            ));
        }
        for ignored in &settings.ignore_tables {
            let mut parts = ignored.split('.');
            if parts.next().unwrap_or("").is_empty()
                || parts.next().unwrap_or("").is_empty()
                || parts.next().is_some()
            {
                return Err(classify_pg(
                    PgSite::Session,
                    PgErrorInput::Check(RtdbCheck::InvalidSettings),
                    false,
                ));
            }
        }
        Ok(settings)
    }

    pub fn is_ignored(&self, schema: &str, table: &str) -> bool {
        self.ignore_tables.contains(&format!("{schema}.{table}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pg_settings_deny_slot_name_and_remote_and_validate_ignore_tables() {
        let legacy = br#"{"publication":"pub1","slot_name":"manual"}"#;
        assert!(matches!(
            PgSourceSettings::decode_and_validate(legacy),
            Err(SourceFault::Misconfigured(_))
        ));
        let ok = br#"{"publication":"pub1","ignore_tables":["public.audit"]}"#;
        let parsed = PgSourceSettings::decode_and_validate(ok).unwrap();
        assert_eq!(parsed.publication, "pub1");
        assert!(parsed.is_ignored("public", "audit"));
    }
}
