//! The secondary databases attached to a database, by name, restored with the root that records them.

use rtdb_types::{Anomaly, AnomalyCategory, Result};

use rtdb_format::database::proto::DatabaseConfig;

use super::{AttachedConfig, Map};

#[derive(Clone, Debug, Default)]
pub struct Attachments {
    pub(super) databases: Map<String, AttachedConfig>,
}

impl Attachments {
    /// The secondary databases attached to this one, by name.
    pub fn attached_databases(&self) -> impl Iterator<Item = (&str, &DatabaseConfig)> {
        self.databases.iter().map(|(name, config)| (name.as_str(), &config.0))
    }

    pub(super) fn attach(&mut self, name: String, config: AttachedConfig) -> Result<()> {
        if self.databases.contains_key(&name) {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "xtdb/db-exists", "Database already exists")
                .with_context("db-name", name.into()));
        }
        self.databases.insert(name, config);
        Ok(())
    }

    pub(super) fn detach(&mut self, name: String) -> Result<()> {
        if self.databases.remove(&name).is_none() {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "xtdb/no-such-db", "Database does not exist")
                .with_context("db-name", name.into()));
        }
        Ok(())
    }
}
