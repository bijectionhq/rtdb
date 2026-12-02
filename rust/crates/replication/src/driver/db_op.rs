use std::collections::btree_map::Entry;

use rtdb_format::envelope::chained::ControlOp;

use super::*;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Attachment {
    pub incarnation: [u8; 32],
    pub log: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Slot {
    Active(Attachment),
    Detached([u8; 32]),
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct ControlCatalog {
    slots: BTreeMap<String, Slot>,
    allocated: BTreeMap<[u8; 32], String>,
}

impl ControlCatalog {
    pub(super) fn resolve(&self, name: &str) -> Option<&Attachment> {
        match self.slots.get(name) {
            Some(Slot::Active(binding)) => Some(binding),
            _ => None,
        }
    }

    pub(super) fn terminal(&self, name: &str, incarnation: [u8; 32]) -> bool {
        self.allocated
            .get(&incarnation)
            .is_some_and(|allocated| allocated == name)
            && self
                .resolve(name)
                .is_none_or(|active| active.incarnation != incarnation)
    }

    pub(super) fn apply(&mut self, operation: &ControlOp) -> Result<()> {
        match operation {
            ControlOp::Attach {
                database,
                incarnation,
                log,
            } => {
                let name = committed_name(database.db_name.as_deref())?;
                if self.resolve(name).is_some() {
                    return Err(Anomaly::new(
                        AnomalyCategory::Conflict,
                        "xtdb/db-exists",
                        "Database already exists",
                    )
                    .with_context("db-name", name.into()));
                }
                if log.is_empty() {
                    return Err(invalid("Committed database attachment has no log identity"));
                }
                let Entry::Vacant(allocated) = self.allocated.entry(*incarnation) else {
                    return Err(Anomaly::new(
                        AnomalyCategory::Conflict,
                        "rtdb.replication/database-incarnation-reused",
                        "Database incarnation was already allocated",
                    )
                    .with_context("db-name", name.into()));
                };
                allocated.insert(name.into());
                self.slots.insert(
                    name.into(),
                    Slot::Active(Attachment {
                        incarnation: *incarnation,
                        log: log.clone(),
                    }),
                );
            }
            ControlOp::Detach(database) => {
                let name = committed_name(database.db_name.as_deref())?;
                let binding = self.resolve(name).ok_or_else(|| {
                    Anomaly::new(
                        AnomalyCategory::NotFound,
                        "xtdb/no-such-db",
                        "Database does not exist",
                    )
                    .with_context("db-name", name.into())
                })?;
                self.slots
                    .insert(name.into(), Slot::Detached(binding.incarnation));
            }
        }
        Ok(())
    }
}

fn committed_name(name: Option<&str>) -> Result<&str> {
    name.filter(|name| !name.is_empty())
        .ok_or_else(|| invalid("Committed database control has no name"))
}

#[async_trait]
pub trait DatabaseEffects: Send + Sync {
    fn check_db_op(&self, operation: &DbOp) -> Result<()>;
    async fn apply_db_op(&self, operation: &DbOp) -> Result<()>;
    fn secondary_databases(&self) -> Result<BTreeMap<String, DatabaseConfig>>;
}

pub(super) fn check_db_op(
    effects: &dyn DatabaseEffects,
    resolver: &TxResolver,
    operation: &DbOp,
) -> Result<()> {
    let name = match operation {
        DbOp::AttachDatabase(message) => message.db_name.as_deref(),
        DbOp::DetachDatabase(message) => message.db_name.as_deref(),
    }
    .unwrap_or_default();
    match (operation, resolver.staged_db_op(name)) {
        (DbOp::AttachDatabase(_), Some(DbOp::AttachDatabase(_))) => Err(Anomaly::new(
            AnomalyCategory::Conflict,
            "xtdb/db-exists",
            "Database already exists",
        )
        .with_context("db-name", name.into())),
        (DbOp::AttachDatabase(_), Some(DbOp::DetachDatabase(_))) => Err(Anomaly::new(
            AnomalyCategory::Conflict,
            "xtdb/db-being-detached",
            "Database is still being detached",
        )
        .with_context("db-name", name.into())),
        (DbOp::DetachDatabase(_), Some(DbOp::AttachDatabase(_))) => Ok(()),
        (DbOp::DetachDatabase(_), Some(DbOp::DetachDatabase(_))) => Err(Anomaly::new(
            AnomalyCategory::NotFound,
            "xtdb/no-such-db",
            "Database does not exist",
        )
        .with_context("db-name", name.into())),
        (_, None) => effects.check_db_op(operation),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attach(name: &str, incarnation: [u8; 32]) -> ControlOp {
        ControlOp::Attach {
            database: proto::AttachDatabase {
                db_name: Some(name.into()),
                config: Some(DatabaseConfig::default()),
            },
            incarnation,
            log: format!("replica-log-{incarnation:?}"),
        }
    }

    #[test]
    fn db_op_catalog_refuses_a_competing_incarnation_without_consuming_it() {
        let mut catalog = ControlCatalog::default();
        catalog.apply(&attach("secondary", [1; 32])).unwrap();
        let other = attach("secondary", [2; 32]);
        let error = catalog.apply(&other).unwrap_err();
        assert_eq!(error.code, "xtdb/db-exists");
        assert_eq!(catalog.resolve("secondary").unwrap().incarnation, [1; 32]);

        catalog.apply(&attach("another", [2; 32])).unwrap();
        assert_eq!(catalog.resolve("another").unwrap().incarnation, [2; 32]);
    }

    #[test]
    fn db_op_catalog_keeps_the_detached_incarnation_terminal_after_reattach() {
        let mut catalog = ControlCatalog::default();
        catalog.apply(&attach("secondary", [1; 32])).unwrap();
        catalog
            .apply(&ControlOp::Detach(proto::DetachDatabase {
                db_name: Some("secondary".into()),
            }))
            .unwrap();
        assert!(catalog.resolve("secondary").is_none());
        assert!(catalog.terminal("secondary", [1; 32]));
        assert!(!catalog.terminal("another", [1; 32]));
        let error = catalog.apply(&attach("another", [1; 32])).unwrap_err();
        assert_eq!(error.code, "rtdb.replication/database-incarnation-reused");

        catalog.apply(&attach("secondary", [2; 32])).unwrap();
        assert!(catalog.terminal("secondary", [1; 32]));
        assert!(!catalog.terminal("secondary", [2; 32]));
    }
}
