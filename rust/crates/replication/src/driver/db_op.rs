use std::collections::btree_map::Entry;

use rtdb_types::kernel::{Incarnation, Op};
use serde::{Deserialize, Serialize};

use super::*;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Attachment {
    pub incarnation: Incarnation,
    pub log: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Slot {
    Active(Attachment),
    Detached(Incarnation),
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct ControlCatalog {
    slots: BTreeMap<String, Slot>,
    allocated: BTreeMap<Incarnation, String>,
}

const CONTROL_CHECKPOINT_VERSION: u8 = 1;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlCheckpoint {
    version: u8,
    allocated: Vec<([u8; 32], String)>,
    slots: Vec<ControlSlot>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlSlot {
    name: String,
    incarnation: [u8; 32],
    log: Option<String>,
}

impl ControlCatalog {
    pub(super) fn resolve(&self, name: &str) -> Option<&Attachment> {
        match self.slots.get(name) {
            Some(Slot::Active(binding)) => Some(binding),
            _ => None,
        }
    }

    pub(super) fn terminal(&self, name: &str, incarnation: Incarnation) -> bool {
        self.allocated
            .get(&incarnation)
            .is_some_and(|allocated| allocated == name)
            && self
                .resolve(name)
                .is_none_or(|active| active.incarnation != incarnation)
    }

    pub(super) fn encode_checkpoint(&self) -> Result<Vec<u8>> {
        let allocated = self
            .allocated
            .iter()
            .map(|(incarnation, name)| (incarnation.0, name.clone()))
            .collect();
        let slots = self
            .slots
            .iter()
            .map(|(name, slot)| {
                let (incarnation, log) = match slot {
                    Slot::Active(binding) => (binding.incarnation, Some(binding.log.clone())),
                    Slot::Detached(incarnation) => (*incarnation, None),
                };
                ControlSlot {
                    name: name.clone(),
                    incarnation: incarnation.0,
                    log,
                }
            })
            .collect();
        serde_json::to_vec(&ControlCheckpoint {
            version: CONTROL_CHECKPOINT_VERSION,
            allocated,
            slots,
        })
        .map_err(|_| invalid_checkpoint())
    }

    pub(super) fn decode_checkpoint(bytes: &[u8]) -> Result<Self> {
        let checkpoint: ControlCheckpoint =
            serde_json::from_slice(bytes).map_err(|_| invalid_checkpoint())?;
        if checkpoint.version != CONTROL_CHECKPOINT_VERSION {
            return Err(invalid_checkpoint());
        }
        let mut allocated = BTreeMap::new();
        for (incarnation, name) in checkpoint.allocated {
            if name.is_empty() || allocated.insert(Incarnation(incarnation), name).is_some() {
                return Err(invalid_checkpoint());
            }
        }
        let mut slots = BTreeMap::new();
        for saved in checkpoint.slots {
            let incarnation = Incarnation(saved.incarnation);
            if allocated.get(&incarnation) != Some(&saved.name) {
                return Err(invalid_checkpoint());
            }
            let slot = match saved.log {
                Some(log) if log.is_empty() => return Err(invalid_checkpoint()),
                Some(log) => Slot::Active(Attachment { incarnation, log }),
                None => Slot::Detached(incarnation),
            };
            if slots.insert(saved.name, slot).is_some() {
                return Err(invalid_checkpoint());
            }
        }
        if allocated.values().any(|name| !slots.contains_key(name)) {
            return Err(invalid_checkpoint());
        }
        Ok(Self { slots, allocated })
    }

    pub(super) fn stage_batch<V>(&self, operations: &[Op<V>]) -> Result<Option<Self>> {
        let mut next = None;
        for operation in operations {
            if matches!(operation, Op::Attach { .. } | Op::Detach { .. }) {
                next.get_or_insert_with(|| self.clone()).apply(operation)?;
            }
        }
        Ok(next)
    }

    fn apply<V>(&mut self, operation: &Op<V>) -> Result<()> {
        match operation {
            Op::Attach {
                name,
                incarnation,
                log,
            } => {
                let name = committed_name(name)?;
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
            Op::Detach { name } => {
                let name = committed_name(name)?;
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
            _ => {}
        }
        Ok(())
    }
}

fn invalid_checkpoint() -> Anomaly {
    Anomaly::fault(
        "rtdb.replication/database-control-checkpoint",
        "Database control checkpoint has invalid bindings or allocation history",
    )
}

fn committed_name(name: &str) -> Result<&str> {
    if name.is_empty() {
        return Err(invalid("Committed database control has no name"));
    }
    Ok(name)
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

    fn attach(name: &str, incarnation: [u8; 32]) -> Op<()> {
        Op::Attach {
            name: name.into(),
            incarnation: Incarnation(incarnation),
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
        assert_eq!(
            catalog.resolve("secondary").unwrap().incarnation,
            Incarnation([1; 32])
        );

        catalog.apply(&attach("another", [2; 32])).unwrap();
        assert_eq!(
            catalog.resolve("another").unwrap().incarnation,
            Incarnation([2; 32])
        );
    }

    #[test]
    fn db_op_catalog_keeps_the_detached_incarnation_terminal_after_reattach() {
        let mut catalog = ControlCatalog::default();
        catalog.apply(&attach("secondary", [1; 32])).unwrap();
        catalog
            .apply(&Op::<()>::Detach {
                name: "secondary".into(),
            })
            .unwrap();
        assert!(catalog.resolve("secondary").is_none());
        assert!(catalog.terminal("secondary", Incarnation([1; 32])));
        assert!(!catalog.terminal("another", Incarnation([1; 32])));
        let error = catalog.apply(&attach("another", [1; 32])).unwrap_err();
        assert_eq!(error.code, "rtdb.replication/database-incarnation-reused");

        catalog.apply(&attach("secondary", [2; 32])).unwrap();
        assert!(catalog.terminal("secondary", Incarnation([1; 32])));
        assert!(!catalog.terminal("secondary", Incarnation([2; 32])));
    }

    #[test]
    fn db_op_checkpoint_restores_bindings_and_forbids_reallocating_detached_incarnations() {
        let mut catalog = ControlCatalog::default();
        catalog.apply(&attach("secondary", [1; 32])).unwrap();
        catalog
            .apply(&Op::<()>::Detach {
                name: "secondary".into(),
            })
            .unwrap();
        catalog.apply(&attach("secondary", [2; 32])).unwrap();

        let bytes = catalog.encode_checkpoint().unwrap();
        let mut restored = ControlCatalog::decode_checkpoint(&bytes).unwrap();
        assert_eq!(restored, catalog);
        assert_eq!(restored.encode_checkpoint().unwrap(), bytes);
        assert!(restored.terminal("secondary", Incarnation([1; 32])));
        assert!(!restored.terminal("other", Incarnation([1; 32])));
        assert_eq!(
            restored.apply(&attach("other", [1; 32])).unwrap_err().code,
            "rtdb.replication/database-incarnation-reused",
        );
    }

    #[test]
    fn db_op_checkpoint_refuses_a_slot_without_its_original_allocation() {
        let mut catalog = ControlCatalog::default();
        catalog.apply(&attach("secondary", [1; 32])).unwrap();
        let bytes = catalog.encode_checkpoint().unwrap();
        let mut checkpoint: ControlCheckpoint = serde_json::from_slice(&bytes).unwrap();
        checkpoint.slots[0].name = "other".into();
        let changed = serde_json::to_vec(&checkpoint).unwrap();
        assert!(ControlCatalog::decode_checkpoint(&changed).is_err());

        let mut checkpoint: ControlCheckpoint = serde_json::from_slice(&bytes).unwrap();
        checkpoint.allocated.push(([1; 32], "secondary".into()));
        let changed = serde_json::to_vec(&checkpoint).unwrap();
        assert!(ControlCatalog::decode_checkpoint(&changed).is_err());
    }

    #[test]
    fn db_op_batch_stages_all_bindings_or_leaves_the_previous_catalog() {
        let catalog = ControlCatalog::default();
        let attach = attach("secondary", [1; 32]);
        let detach = Op::Detach {
            name: "secondary".into(),
        };
        assert!(
            catalog
                .stage_batch(&[attach.clone(), attach.clone()])
                .is_err()
        );
        assert!(catalog.resolve("secondary").is_none());

        let staged = catalog.stage_batch(&[attach, detach]).unwrap().unwrap();
        assert!(staged.terminal("secondary", Incarnation([1; 32])));
        assert!(!catalog.terminal("secondary", Incarnation([1; 32])));
        assert!(
            catalog
                .stage_batch(&[Op::<()>::Floor {
                    through: rtdb_types::kernel::Pos(1)
                }])
                .unwrap()
                .is_none()
        );
    }
}
