//! R94 named globals and their generations over the retained version line.

#[path = "global_generations_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod global_generations_step;
use global_generations_step as step;

use std::collections::BTreeMap;

use prost::Message;
use rtdb_history::admission::{AdmittedSchemas, SchemaInventory};
use rtdb_typed_model::submit::GlobalRef;
use rtdb_storage_encoding::{coord::Version, hash::Digest, schema::{Schema, SchemaId}};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::id::TableRef};

use super::{snapshots::{invalid, malformed}, value_line::{PastCut, ValueLine}};
use crate::{proto, schemas::{GLOBAL_GENERATIONS_ID, GLOBAL_GENERATIONS_NAME, SET_GLOBALS_ID, SET_GLOBALS_NAME}};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SetGlobals(pub BTreeMap<Vec<u8>, Digest>);

impl SetGlobals {
    pub fn admit(&self, admitted: &AdmittedSchemas, inventory: &SchemaInventory) -> Result<AdmittedSchemas> {
        admitted.including([
            (Self::NAME, Self::ID),
            (GlobalGenerations::NAME, GlobalGenerations::ID),
            (crate::sections::TxBatch::NAME, crate::sections::TxBatch::ID),
        ], inventory)
    }
}

impl Schema for SetGlobals {
    const NAME: &'static str = SET_GLOBALS_NAME;
    const ID: SchemaId = SET_GLOBALS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::SetGlobals { changes: self.0.iter().map(|(key, value)| proto::set_globals::Change {
            key: key.clone(), value_digest: value.to_vec(),
        }).collect() }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::SetGlobals::decode(bytes).map_err(malformed)?;
        let mut changes = BTreeMap::new();
        for change in wire.changes {
            let value = change.value_digest.try_into().map_err(|_| invalid("A global value digest must be 32 bytes"))?;
            if !ordered_key(&changes, &change.key) {
                return Err(invalid("Named global edits must name distinct keys in order"));
            }
            changes.insert(change.key, value);
        }
        if !step::has_entries(changes.len()) { return Err(invalid("A named global edit must change at least one key")); }
        Ok(Self(changes))
    }
}

/// The newest generation at a cut is the map's value there.
/// Older versions are retained so an in-place restore can rewind a root that stands above its cap.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GlobalGenerations(BTreeMap<Vec<u8>, ValueLine<()>>);

fn out_of_order(_: PastCut) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_FOLD, "A named global edit lies below a generation that its key already has")
}

fn ordered_key<V>(map: &BTreeMap<Vec<u8>, V>, key: &[u8]) -> bool {
    let previous_less = map.last_key_value().map(|(last, _)| last.as_slice() < key);
    step::ordered_key(key.len(), rtdb_typed_model::model::MAX_KEY_BYTES, previous_less)
}

impl GlobalGenerations {
    pub(super) fn is_empty(&self) -> bool { self.0.is_empty() }

    /// A key that `version` already set stays as it is, and a key set above `version` refuses the record. No admitted head
    /// reaches the refusal: `version` is the cut of the head, a checkpoint is admitted only with every generation at or
    /// below its cut ([`Self::require_through`]), the cut never falls, and a restore or a fork only drops generations.
    pub(super) fn fold(&mut self, record: &SetGlobals, version: Version) -> Result<()> {
        for key in record.0.keys() {
            self.0.entry(key.clone()).or_default().enter_or_keep(version, ()).map_err(out_of_order)?;
        }
        Ok(())
    }

    /// Refuses a checkpoint in which a generation lies above the cut.
    pub(super) fn require_through(&self, cut: Version) -> Result<()> {
        if self.0.values().any(|history| history.ends_by(cut).is_err()) {
            return Err(invalid("A named global generation exceeds its snapshot cut"));
        }
        Ok(())
    }

    pub(super) fn rewind(&mut self, cap: Version) {
        self.0.retain(|_, history| {
            history.rewind(cap);
            step::keep_line(history.entries().len())
        });
    }

    pub(super) fn through(&self, cap: Version) -> Self {
        let mut capped = self.clone();
        capped.rewind(cap);
        capped
    }
}

impl Schema for GlobalGenerations {
    const NAME: &'static str = GLOBAL_GENERATIONS_NAME;
    const ID: SchemaId = GLOBAL_GENERATIONS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::GlobalGenerations { keys: self.0.iter().map(|(key, history)| proto::global_generations::Key {
            key: key.clone(), versions: history.entries().iter().map(|(version, ())| version.0).collect(),
        }).collect() }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::GlobalGenerations::decode(bytes).map_err(malformed)?;
        let mut generations = BTreeMap::new();
        for key in wire.keys {
            let mut history = ValueLine::new();
            if !step::can_start(ordered_key(&generations, &key.key), key.versions.first().copied())
                || !key.versions.into_iter().all(|version| history.enter(Version(version), ()))
            {
                return Err(invalid("Global generations must name distinct ordered keys and increasing versions"));
            }
            generations.insert(key.key, history);
        }
        if !step::has_entries(generations.len()) { return Err(invalid("An empty global generation snapshot must be absent")); }
        Ok(Self(generations))
    }
}

impl super::DbHead {
    pub fn global_generation_at(&self, record: &GlobalRef, through: Version) -> Option<Version> {
        match record {
            GlobalRef::Definition(table) => self.definition_generation(&table.table_ref(), through),
            GlobalRef::Named(key) => self.named_generation(key, through),
        }
    }

    pub fn named_generation(&self, key: &[u8], through: Version) -> Option<Version> {
        self.index.global_generations.0.get(key)?.since(through)
    }

    pub fn definition_generation(&self, table: &TableRef, through: Version) -> Option<Version> {
        self.index.definitions.tables.get(table)?.iter().rev()
            .find(|defined| step::definition_reached(defined.basis.position(), through.0))
            .filter(|defined| step::live_definition(defined.definition.dropped))
            .map(|defined| defined.basis.version())
    }

    pub fn with_set_globals(&self, record: &SetGlobals) -> Result<Self> {
        let mut next = self.clone();
        let version = next.head().basis.version();
        let index = next.index_mut();
        index.admitted = record.admit(&index.admitted, &crate::catalog::roots::base_inventory())?;
        index.global_generations.fold(record, version)?;
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::coord::{Cut, TimedCut};
    use rtdb_value::timestamp::Timestamp;

    use super::*;
    use rtdb_catalog::publish::ForkEdge;
    use crate::{catalog::roots::base_inventory, history::{DbHead, restore::Restore}, meta::HeadLimits};

    #[test]
    fn an_edit_below_a_held_generation_is_refused() {
        let edit = SetGlobals(BTreeMap::from([(b"key".to_vec(), [7; 32])]));
        let mut generations = GlobalGenerations::default();
        generations.fold(&edit, Version(4)).unwrap();
        generations.fold(&edit, Version(4)).unwrap();
        let held = generations.clone();
        assert_eq!(generations.fold(&edit, Version(3)).unwrap_err().code.name, crate::errors::INVALID_FOLD.name);
        assert_eq!(generations, held);
    }

    #[test]
    fn a_checkpoint_with_a_generation_above_its_cut_is_refused() -> Result<()> {
        let at = |version| TimedCut { basis: Cut::new([1; 16], version), system_time: Timestamp(version as i64) };
        let edit = SetGlobals(BTreeMap::from([(b"key".to_vec(), [7; 32])]));
        let first = DbHead::genesis([1; 16]).advance(at(1))?.with_set_globals(&edit)?;
        let later = first.advance(at(2))?.with_set_globals(&edit)?.snapshots()?;
        let mixed = rtdb_history::Entry::new(first.snapshots()?.sections().iter().map(|section| {
            if section.family() == GlobalGenerations::NAME { later.section(GlobalGenerations::NAME).unwrap().clone() }
            else { section.clone() }
        }).collect())?;
        assert!(DbHead::restore(&later, &base_inventory()).is_ok());
        assert_eq!(DbHead::restore(&mixed, &base_inventory()).unwrap_err().code, crate::errors::FOLD_INVALID_SNAPSHOT);
        Ok(())
    }

    #[test]
    fn global_generations_checkpoint_and_restore_at_the_selected_version() {
        let database = [1; 16];
        let at = |version| TimedCut { basis: Cut::new(database, version), system_time: Timestamp(version as i64) };
        let key = b"installed-program";
        let parent = DbHead::genesis(database);
        assert!(parent.snapshots().unwrap().section(GlobalGenerations::NAME).is_none());
        let edit = SetGlobals(BTreeMap::from([(key.to_vec(), [7; 32])]));
        let first = parent.advance(at(1)).unwrap().with_set_globals(&edit).unwrap();
        let second = first.advance(at(2)).unwrap().with_set_globals(&edit).unwrap();
        let checkpoint = second.snapshots().unwrap();
        let loaded = DbHead::restore(&checkpoint, &base_inventory()).unwrap();
        assert_eq!(loaded.named_generation(key, Version(2)), Some(Version(2)));
        let rewind = Restore {
            position: 1, cap: Timestamp(1), marker_commit: Some(Timestamp(1 + 1_000)), at: 3, through: 2, root: [4; 32],
            scope_change: None, previous_marker: None,
        };
        let restored = loaded.restored(rewind).unwrap();
        assert_eq!(restored.named_generation(key, Version(3)), Some(Version(1)));
        let child = DbHead::fork_child(&loaded, database, [2; 16], 2, Some(at(1)), ForkEdge {
            predecessor: rtdb_catalog::page_names::database_id(uuid::Uuid::from_bytes(database)), through: rtdb_storage_encoding::coord::Lsn(2), frontier: Version(2), evidence: [5; 32],
        }, HeadLimits::default());
        let child = child.unwrap();
        assert_eq!(child.named_generation(key, Version(2)), Some(Version(1)));
    }
}
