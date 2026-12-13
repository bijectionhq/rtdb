//! Checkpoint interpretation installed by the shard runtime.

use rtdb_fold_persisted::{
    HeadExtension,
    catalog::{AnchorTable, BoundedCatalog, roots::register_placed_schemas},
    history::{AnchorAttempts, DbHead, ShardPlacement},
};
use rtdb_history::{Entry, admission::SchemaInventory};
use rtdb_value::{coord::Version, error::Result, schema::Schema};

pub struct PlacedHead;

impl PlacedHead {
    pub(crate) fn checkpoint_catalog(catalog: &BoundedCatalog, head: &DbHead) -> Result<BoundedCatalog> {
        let extension: &dyn HeadExtension = &Self;
        catalog.with_head_image_with(head, Some((extension, &extension.inventory()?)))
    }
}

impl HeadExtension for PlacedHead {
    fn register_schemas(&self, inventory: &mut SchemaInventory) -> Result<()> {
        register_placed_schemas(inventory)
    }

    fn open(&self, snapshots: &Entry, inventory: &SchemaInventory, frontier: Version) -> Result<DbHead> {
        DbHead::open_checkpoint_with(snapshots, inventory, frontier, ShardPlacement::open_checkpoint)
    }

    fn checkpoint(&self, head: &DbHead, inventory: &SchemaInventory) -> Result<Entry> {
        head.admitted_schemas().require_readable_by(inventory)?;
        let mut sections = head.base_checkpoint_sections()?;
        let floor = head.raised_floor().map_or(0, |raised| raised.position);
        sections.extend(head.shard_placement().checkpoint_sections(floor)?);
        Entry::new(sections)
    }

    fn reads_multiplexed_home(&self, head: &rtdb_fold_persisted::head::HeadState) -> bool {
        !head.catalog().shard_roots().is_empty() || head.meta.shard_placement().own_streams().next().is_some()
    }

    fn carries_reader_lease(&self, head: &DbHead) -> bool {
        head.shard_placement().is_absent()
    }

    fn checkpoint_anchors(&self, head: &DbHead) -> Result<AnchorTable> {
        head.checkpoint_anchors()
    }

    fn open_anchors(&self, head: DbHead, anchors: &AnchorTable) -> Result<DbHead> {
        head.open_checkpoint_anchors(anchors)
    }

    fn birth_families(&self, head: &DbHead) -> &'static [&'static str] {
        if head.shard_placement().unit_scopes().anchors().values()
            .any(|anchor| anchor.erasing.is_some_and(|freeze| freeze.attempt.is_some()))
        {
            &[AnchorAttempts::NAME]
        } else {
            &[]
        }
    }

    fn inherit_birth_anchors(&self, parent: &DbHead, child: DbHead) -> Result<DbHead> {
        child.open_checkpoint_anchors(&parent.checkpoint_anchors()?.for_birth())
    }

    fn prune_below(&self, head: DbHead, floor: Version, history_floor: Version) -> DbHead {
        let placement = head.shard_placement().prune_history(floor, history_floor);
        head.with_shard_placement(placement)
    }

    fn merge_finished(&self, head: &DbHead, place: Version) -> bool {
        head.shard_placement().merge_finished(place.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::{BaseHead, catalog::roots::host_inventory, history::{AnchorAttempt, AnchorChange, DbHead}};
    use rtdb_format::log_record::shard::{FreezeAttempt, ShardId};
    use rtdb_value::unit_digest::UnitAnchorKey;

    #[test]
    fn an_attempt_bearing_birth_root_repeats_its_admission() -> Result<()> {
        let head = DbHead::genesis([1; 16]);
        assert!(head.inherited_birth_admission(&PlacedHead)?.is_none());
        let inventory = host_inventory();
        let admission = head.admitted_schemas().lazy_admissions(&inventory)?.unwrap();
        let attempt = FreezeAttempt { coordinator: ShardId::HOME, epoch: 2, h: 3 };
        let open = head.fold_anchor(&UnitAnchorKey::of(b"birth freeze")?, &AnchorChange::Erasing {
            plan: [7; 32], since_micros: 4, attempt: AnchorAttempt::Known(attempt),
        })?;
        assert!(open.inherited_birth_admission(&BaseHead)?.is_none());
        assert!(open.inherited_birth_admission(&PlacedHead).is_err());
        let admitted = open.admit_schemas(admission, &inventory)?;
        assert_eq!(admitted.inherited_birth_admission(&PlacedHead)?.unwrap().schemas().collect::<Vec<_>>(),
            [(AnchorAttempts::NAME, AnchorAttempts::ID)]);
        Ok(())
    }
}
