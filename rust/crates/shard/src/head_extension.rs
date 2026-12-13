//! Checkpoint interpretation installed by the shard runtime.

use rtdb_fold_persisted::{
    HeadExtension,
    catalog::{AnchorTable, BoundedCatalog, roots::register_placed_schemas},
    history::{DbHead, ShardPlacement},
};
use rtdb_history::{Entry, admission::SchemaInventory};
use rtdb_value::{coord::Version, error::Result};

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

    fn prune_below(&self, head: DbHead, floor: Version, history_floor: Version) -> DbHead {
        let placement = head.shard_placement().prune_history(floor, history_floor);
        head.with_shard_placement(placement)
    }

    fn merge_finished(&self, head: &DbHead, place: Version) -> bool {
        head.shard_placement().merge_finished(place.0)
    }
}
