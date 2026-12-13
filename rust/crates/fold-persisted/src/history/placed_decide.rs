//! Ownership and unit-scope answers from the placement at the deciding head.

use std::collections::BTreeSet;

use rtdb_format::log_record::shard::ShardId;
use rtdb_typed::erase::binding::{BindingPoint, BoundUnit};
use rtdb_value::{cell::Cell, coord::Version, error::Result, id::Place, timestamp::Timestamp, unit_digest::UnitAnchorKey};

use super::{DbHead, PlaceOwner, ShardPlacement, UnitAnchor};

/// Placement-dependent decisions at a captured head.
pub trait PlacedDecide: Send + Sync {
    fn owner_shard(&self, _cell: Cell) -> ShardId { ShardId::HOME }
    fn owner_shard_at(&self, cell: Cell, _at: u64) -> Result<ShardId> { Ok(self.owner_shard(cell)) }
    fn unit_anchor_shard_at(&self, unit: UnitAnchorKey, at: u64) -> Result<ShardId> { self.owner_shard_at(unit.cell(), at) }
    fn owner_shards(&self, _place: Place) -> BTreeSet<ShardId> { BTreeSet::from([ShardId::HOME]) }
    fn range_holders(&self) -> BTreeSet<ShardId> { BTreeSet::from([ShardId::HOME]) }
    fn has_placed_owners(&self) -> bool { false }
    fn uses_aligned_effects(&self) -> bool { true }
    fn is_split(&self, _place: Place) -> bool { false }
    fn scopes_erasure(&self) -> bool { false }
    fn registers_units(&self) -> bool { false }
    fn is_unit_erased(&self, _digest: &[u8; 32]) -> bool { false }
    fn binding_at(&self, _point: &BindingPoint, _carrier: Place) -> Option<BoundUnit> { None }
    fn block_holder(&self, _owner: ShardId) -> ShardId { ShardId::HOME }
    fn folding_owner(&self, _owner: ShardId) -> bool { false }
    fn first_place(&self) -> Option<Version> { None }
    fn held_by_home(&self) -> bool { true }
    fn prepared_width(&self) -> Option<std::num::NonZeroU32> { None }
    fn mark_time_floor(&self) -> Option<Timestamp> { None }
    fn xact_cutover(&self) -> Option<(Version, Timestamp)> { None }
    fn anchor(&self, _unit: &UnitAnchorKey) -> Option<&UnitAnchor> { None }
    fn unit_marked(&self, _unit: &[u8; 32], _place: Place) -> bool { false }
    fn sole_owner_at(&self, place: Place, at: u64) -> Result<ShardId> { self.owner_shard_at(place.anchor_cell(), at) }
    fn anchor_owner_at(&self, anchor: UnitAnchorKey, at: u64) -> Result<PlaceOwner> {
        Ok(PlaceOwner { shard: self.unit_anchor_shard_at(anchor, at)?, epoch: None })
    }
    fn stream_database(&self, _shard: ShardId) -> Option<uuid::Uuid> { None }

    fn close_units(&self, head: DbHead, _digests: &[[u8; 32]], _at: Version) -> DbHead { head }
}

impl PlacedDecide for crate::BaseHead {}

impl PlacedDecide for ShardPlacement {
    fn owner_shard(&self, cell: Cell) -> ShardId { self.owner(cell).shard }

    fn owner_shard_at(&self, cell: Cell, at: u64) -> Result<ShardId> {
        self.owner_at(cell, at).map(|owner| owner.shard)
    }

    fn unit_anchor_shard_at(&self, unit: UnitAnchorKey, at: u64) -> Result<ShardId> {
        self.unit_anchor_owner_at(unit, at).map(|owner| owner.shard)
    }

    fn owner_shards(&self, place: Place) -> BTreeSet<ShardId> { self.owner_shards(place) }

    fn range_holders(&self) -> BTreeSet<ShardId> {
        self.shards().filter(|shard| !self.ranges_of(*shard).is_empty()).chain([ShardId::HOME]).collect()
    }

    fn has_placed_owners(&self) -> bool { self.has_placed_owners() }

    fn uses_aligned_effects(&self) -> bool { self.is_absent() }

    fn is_split(&self, place: Place) -> bool { self.is_split(place) }

    fn scopes_erasure(&self) -> bool { self.scopes_erasure() }

    fn registers_units(&self) -> bool { self.registers_units() }

    fn is_unit_erased(&self, digest: &[u8; 32]) -> bool { self.is_unit_erased(digest) }

    fn binding_at(&self, point: &BindingPoint, carrier: Place) -> Option<BoundUnit> {
        self.unit_scopes().binding_at(point, carrier)
    }

    fn block_holder(&self, owner: ShardId) -> ShardId {
        if self.epoch(owner).is_some() && !merging_giver(self, owner) { owner } else { ShardId::HOME }
    }

    fn folding_owner(&self, owner: ShardId) -> bool {
        merging_giver(self, owner) || (self.epoch(owner).is_none()
            && self.merged_streams().any(|(_, merge)| merge.shard() == owner && merge.ended().is_some()))
    }

    fn first_place(&self) -> Option<Version> {
        let version = self.mark_fold_state().placed_from();
        (version != 0).then_some(Version(version))
    }

    fn held_by_home(&self) -> bool { self.held_by_home() }

    fn prepared_width(&self) -> Option<std::num::NonZeroU32> { self.capacity() }

    fn mark_time_floor(&self) -> Option<Timestamp> { self.mark_time_floor().map(Timestamp) }

    fn xact_cutover(&self) -> Option<(Version, Timestamp)> { self.xact_cutover() }

    fn anchor(&self, unit: &UnitAnchorKey) -> Option<&UnitAnchor> { self.unit_scopes().anchor(unit) }

    fn unit_marked(&self, unit: &[u8; 32], place: Place) -> bool { self.unit_scopes().is_marked(unit, place) }

    fn sole_owner_at(&self, place: Place, at: u64) -> Result<ShardId> {
        self.require_sole_owner_at(place, at).map(|owner| owner.shard)
    }

    fn anchor_owner_at(&self, anchor: UnitAnchorKey, at: u64) -> Result<PlaceOwner> {
        self.unit_anchor_owner_at(anchor, at)
    }

    fn stream_database(&self, shard: ShardId) -> Option<uuid::Uuid> {
        self.stream_of(shard).map(|stream| stream.database())
    }

    fn close_units(&self, head: DbHead, digests: &[[u8; 32]], at: Version) -> DbHead {
        head.with_shard_placement(self.close_units(digests, at.0))
    }
}

/// A pending merge of an owner that gave every range to Home (R87 §2.7.3).
fn merging_giver(placement: &ShardPlacement, owner: ShardId) -> bool {
    placement.stream_of(owner).and_then(|stream| placement.merged_stream(stream.database()))
        .is_some_and(|merge| merge.ended().is_none())
}
