//! Ownership and unit-scope answers from the placement at the deciding head.

use std::collections::BTreeSet;

use rtdb_format::log_record::shard::ShardId;
use rtdb_typed::erase::binding::{BindingPoint, BoundUnit};
use rtdb_value::{cell::Cell, coord::Version, error::Result, id::Place, unit_digest::UnitAnchorKey};

use super::{DbHead, ShardPlacement};

pub trait PlacedDecide: Send + Sync {
    fn owner_shard(&self, cell: Cell) -> ShardId;
    fn owner_shard_at(&self, cell: Cell, at: u64) -> Result<ShardId>;
    fn unit_anchor_shard_at(&self, unit: UnitAnchorKey, at: u64) -> Result<ShardId>;
    fn owner_shards(&self, place: Place) -> BTreeSet<ShardId>;
    fn range_holders(&self) -> BTreeSet<ShardId>;
    fn has_placed_owners(&self) -> bool;
    fn uses_aligned_effects(&self) -> bool;
    fn is_split(&self, place: Place) -> bool;
    fn scopes_erasure(&self) -> bool;
    fn registers_units(&self) -> bool;
    fn is_unit_erased(&self, digest: &[u8; 32]) -> bool;
    fn binding_at(&self, point: &BindingPoint, carrier: Place) -> Option<BoundUnit>;
    fn block_holder(&self, owner: ShardId) -> ShardId;
    fn folding_owner(&self, owner: ShardId) -> bool;

    fn close_units(&self, head: DbHead, digests: &[[u8; 32]], at: Version) -> DbHead;
}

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

    fn close_units(&self, head: DbHead, digests: &[[u8; 32]], at: Version) -> DbHead {
        head.with_shard_placement(self.close_units(digests, at.0))
    }
}

/// A pending merge of an owner that gave every range to Home (R87 §2.7.3).
fn merging_giver(placement: &ShardPlacement, owner: ShardId) -> bool {
    placement.stream_of(owner).and_then(|stream| placement.merged_stream(stream.database()))
        .is_some_and(|merge| merge.ended().is_none())
}
