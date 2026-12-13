//! Ownership and unit-scope answers from the placement at the deciding head.

use std::collections::BTreeSet;

use rtdb_format::log_record::shard::ShardId;
use rtdb_typed::erase::binding::{BindingPoint, BoundUnit};
use rtdb_value::{cell::Cell, coord::Version, error::Result, id::Place, timestamp::Timestamp, unit_digest::UnitAnchorKey};

use super::{PlaceOwner, UnitAnchor};

/// Placement-dependent decisions at a captured head.
pub trait HeadDecisions: Send + Sync {
    fn owner_shard(&self, _cell: Cell) -> ShardId { ShardId::HOME }
    fn owner_shard_at(&self, cell: Cell, _at: u64) -> Result<ShardId> { Ok(self.owner_shard(cell)) }
    fn unit_anchor_shard_at(&self, unit: UnitAnchorKey, at: u64) -> Result<ShardId> { self.owner_shard_at(unit.cell(), at) }
    fn owner_shards(&self, _place: Place) -> BTreeSet<ShardId> { BTreeSet::from([ShardId::HOME]) }
    fn range_holders(&self) -> BTreeSet<ShardId> { BTreeSet::from([ShardId::HOME]) }

    /// An unbounded read touches every owner. An empty scope needs Home's catalog.
    fn read_shards(&self, places: Option<&BTreeSet<Place>>) -> BTreeSet<ShardId> {
        match places {
            None => self.range_holders(),
            Some(places) if places.is_empty() => BTreeSet::from([ShardId::HOME]),
            Some(places) => places.iter().flat_map(|&place| self.owner_shards(place)).collect(),
        }
    }

    /// The first place's writer coordinates a bounded write. Home coordinates an unbounded write.
    fn anchor_write(&self, places: Option<&BTreeSet<Place>>) -> Option<Place> {
        let place = match places {
            Some(places) => *places.first()?,
            None => Place::Home,
        };
        let shard = self.owner_shard(place.anchor_cell());
        let anchor = if shard == ShardId::HOME { Place::Home } else { place };
        Some(anchor)
    }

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

    fn cell_ranges_at(&self, _at: u64) -> Result<Box<dyn Iterator<Item = (u64, u128, ShardId)> + '_>> {
        Ok(Box::new(std::iter::empty()))
    }
}

impl HeadDecisions for crate::BaseHead {}
