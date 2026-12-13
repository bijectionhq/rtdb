//! Apply authenticated shard operations to the checkpoint registers.

use crate::HeadPlacement as _;
use crate::shard_placement::{GrantBound, GrantBounds, ShardPlacement, VersionLease};
use rtdb_fold_persisted::{
    errors::{FOLD_MISMATCH, PLACEMENT_INVALID},
    history::{DbHead, ScopedGrantEntry},
};
use rtdb_shard_proof::record::{LastGrant, MarkIssued, ShardRecord};
use rtdb_shard_proof::SegmentEntry;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

pub(crate) trait PlacementFold: Sized {
    fn fold_record(&self, record: &ShardRecord, at: u64) -> Result<Self>;
}

impl PlacementFold for ShardPlacement {
    fn fold_record(&self, record: &ShardRecord, at: u64) -> Result<Self> {
        fold_operation(self, record, at, false)
    }
}

pub trait HeadFold: Sized {
    fn fold_shard_record(&self, record: &ShardRecord, version: u64) -> Result<Self>;
    fn fold_shard_control(&self, record: &ShardRecord, version: u64) -> Result<Self>;
}

impl HeadFold for DbHead {
    fn fold_shard_record(&self, record: &ShardRecord, version: u64) -> Result<Self> {
        if let ShardRecord::Place { places, shard, epoch, seat } = record {
            return self.with_placement_transfer(places, *shard, *epoch, seat.as_deref(), version);
        }
        Ok(self.with_shard_placement(self.shard_placement().fold_record(record, version)?))
    }

    fn fold_shard_control(&self, record: &ShardRecord, version: u64) -> Result<Self> {
        let placement = self.shard_placement();
        if placement.is_absent() || !record.is_control_entry() {
            return Err(Anomaly::from_code(FOLD_MISMATCH, "A Control frame requires a prepared home and a placement-control record"));
        }
        Ok(self.with_shard_placement(fold_operation(placement, record, version, true)?))
    }
}

fn fold_operation(placement: &ShardPlacement, record: &ShardRecord, at: u64, control: bool) -> Result<ShardPlacement> {
    match record {
        ShardRecord::CutoverChecked { time } => placement.with_cutover(Version(at), *time),
        ShardRecord::Place { places, shard, epoch, seat } => placement.with_transfer(places, *shard, *epoch, seat.as_deref(), at),
        ShardRecord::Prepare { shard, database, capacity } => placement.with_prepared_stream(*shard, *database, *capacity, at),
        ShardRecord::ScanCovered { places } => placement.with_scan_coverage(places),
        ShardRecord::Stream { shard, database } => placement.with_stream(*shard, *database, at),
        ShardRecord::Mark { w, lease_v, lease_t, lease_r, last_grant, issued, home_epoch, fold, time_floor, tenure_from } => {
            let lease = VersionLease { through_version: *lease_v, through_micros: *lease_t, through_reservation: *lease_r };
            let bounds = grant_bounds(last_grant);
            placement.with_mark(*w, lease, grant_listing(last_grant, &bounds), &issued_bounds(issued),
                *home_epoch, *fold, *time_floor, *tenure_from, at, control)
        }
        ShardRecord::Lease { lease_v, lease_t, lease_r, issued, home_epoch, tenure_from } => {
            if !control {
                return Err(Anomaly::from_code(PLACEMENT_INVALID, "A Lease must be on Control"));
            }
            let lease = VersionLease { through_version: *lease_v, through_micros: *lease_t, through_reservation: *lease_r };
            placement.with_lease(lease, &issued_bounds(issued), *home_epoch, *tenure_from)
        }
        ShardRecord::FenceIntent { shard, epoch, .. } => {
            if !control {
                return Err(Anomaly::from_code(PLACEMENT_INVALID, "A FenceIntent belongs to the current epoch of a placed owner on Home Control"));
            }
            placement.with_fence_intent(*shard, *epoch)
        }
        ShardRecord::LossBatch { .. } | ShardRecord::LossOwnerDecided { .. } => {
            if !control || !placement.scopes_erasure() {
                return Err(Anomaly::from_code(PLACEMENT_INVALID, "Owner loss batches and decisions require placed Home Control"));
            }
            Ok(placement.clone())
        }
        ShardRecord::Adoption { place, shard } => placement.with_adoption(*shard, *place, at),
        ShardRecord::Xact { .. } | ShardRecord::Held { .. } | ShardRecord::Copy { .. } | ShardRecord::Adopted { .. } => Ok(placement.clone()),
        ShardRecord::ShardLossDeclared { c0, .. } => placement.with_declared_loss(*c0, at),
        ShardRecord::ShardSuccession { shard, database, epoch, .. } => placement.with_succession(*shard, *database, *epoch, at),
        ShardRecord::OwnerSegment { shard, epoch, segment, genesis_digest, base_lsn } => placement.with_owner_segment(SegmentEntry {
            shard: shard.0, epoch: *epoch, segment: *segment, genesis_digest: *genesis_digest, base_lsn: *base_lsn,
        }),
        ShardRecord::ScopedGrant { v, coordinator, participants, scope, marked } => placement.with_scoped_grant(*v, ScopedGrantEntry {
            coordinator: coordinator.0,
            participants: participants.iter().map(|shard| shard.0).collect(),
            units: scope.units.clone(),
            plan: scope.plan,
            resolves: scope.resolves,
        }, *marked),
    }
}

pub(crate) fn grant_bounds(listing: &LastGrant) -> Vec<GrantBound> {
    listing.grants().iter().map(|grant| GrantBound {
        shard: grant.shard, version: grant.version, owed: grant.owed.is_some(),
    }).collect()
}

pub(crate) fn grant_listing<'a>(listing: &LastGrant, bounds: &'a [GrantBound]) -> GrantBounds<'a> {
    match listing {
        LastGrant::Full(_) => GrantBounds::Full(bounds),
        LastGrant::Delta(_) => GrantBounds::Delta(bounds),
    }
}

pub(crate) fn issued_bounds(issued: &[MarkIssued]) -> Vec<(rtdb_format::log_record::shard::ShardId, u64)> {
    issued.iter().map(|bound| (bound.shard, bound.version)).collect()
}

#[cfg(test)]
mod tests;
