//! Home's durable record of a receiver's adoption (SHARD-v2 R63).
//!
//! A receiver appends `Adopted` to its own stream, in its own database from stage 2 on, which a reader that holds only
//! home's log and head (a follower, the cell's hot-home replay, a recovered home) never reads. Once a receiver's `Adopted`
//! has landed (stage 1 in [`Home::append_group`], stage 2 in [`Home::landed_own`]) home appends
//! [`ShardRecord::Adoption`], a control record of its own stream that gates no grant, as the `Mark` does. The placement map
//! folds it (`ShardPlacement::adoption`), so `ShardPlacement::custody_at` answers whether the owner of a cell has adopted the
//! `Place` that gave it the cell, from the map alone, and a root checkpoint carries it through a restart.
//!
//! The record is idempotent, keyed by `(shard, place)`: one the map holds already is not written again. A crash between the
//! landing of the `Adopted` and the landing of the record is covered by [`Home::reconcile_adoptions`], which reads the
//! receivers' own streams for the `Place` versions the map holds no adoption of.

use std::sync::Arc;

use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
use rtdb_value::{coord::Version, error::Result};

use crate::CommittedFrame;
use super::{Bound, Home};

impl Home {
    /// Appends the `Adoption` of the `Place` at `place` by `shard`, unless the placement map holds it: answers where it
    /// landed, `None` where there was nothing to write.
    pub async fn record_adoption(self: &Arc<Self>, shard: ShardId, place: Version) -> Result<Option<Bound>> {
        let flushed = self.placement().flushed_places().any(|(held, receiver, _)| held == place && receiver == shard);
        if shard == ShardId::HOME || self.placement().adopted(shard, place.0) {
            return Ok(None);
        }
        let pending = self.begin_global(Record::Shard(ShardRecord::Adoption { place: place.0, shard }))?;
        let bound = pending.commit().await?;
        if flushed {
            self.flush_through(shard, Version(place.0.saturating_add(1)));
        }
        Ok(Some(bound))
    }

    /// Tells home that `records`, landed on `shard`'s stream, hold `Adopted` records: home records each in the background,
    /// after the receiver's record is durable and never before it. A failure leaves the evidence to
    /// [`Self::reconcile_adoptions`]; no caller waits on it.
    pub(super) fn adopted_landed<'a>(self: &Arc<Self>, shard: ShardId, records: impl IntoIterator<Item = &'a Record>) {
        let places: Vec<Version> = records.into_iter().filter_map(|record| match record {
            Record::Shard(ShardRecord::Adopted { place, .. } | ShardRecord::AdoptedRoots { place, .. }) => Some(Version(*place)),
            _ => None,
        }).collect();
        self.adopted_places_landed(shard, places);
    }

    /// [`Self::adopted_landed`] for the `Place` versions a landed batch adopted.
    pub(super) fn adopted_places_landed(self: &Arc<Self>, shard: ShardId, places: Vec<Version>) {
        if shard == ShardId::HOME || places.is_empty() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        let home = Arc::clone(self);
        drop(runtime.spawn(async move {
            for place in places {
                if let Err(error) = home.record_adoption(shard, place).await {
                    tracing::warn!(%error, shard = shard.0, place = place.0, "Home could not record a receiver's adoption yet");
                }
            }
        }));
    }

    /// Records every adoption the receivers' streams hold that the placement map does not: the repair of a home that stopped
    /// between a receiver's `Adopted` and the `Adoption` that records it. For each placed shard with a `Place` the map holds no
    /// adoption of, home reads the shard's stream above the oldest such `Place`, through the read seat it holds of a shard
    /// that writes its own log or in its own log for a shard of stage 1, and records the `Adopted` it finds.
    pub async fn reconcile_adoptions(self: &Arc<Self>) -> Result<usize> {
        let placement = self.placement();
        let mut recorded = 0;
        for shard in placement.shards().filter(|shard| !placement.ranges_of(*shard).is_empty()) {
            let unrecorded: Vec<Version> = placement.changes(0, placement.version()).into_iter()
                .filter(|change| change.to.shard == shard && !placement.adopted(shard, change.version))
                .map(|change| Version(change.version)).collect();
            let Some(first) = unrecorded.first().copied() else { continue };
            // A shard that writes its own log is read through the seat home holds of it, a shard of stage 1 in home's own.
            let reader = self.stream_log(shard);
            let frames: Vec<CommittedFrame> = reader.stream_end(shard, Version(first.0.saturating_sub(1))).await?;
            let adopted: Vec<Version> = frames.iter().filter_map(|frame| match &frame.record {
                Record::Shard(ShardRecord::Adopted { place, .. } | ShardRecord::AdoptedRoots { place, .. }) => Some(Version(*place)),
                _ => None,
            }).filter(|place| unrecorded.contains(place)).collect();
            for place in adopted {
                recorded += usize::from(self.record_adoption(shard, place).await?.is_some());
            }
        }
        Ok(recorded)
    }
}
