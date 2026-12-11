//! Home's acceptance of an owner's segment (R79 §3.2, S1, S2, S3).
//!
//! **Order (S2).** Every owner segment roll runs the fence (where it has one), the successor genesis, **the head CAS**,
//! this registration to home, durable, and only then the first append there (CR9). The owner's seat enforces the last two
//! steps (`rtdb_log::seat::Seat::owner`): it sends nothing to a segment home has not registered, and a roll in place
//! registers its fresh segment before the seat appends there. A segment whose CAS lost was never the seat's to register.
//!
//! **Acceptance.** Home appends the `OwnerSegment` only from the shard's current epoch and the seat its `Place` recorded;
//! a stale epoch, a zombie seat, home itself and an unplaced shard are refused [`SEGMENT_REFUSED`]. Within
//! `(shard, epoch)`, an entry at the same or a lower base supersedes every earlier entry at or above it, so a retried roll
//! leaves one segment per log range (`MarkFoldState::register_segment`). The fold applies the same
//! rule at the record's version, so an `OwnerSegment` whose epoch a fence overtook before it landed indexes nothing, and
//! home refuses it then too.
//!
//! **S3.** The registration is a control record of home's own stream: it takes its version as a Mark does
//! ([`Home::begin_record`](super::Home), which no resumed home's V9′ registration wait holds), never through the ordered
//! grant queue that waits for every shard to register. V9′'s zombie argument concerns grants to shards other than home, so
//! a failover successor's `OwnerSegment` is never circular with home's registration wait.

use std::sync::Arc;

use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
use rtdb_history::mark_fold::SegmentEntry;
use rtdb_value::error::{Anomaly, Result};

use crate::port::Bound;
use super::Home;
use crate::errors::SEGMENT_REFUSED;

impl Home {
    /// Registers `entry`, the segment `entry.shard`'s writer at `seat` appends to under `entry.epoch` (R79 §3.2): appends
    /// home's `OwnerSegment` and answers once it is durable and indexed. Answers at once, appending nothing, where the
    /// entry stands already.
    pub async fn register_segment(self: &Arc<Self>, entry: SegmentEntry, seat: Option<&str>) -> Result<Option<Bound>> {
        let shard = ShardId(entry.shard);
        {
            let state = self.lock();
            let placement = state.meta.shard_placement();
            if entry.base_lsn == 0 || !placement.accepts_segment(shard, entry.epoch, seat) {
                return Err(refused(entry, seat));
            }
            if placement.newest_segment(entry.shard, entry.epoch) == Some(&entry) {
                return Ok(None);
            }
        }
        let record = Record::Shard(ShardRecord::OwnerSegment {
            shard, epoch: entry.epoch, segment: entry.segment, genesis_digest: entry.genesis_digest, base_lsn: entry.base_lsn,
        });
        // S3: a control record of home's own stream, which gates no grant and waits on no shard's registration.
        let bound = self.begin_record(record, rtdb_history::Entry::default(), false, false)?.commit().await?;
        // A fence that landed between the check and the record overtook the registration: the fold indexed nothing.
        let indexed = self.lock().meta.shard_placement().segment_holding(entry.shard, entry.epoch, entry.base_lsn)
            .is_some_and(|held| *held == entry);
        if !indexed {
            return Err(refused(entry, seat));
        }
        Ok(Some(bound))
    }
}

fn refused(entry: SegmentEntry, seat: Option<&str>) -> Anomaly {
    Anomaly::from_code(SEGMENT_REFUSED, format!(
        "Home registers no segment of shard {} under epoch {} from seat {:?}: only the shard's current epoch and seat, above log position 0",
        entry.shard, entry.epoch, seat,
    ))
}
