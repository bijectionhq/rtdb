//! The giver's trim bound (SHARD-v2 R60 §1 F1, review R6): a giver trims the tail it handed over only once the receiver's
//! durable checkpoint covers its `Adopted`.
//!
//! A receiver adopts a `Place` from the giver's tail, then writes `Adopted` in its own log. Until a root of the receiver's own,
//! listed in home's durable root of roots, lies above the `Place`, the receiver's state at the `Place` lives only in its own log:
//! a receiver lost then has its successor adopt again from the giver's retained tail (L8). So no own log is trimmed while some
//! placed receiver of an adopted `Place` has no listed root above it ([`Home::handoff_trim_blocked`]).
//! Coordinators separately judge X9 from durable participant evidence.
//!
//! **Conservative where home cannot tell.** The placement map keeps each receiver's adoptions durably, but not who gave each
//! `Place` once its trail is behind a checkpoint, so the bound holds back every own log's trim, not only the giver's. It lasts
//! one flush of the receiver, which the receiver's adoption and the age-bounded flush (F2) make due.

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::coord::Version;

use super::{Home, HomeState};

impl HomeState {
    /// Whether a placed receiver's durable checkpoint does not yet cover the `Adopted` of a `Place` it received: home's root of
    /// roots lists no root of the receiver above the `Place`. A receiver that owns no range any more gave its places on by a later
    /// `Place`, which its own receivers' checkpoints answer for.
    pub(super) fn handed_uncovered(&self) -> bool {
        let placement = self.meta.shard_placement();
        placement.flushed_places().next().is_some() || placement.shards()
            .filter(|shard| *shard != ShardId::HOME && !placement.ranges_of(*shard).is_empty())
            .any(|receiver| {
                let listed = self.own.listed.get(&receiver).map(|(frontier, _)| *frontier);
                placement.adopted_places(receiver).any(|place| listed.is_none_or(|frontier| frontier.0 <= place))
            })
    }
}

impl Home {
    /// R60 F1 evidence from Home's published root of roots.
    pub fn handoff_trim_blocked(&self) -> bool { self.lock().handed_uncovered() }
}
