//! A retired giver's history for feeds and cursor pins (SHARD-v2 R61, R62, fd-cursor 9de1b204a9).
//!
//! A merge ends the giver's database and disposes of it; a feed or a cursor pin over a window the merge fell in still names the
//! giver, since the cells it owned belonged to it at the events' commits ([`historical_owners`](crate::historical_owners)).
//! No reader of it runs, and none is needed once its history lives in its receivers' own state:
//!
//! - the receiver's `Adopted` folds the giver's tail restricted to the cells it owns, every event's signed address (its original
//!   writer receipt, so its position) kept with its rows ([`rtdb_tx::transact::ResolvedTransact::retaining_places`]), and the root
//!   it names lists the giver's flushed files and address register by reference;
//! - the receiver's adoption is durable in home's log (`Adoption`) before the merge's `Place` is the receiver's, so a reader holds
//!   evidence the copy exists without reading the giver.
//!
//! A giver is **carried** when it owns nothing now, a merge retired its database, and every `Place` that took cells from it
//! reached a receiver that adopted it ([`ShardReads::history_carried`]). Only then is a missing reader of the giver no gap: the
//! feed reads each of its events once at the receiver, at the original position ([`crate::merge`] keeps one copy), and a
//! cursor pin holds the receivers, whose hold clamps their floor on the keepers' fixed deadline ([`crate::multi::reads::cursor_cover`]).
//! A giver that is not carried keeps refusing: its absence is a gap, never silence.

use std::collections::BTreeSet;

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::Result};

use crate::owner::reads::fresh::{ShardReads, not_running};

impl ShardReads {
    /// Whether `giver`'s history is wholly in its receivers' adopted state, so no reader of it is owed (see the module). `false`
    /// for home, for a shard that owns a range, for one no merge retired, and for one a receiver has not adopted from.
    ///
    /// The `Place` trail is the evidence, as for every other lookup of the placement map: a trail trimmed below some `Place` holds
    /// none of it, and a read that old is refused retired by the history floor, never answered from a missing giver.
    pub fn history_carried(&self, giver: ShardId) -> bool {
        giver != ShardId::HOME
            && self.placement.ranges_of(giver).is_empty()
            && self.placement.retired_of(giver).next().is_some()
            && self.placement.changes(0, u64::MAX).into_iter()
                .filter(|change| change.from.contains(&giver))
                .all(|change| change.to.shard == ShardId::HOME || self.placement.adopted(change.to.shard, change.version))
    }

    /// `shards` without the carried givers no reader runs for here: the owners a read or a feed over them asks a head of. A shard
    /// no writer runs for that is not a carried giver stays, and its read is refused Busy as before.
    pub(crate) fn readable(&self, shards: &BTreeSet<ShardId>) -> BTreeSet<ShardId> {
        shards.iter().copied()
            .filter(|shard| self.readers.contains_key(shard) || !self.history_carried(*shard))
            .collect()
    }

    /// Refuses `rtdb.shard/incomplete` (Busy) where a shard that took part in a `Place` after `after` and runs no writer here has
    /// no carried history: a cursor pin at `after` would otherwise hold receivers that never saw those events.
    /// [`Self::require_history_through`] for a named history hold (R76), which takes no reader: every owner that still holds a stream keeps
    /// the hold as its own durable floor, so only a giver of a later `Place` that a merge retired must have its history carried. Refused
    /// `rtdb.shard/incomplete` (Busy) where one has not.
    pub(crate) fn require_retired_history_through(&self, after: Version) -> Result<()> {
        let current: BTreeSet<ShardId> = self.placement.own_streams().map(|(shard, _)| shard).collect();
        for change in self.placement.changes(after.0, u64::MAX) {
            for giver in change.from {
                if giver != ShardId::HOME && !current.contains(&giver) && !self.history_carried(giver) {
                    return Err(not_running(giver));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn require_history_through(&self, after: Version) -> Result<()> {
        for change in self.placement.changes(after.0, u64::MAX) {
            for giver in change.from {
                if giver != ShardId::HOME && !self.readers.contains_key(&giver) && !self.history_carried(giver) {
                    return Err(not_running(giver));
                }
            }
        }
        Ok(())
    }
}
