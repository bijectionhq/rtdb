//! What the ledger tells the log about records it may destroy: a cut that the root register selects ([`TrimCut`]), a history
//! that the archive accounts for ([`AccountedHistory`]), an ending that disposal recorded ([`HistoryGivenUp`]),
//! a checkpoint prefix whose keys were retired ([`RetiredParkedPrefix`]) and an installation that the keeper
//! journal accepted ([`KeeperJournaled`]).
//!
//! The log takes these values and cannot check them, since it sees neither the register, the archive nor the disposal
//! records. So what makes one is a free function of this crate and never a method of the type. `rtdb-log` re-exports the
//! types alone, so a crate that does not depend on this one can hold a value and cannot name what makes it. Only `rtdb-log`
//! and `rtdb-reclaim-ledger` may depend on it (`EXCLUSIVE` in `tools/crate-graph/ideal.py`).
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod account;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod account_step;
pub mod ending;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod listed_retirement_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod trim_cut;

pub use account::AccountedHistory;
pub use ending::HistoryGivenUp;
pub use trim_cut::TrimCut;

/// The retirement journal accounts for every predecessor through this exact local checkpoint.
/// Only the ledger supplies the premise. Logkeeper checks the public image and both tombstones.
#[derive(Debug)]
pub struct RetiredParkedPrefix(logkeeper_contract::Checkpoint);

pub fn retired_parked_prefix(checkpoint: logkeeper_contract::Checkpoint) -> RetiredParkedPrefix {
    RetiredParkedPrefix(checkpoint)
}

impl RetiredParkedPrefix {
    pub fn checkpoint(&self) -> &logkeeper_contract::Checkpoint { &self.0 }
}

/// The immutable roster accepted by the keeper journal. The log supplies its own
/// `SegmentKeepers` type so that this crate need not depend on the log.
#[derive(Debug)]
pub struct KeeperJournaled<T>(T);

/// Only the ledger calls this, after creating or matching the exact durable row
/// and publishing the work indexes for any remaining debt.
pub fn keeper_journaled<T>(roster: T) -> KeeperJournaled<T> { KeeperJournaled(roster) }

impl<T> KeeperJournaled<T> {
    pub fn roster(&self) -> &T { &self.0 }
}

/// The ledger took over the complete installed inventory of this checked ending.
/// Carry the ending itself so that a sweep cannot substitute another database.
pub struct JournaledEnd<T>(T);

pub fn journaled_end<T>(ended: T) -> JournaledEnd<T> { JournaledEnd(ended) }

impl<T> JournaledEnd<T> {
    pub fn ended(&self) -> &T { &self.0 }
}

/// The ledger registered this exact listed key under the given retirement bounds
/// and journaled its roster if it had one. A key need never have opened a segment.
#[derive(Debug)]
pub struct ListedRetirement {
    log_ref: logkeeper_contract::LogRef,
    segment: logkeeper_contract::SegmentId,
    barrier: logkeeper_contract::Lsn,
    limit: logkeeper_contract::Lsn,
}

fn bounds(
    segment: logkeeper_contract::SegmentId, barrier: logkeeper_contract::Lsn, limit: logkeeper_contract::Lsn,
) -> listed_retirement_step::Bounds {
    listed_retirement_step::Bounds { segment: segment.0, barrier: barrier.0, limit: limit.0 }
}

pub fn listed_retirement(
    log_ref: logkeeper_contract::LogRef, segment: logkeeper_contract::SegmentId,
    barrier: logkeeper_contract::Lsn, limit: logkeeper_contract::Lsn,
) -> ListedRetirement {
    ListedRetirement { log_ref, segment, barrier, limit }
}

impl ListedRetirement {
    pub fn covers(
        &self, log_ref: &logkeeper_contract::LogRef, segment: logkeeper_contract::SegmentId,
        barrier: logkeeper_contract::Lsn, limit: logkeeper_contract::Lsn,
    ) -> bool {
        listed_retirement_step::covers(
            &self.log_ref == log_ref, bounds(self.segment, self.barrier, self.limit), bounds(segment, barrier, limit),
        )
    }
}
