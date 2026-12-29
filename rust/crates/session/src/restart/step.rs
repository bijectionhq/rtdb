#![allow(unexpected_cfgs)]
//! What a read does after an attempt lost a file: it restarts, or it fails.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many times one read that finds a file gone restarts before it refuses.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const READ_RESTARTS: u32 = 3;

/// What an attempt failed on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: read_restarts
pub(super) enum Loss {
    /// A file that is gone from under the read.
    Missing,
    /// The rows of the read, or the key of a unit that holds them: an erase that the read misses took them.
    Erased { key_lost: bool },
    /// A unit that is damaged.
    Damaged,
    /// Anything else, which a newer root does not cure.
    Other,
}

/// What another attempt of a read would read from.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: read_restarts
pub enum Snapshot {
    /// The newest root, under masks that it takes anew.
    Renewed,
    /// The snapshot that its open transaction keeps, with the same files and the same masks.
    Kept,
}

/// The restarts of one read so far.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Restarted {
    pub(super) missing: u32,
    pub(super) unreadable: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Restarted {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.missing == 0, !out.unreadable,))]
    fn default() -> Self {
        Self { missing: 0, unreadable: false }
    }
}

/// What follows a failed attempt.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Next {
    /// Another attempt, on the newest root.
    Restart(Restarted),
    /// The read refuses: it lost a file on every root it had.
    Exhausted,
    /// The read refuses: its transaction keeps a snapshot that no attempt can read any more, and only a new one can.
    Superseded,
    /// The read fails with the error of the attempt.
    Fail,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The restarts that `held` counts.
pub(super) open spec fn count(held: Restarted) -> int { held.missing + if held.unreadable { 1int } else { 0int } }

// lean-link: read_restarts = RTDB.Query.ExplicitSession.codedLoss
pub(super) open spec fn coded_loss_spec(erased: bool, collected: bool) -> Loss {
    if erased { Loss::Erased { key_lost: false } }
    else if collected { Loss::Missing }
    else { Loss::Other }
}

// lean-link: read_restarts = RTDB.Query.ExplicitSession.examinesFile
pub(super) open spec fn examines_file_spec(loss: Loss) -> bool {
    loss is Erased || loss is Damaged
}

// lean-link: read_restarts = RTDB.Query.ExplicitSession.readSnapshot
pub(super) open spec fn snapshot_for_spec(held: bool) -> Snapshot {
    if !held { Snapshot::Renewed } else { Snapshot::Kept }
}

// lean-link: read_restarts = RTDB.Query.ExplicitSession.needsTransaction
pub(super) open spec fn needs_transaction_spec(snapshot: Snapshot, stopped: bool, loss: Loss) -> bool {
    snapshot is Kept && (stopped || match loss {
        Loss::Missing | Loss::Erased { key_lost: false } => true,
        _ => false,
    })
}

}

/// When the error kind names no file failure, a stale mask takes precedence over a collected root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == coded_loss_spec(erased, collected),
    out is Missing <==> !erased && collected,
    out is Erased <==> erased,
))]
pub(super) fn coded_loss(erased: bool, collected: bool) -> Loss {
    match (erased, collected) {
        (true, _) => Loss::Erased { key_lost: false },
        (false, true) => Loss::Missing,
        (false, false) => Loss::Other,
    }
}

/// Restarts a read that found a file gone up to [`READ_RESTARTS`] times, and one that found a unit unreadable once. A read
/// of a kept snapshot never restarts, because every attempt meets the same loss.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Next::Restart(after) ==> snapshot is Renewed && !(loss is Other) && count(after) == count(held) + 1
            && (held.missing <= READ_RESTARTS ==> after.missing <= READ_RESTARTS),
        (out is Exhausted) == (snapshot is Renewed && loss is Missing && held.missing >= READ_RESTARTS),
        (out is Restart) == (snapshot is Renewed && (
            (loss is Missing && held.missing < READ_RESTARTS)
            || ((loss is Erased || loss is Damaged) && !held.unreadable))),
        out matches Next::Restart(after) ==> (
            after.missing == held.missing + (if loss is Missing { 1int } else { 0int })
            && after.unreadable == (held.unreadable || loss is Erased || loss is Damaged)),
        (out is Superseded) == (snapshot is Kept && (loss is Missing || loss is Erased)),
        snapshot is Renewed && loss is Missing ==> !(out is Fail),
        snapshot is Renewed && (loss is Erased || loss is Damaged) && !held.unreadable ==> out is Restart,
))]
pub(super) fn next(held: Restarted, loss: Loss, snapshot: Snapshot) -> Next {
    match (snapshot, loss) {
        (Snapshot::Kept, Loss::Missing | Loss::Erased { .. }) => Next::Superseded,
        (Snapshot::Kept, Loss::Damaged | Loss::Other) => Next::Fail,
        (Snapshot::Renewed, Loss::Missing) => {
            if held.missing < READ_RESTARTS {
                Next::Restart(Restarted { missing: held.missing + 1, unreadable: held.unreadable })
            } else {
                Next::Exhausted
            }
        }
        (Snapshot::Renewed, Loss::Erased { .. } | Loss::Damaged) => {
            if held.unreadable { Next::Fail } else { Next::Restart(Restarted { missing: held.missing, unreadable: true }) }
        }
        (Snapshot::Renewed, Loss::Other) => Next::Fail,
    }
}

/// A missing file already calls for another root.
/// Only an unreadable unit can require a question about a specific file.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == examines_file_spec(loss),
    out <==> (loss is Erased || loss is Damaged),
))]
pub(super) fn examines_file(loss: Loss) -> bool {
    matches!(loss, Loss::Erased { .. } | Loss::Damaged)
}

/// A held read can only retry against the very same snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == snapshot_for_spec(held),
    (out is Kept) == held, (out is Renewed) == !held,
))]
pub(crate) fn snapshot_for(held: bool) -> Snapshot {
    if held { Snapshot::Kept } else { Snapshot::Renewed }
}

/// After delivery a key still needed on the newest root is a file failure.
/// A stopped transaction has already lost its read irrespective of the reported error.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == needs_transaction_spec(snapshot, stopped, loss),
    out <==> (snapshot is Kept && (stopped || loss is Missing || loss == (Loss::Erased { key_lost: false }))),
))]
pub(super) fn needs_transaction(snapshot: Snapshot, stopped: bool, loss: Loss) -> bool {
    matches!(snapshot, Snapshot::Kept) && (stopped || match loss {
        Loss::Missing => true,
        Loss::Erased { key_lost } => !key_lost,
        Loss::Damaged | Loss::Other => false,
    })
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_damage_and_erasure_need_a_file_lookup() {
        assert_eq!(coded_loss(true, true), Loss::Erased { key_lost: false });
        assert_eq!(coded_loss(false, true), Loss::Missing);
        assert_eq!(coded_loss(false, false), Loss::Other);
        assert!(examines_file(Loss::Erased { key_lost: true }));
        assert!(examines_file(coded_loss(true, false)));
        assert!(examines_file(Loss::Damaged));
        assert!(!examines_file(Loss::Missing));
        assert!(!examines_file(Loss::Other));
    }

    #[test]
    fn a_missing_file_and_a_damaged_unit_spend_independent_restarts() {
        for (first, second) in [(Loss::Missing, Loss::Damaged), (Loss::Erased { key_lost: true }, Loss::Missing)] {
            let held = Restarted { missing: READ_RESTARTS - 1, unreadable: false };
            let Next::Restart(one) = next(held, first, Snapshot::Renewed) else { panic!() };
            let Next::Restart(both) = next(one, second, Snapshot::Renewed) else { panic!() };
            assert!(matches!(next(both, Loss::Missing, Snapshot::Renewed), Next::Exhausted));
            assert!(matches!(next(both, Loss::Damaged, Snapshot::Renewed), Next::Fail));
        }
    }

    #[test]
    fn stopped_work_and_a_key_still_needed_after_delivery_have_distinct_outcomes() {
        let kept = snapshot_for(true);
        assert!(needs_transaction(kept, false, Loss::Missing));
        assert!(needs_transaction(kept, false, Loss::Erased { key_lost: false }));
        assert!(!needs_transaction(kept, false, Loss::Erased { key_lost: true }));
        assert!(needs_transaction(kept, true, Loss::Erased { key_lost: true }));
        assert!(!needs_transaction(snapshot_for(false), true, Loss::Missing));
    }
}
