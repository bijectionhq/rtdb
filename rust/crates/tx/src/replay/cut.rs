//! Check the physical placement of a cut and decide whether the opened root already supplied it.

#![allow(unexpected_cfgs)]

use rtdb_fold_persisted::sections::FlushCut;
use rtdb_storage_encoding::coord::{Lsn, Version};
use rtdb_storage_encoding::position::TransactionKey;
use super::replay_order;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Misplaced {
    Exhausted,
    NotAdjacent,
}

/// Check the cut against the physical record before interpreting the opened root's logical frontier. Nothing in the log
/// says where a writer took over, so a boundary cut is judged by its adjacency alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match *cut {
        FlushCut::Boundary { end, .. } if end.0 == u64::MAX => Err(Misplaced::Exhausted),
        FlushCut::Boundary { end, .. } if at.0 != end.0 + 1 => Err(Misplaced::NotAdjacent),
        _ => Ok(decision(*cut, position, frontier, opened)),
    },
))]
pub(super) fn replay(
    cut: &FlushCut, at: Lsn, position: Version, frontier: Option<Version>, opened: bool,
) -> Result<CutReplay, Misplaced> {
    if let FlushCut::Boundary { end, .. } = cut {
        let Some(next) = replay_order::following(end.0) else { return Err(Misplaced::Exhausted); };
        if next != at.0 { return Err(Misplaced::NotAdjacent); }
    }
    Ok(classify(cut, position, frontier, opened))
}

/// Transactions and control records use the same inclusive frontier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (frontier matches Some(root) && position.0 <= root.0),
))]
pub(super) fn covered(position: Version, frontier: Option<Version>) -> bool {
    matches!(frontier, Some(root) if position.0 <= root.0)
}

pub(super) enum OwnError {
    WrongHead,
    Pending,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn owned(
        latest: Option<TransactionKey>, through: Version, pending: bool,
    ) -> Result<TransactionKey, OwnError> {
        match latest {
            Some(k) if k.tx_id.0 >= 0 && k.tx_id.0 == through.0 =>
                if pending { Err(OwnError::Pending) } else { Ok(k) },
            _ => Err(OwnError::WrongHead),
        }
    }
}

/// An own cut freezes the exact completed version. Preserve the local time
/// of the matching key, even when other transactions share that time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == owned(latest, through, pending)))]
pub(super) fn own(latest: Option<TransactionKey>, through: Version, pending: bool) -> Result<TransactionKey, OwnError> {
    let Some(key) = latest else { return Err(OwnError::WrongHead); };
    let Some(version) = key.version() else { return Err(OwnError::WrongHead); };
    if version.0 != through.0 { return Err(OwnError::WrongHead); }
    if pending { return Err(OwnError::Pending); }
    Ok(key)
}

pub(super) enum CutReplay {
    Covered,
    Opening,
    Pending,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn decision(cut: FlushCut, position: Version, frontier: Option<Version>, opened: bool) -> CutReplay {
        match frontier {
            None => CutReplay::Pending,
            Some(root) =>
                if position.0 <= root.0 {
                    CutReplay::Covered
                } else if opened && position.0 == root.0 + 1 &&
                        !(cut matches FlushCut::Boundary { through_tx: None, .. }) {
                    CutReplay::Opening
                } else {
                    CutReplay::Pending
                },
        }
    }
}

/// A cut immediately after the opened frontier can be the root's own
/// only when it froze a transaction. An empty boundary still owes a root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == decision(*cut, position, frontier, opened),
))]
pub(super) fn classify(cut: &FlushCut, position: Version, frontier: Option<Version>, opened: bool) -> CutReplay {
    if covered(position, frontier) { return CutReplay::Covered; }
    let Some(root) = frontier else { return CutReplay::Pending };
    if opened && root.0.checked_add(1) == Some(position.0) && cut.through_tx().is_some() {
        return CutReplay::Opening;
    }
    CutReplay::Pending
}
