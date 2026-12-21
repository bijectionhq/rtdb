//! Decide which cut the opened root already supplied.

#![allow(unexpected_cfgs)]

use rtdb_fold_persisted::sections::FlushCut;
use rtdb_value::coord::Version;
use rtdb_value::position::TransactionKey;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Transactions and control records use the same inclusive frontier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (frontier matches Some(root) && position.0 <= root.0),
))]
pub(super) fn covered(position: Version, frontier: Option<Version>) -> bool {
    matches!(frontier, Some(root) if position.0 <= root.0)
}

/// An own cut freezes the exact completed version. Preserve the local time
/// of the matching key, even when other transactions share that time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match latest {
        Some(k) if k.tx_id.0 >= 0 && k.tx_id.0 == through.0 => Some(k),
        _ => None,
    },
))]
pub(super) fn own(latest: Option<TransactionKey>, through: Version) -> Option<TransactionKey> {
    let key = latest?;
    let version = key.version()?;
    if version.0 == through.0 { Some(key) } else { None }
}

pub(super) enum CutReplay {
    Covered,
    Opening,
    Pending,
}

/// A cut immediately after the opened frontier can be the root's own
/// only when it froze a transaction. An empty boundary still owes a root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match frontier {
        None => CutReplay::Pending,
        Some(root) =>
            if position.0 <= root.0 {
                CutReplay::Covered
            } else if opened && position.0 == root.0 + 1 &&
                    !(*cut matches FlushCut::Boundary { through_tx: None, .. }) {
                CutReplay::Opening
            } else {
                CutReplay::Pending
            },
    },
))]
pub(super) fn classify(cut: &FlushCut, position: Version, frontier: Option<Version>, opened: bool) -> CutReplay {
    if covered(position, frontier) { return CutReplay::Covered; }
    let Some(root) = frontier else { return CutReplay::Pending };
    if opened && root.0.checked_add(1) == Some(position.0) && cut.through_tx().is_some() {
        return CutReplay::Opening;
    }
    CutReplay::Pending
}
