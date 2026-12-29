//! Admission of staged premises and selection of the evidence held for each guard.

use rtdb_submit::submit::DatabaseIncarnation;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{model::AdapterSubmission, transact_step};

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> submission.publication_manifest is Some,
))]
pub(super) fn publishes<Work, Replay, S, A, E, Pred, W, F, T, O>(
    submission: &AdapterSubmission<Work, Replay, S, A, E, Pred, W, F, T, O>,
) -> bool {
    submission.publication_manifest.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (held is None || held == Some(expected)),
    out is Some ==> out == Some(expected),
))]
pub(super) fn agree_incarnation(
    held: Option<DatabaseIncarnation>, expected: DatabaseIncarnation,
) -> Option<DatabaseIncarnation> {
    if let Some(existing) = held {
        if !existing.database.same(expected.database) || existing.marker.0 != expected.marker.0 {
            return None;
        }
    }
    Some(expected)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> since <= through,
    out is Some ==> out == Some((predicate, since)),
))]
pub(super) fn unchanged_key<P>(predicate: P, since: u64, through: u64) -> Option<(P, u64)> {
    if transact_step::proves_since(since, through) { Some((predicate, since)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> !pinned,
    out is Some ==> out == Some(predicate),
))]
pub(super) fn absent_key<P>(predicate: P, pinned: bool) -> Option<P> {
    if pinned { None } else { Some(predicate) }
}

/// Equal coverage keeps the original mask.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    offered.0 > held.0 ==> out == offered,
    offered.0 <= held.0 ==> out == held,
))]
pub(super) fn strongest(held: (u64, [u8; 32]), offered: (u64, [u8; 32])) -> (u64, [u8; 32]) {
    if transact_step::proves_more(offered.0, held.0) { offered } else { held }
}
