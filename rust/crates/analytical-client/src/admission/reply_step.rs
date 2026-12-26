//! Admission after the descriptor walk, before allocating a reply or yielding a page.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::lex;
use std::cmp::Ordering;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !too_many && frame <= 67108864 && memory <= 134217728,
))]
pub(super) fn within_budget(too_many: bool, frame: usize, memory: usize) -> bool {
    !too_many && frame <= 64 * 1024 * 1024 && memory <= 128 * 1024 * 1024
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> answers == 1 && complete && !(speculative || audit),
))]
pub(super) fn one_page(complete: bool, speculative: bool, audit: bool, answers: usize) -> bool {
    complete && !speculative && !audit && answers == 1
}

#[derive(Clone, Copy)]
pub(super) enum Selection {
    Unavailable,
    TimedGenesis,
    Exact,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unavailable <==> !database_matches || position != requested,
        out is TimedGenesis <==> database_matches && position == requested && position == 0 && timed,
        out is Exact <==> database_matches && position == requested && (position > 0 || !timed),
))]
pub(super) fn select_cut(database_matches: bool, position: u64, requested: u64, timed: bool) -> Selection {
    if !database_matches || position != requested {
        Selection::Unavailable
    } else if position == 0 && timed {
        Selection::TimedGenesis
    } else {
        Selection::Exact
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes > 0 && !(ranked_resume || ranked_meta),
))]
pub(super) fn primary_rows(bytes: usize, ranked_resume: bool, ranked_meta: bool) -> bool {
    bytes != 0 && !ranked_resume && !ranked_meta
}

/// The byte order comes from the storage keys. Only equal keys compare their valid times.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match (previous, next) {
        (None, None) => lex::before(old_key@, new_key@),
        (Some(a), Some(b)) => lex::before(old_key@, new_key@) || (old_key@ == new_key@ && b > a),
        _ => false,
    },
))]
pub(super) fn advances(old_key: &[u8], new_key: &[u8], previous: Option<i64>, next: Option<i64>) -> bool {
    let order = lex::compare(old_key, new_key);
    let greater = matches!(order, Ordering::Less);
    let equal = matches!(order, Ordering::Equal);
    match (previous, next) {
        (None, None) => greater,
        (Some(a), Some(b)) => greater || (equal && a < b),
        (Some(_), None) | (None, Some(_)) => false,
    }
}
