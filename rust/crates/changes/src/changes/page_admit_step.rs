//! Which groups, continuations and native fragments a change page admits.
//!
//! `verification/verus/w30_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a page takes one more group: its place `index` is below the limit, it is `within` the scan, and it `advances`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> index < limit && within && advances))]
pub(super) fn group_admitted(index: usize, limit: usize, within: bool, advances: bool) -> bool {
    index < limit && within && advances
}

/// Whether the end of a page is one that it may name. A page without a partial end names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (partial ==> stops)))]
pub(super) fn end_admitted(partial: bool, stops: bool) -> bool {
    !partial || stops
}

/// Whether the cut and the cursor of a native answer are of one version of the asked database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> database && version))]
pub(super) fn is_of_cut(database: bool, version: bool) -> bool {
    database && version
}

/// Whether two neighbouring fragments may follow each other. The fragments of one receipt all name one row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (receipt ==> table && place && id)))]
pub(super) fn fragments_agree(receipt: bool, table: bool, place: bool, id: bool) -> bool {
    !receipt || (table && place && id)
}

/// Whether a fragment is admitted: it `follows` the one before it, and its receipt is `placed` at the commit of its group.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> follows && placed))]
pub(super) fn fragment_admitted(follows: bool, placed: bool) -> bool {
    follows && placed
}

/// Whether a range claims just the prefix that the page completes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stated == admitted))]
pub(super) fn range_agrees(stated: u64, admitted: u64) -> bool {
    stated == admitted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (limit is Some) != (entry is Some),
    out == Some(None::<(usize, K)>) <==> limit is None && entry is None,
    (limit, entry) matches (Some(n), Some(key)) ==> out == Some(Some((n, key))),
))]
pub(super) fn positioned_entry<K>(limit: Option<usize>, entry: Option<K>) -> Option<Option<(usize, K)>> {
    match (limit, entry) {
        (None, None) => Some(None),
        (Some(n), Some(key)) => Some(Some((n, key))),
        (None, Some(_)) | (Some(_), None) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (bytes <= hard && fits),
))]
pub(super) fn native_size(bytes: usize, hard: usize, fits: bool) -> bool {
    bytes <= hard && fits
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if partial && !stops { None } else { complete },
))]
pub(super) fn page_end(partial: bool, stops: bool, complete: Option<u64>) -> Option<u64> {
    if end_admitted(partial, stops) { complete } else { None }
}
