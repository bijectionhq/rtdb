//! Count redemption admission, visibility bindings and ordered frame decoding.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Scope<L> { All, Hidden, Labels(L) }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn eligible(count: usize, exact: bool) -> bool { count == 1 && exact }

pub open spec fn admitted(count: usize, exact: bool, found: bool) -> bool {
    !found || eligible(count, exact)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> eligible(count, exact),
))]
pub(super) fn sole_exact(count: usize, exact: bool) -> bool {
    count == 1 && exact
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if admitted(count, exact, request is Some) { Ok(request) } else { Err(()) },
))]
pub(super) fn redemption<T>(count: usize, exact: bool, request: Option<T>) -> Result<Option<T>, ()> {
    if request.is_some() && !sole_exact(count, exact) {
        Err(())
    } else {
        Ok(request)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (place@.len() as usize, place, id, start),
))]
pub(super) fn primary_key<'a>(place: &'a [u8], id: &'a [u8], start: i64) -> (usize, &'a [u8], &'a [u8], i64) {
    (place.len(), place, id, start)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match column { Some(c) => Some((c, labels)), None => None },
))]
pub(super) fn bind_labels<C, L>(column: Option<C>, labels: L) -> Option<(C, L)> {
    match column {
        Some(c) => Some((c, labels)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match scope {
        Scope::All => Ok(None),
        Scope::Hidden => Err(()),
        Scope::Labels(labels) => match column {
            Some(c) => Ok(Some((c, labels))),
            None => Err(()),
        },
    },
))]
pub(super) fn cursor_labels<C, L>(column: Option<C>, scope: Scope<L>) -> Result<Option<(C, L)>, ()> {
    match scope {
        Scope::All => Ok(None),
        Scope::Hidden => Err(()),
        Scope::Labels(labels) => match bind_labels(column, labels) {
            Some(pair) => Ok(Some(pair)),
            None => Err(()),
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == frame@.len(),
))]
pub(super) fn frame_bytes(frame: &[u8]) -> u64 {
    frame.len() as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> row is Some,
        row matches Some(item) ==> final(rows)@ == old(rows)@.push(item),
        row is None ==> final(rows)@ == old(rows)@,
))]
pub(super) fn push_frame<T>(rows: &mut Vec<T>, row: Option<T>) -> bool {
    match row {
        Some(item) => {
            rows.push(item);
            true
        }
        None => false,
    }
}

#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the frame index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|frame: &B| #[trigger] decode.requires((frame,)),
    ensures out matches Some(rows) ==> (
            rows@.len() == frames@.len()
            && forall|j: int| 0 <= j < rows@.len() ==>
                #[trigger] decode.ensures((&frames@[j],), Some(rows@[j]))
        ),
        out is None ==> exists|j: int| 0 <= j < frames@.len()
            && #[trigger] decode.ensures((&frames@[j],), None),
))]
pub(super) fn decode_frames<B, T, D: Fn(&B) -> Option<T>>(frames: &[B], decode: D) -> Option<Vec<T>> {
    let mut rows = Vec::new();
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= frames@.len(), rows@.len() == i,
            forall|frame: &B| #[trigger] decode.requires((frame,)),
            forall|j: int| 0 <= j < i ==>
                #[trigger] decode.ensures((&frames@[j],), Some(rows@[j])),
        decreases frames@.len() - i,
    ))]
    while i < frames.len() {
        let frame = &frames[i];
        let row = decode(frame);
        #[cfg(verus_keep_ghost)]
        proof! { assert(decode.ensures((frame,), row)); }
        if !push_frame(&mut rows, row) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(decode.ensures((&frames@[i as int],), None)); }
            return None;
        }
        i += 1;
    }
    Some(rows)
}

/// A window may stop only after it has seen a contributor beyond the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (committed + staged > limit),
))]
// lean-link: contributor_page = RTDB.Read.Contributors.Cursor.lookahead
pub(super) fn settled_lookahead(committed: usize, staged: usize, limit: usize) -> bool {
    committed > limit || staged > limit - committed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!exhausted || selected > taken),
))]
// lean-link: contributor_page = RTDB.Read.Contributors.Cursor.needsContinuation
pub(super) fn needs_continuation(exhausted: bool, selected: usize, taken: usize) -> bool {
    !exhausted || taken < selected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (place > 0 && id > 0)))]
// lean-link: contributor_page = RTDB.Read.Contributors.Cursor.cursorAddress
pub(super) fn cursor_address(place: usize, id: usize) -> bool {
    place != 0 && id != 0
}

/// A staged edit shadows the entire committed key, including every valid slice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (matches_row && !shadowed && past)))]
// lean-link: contributor_page = RTDB.Read.Contributors.Cursor.selectedCommit
pub(super) fn selected_commit(matches_row: bool, shadowed: bool, past: bool) -> bool {
    matches_row && past && !shadowed
}
