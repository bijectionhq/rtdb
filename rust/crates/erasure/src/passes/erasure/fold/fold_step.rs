//! Which link a reader follows, when a chain is folded, and where a reader of a page has to end.
//!
//! `verification/verus/w17_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which part of a metadata patch a reader takes over the view that it had.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Layer {
    /// Another data object. It has no pages of the one before.
    Data,
    /// Other pages of the same data object.
    Overlay,
    Kept,
}

/// Where a reader of a page has to end after a fold.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PageEnd<T, L> {
    /// Where its links lead, which may be nowhere.
    Held(Option<L>),
    /// At the page that its metadata names.
    Named(T),
    /// At the first leaf.
    First,
    /// The page has a link that the metadata does not know, so only a repair can say which is right.
    Disagrees,
}

#[cfg(verus_keep_ghost)]
verus! {

/// No scope of `scopes` before `end` is `scope`.
pub(crate) open spec fn absent(scopes: Seq<[u8; 16]>, scope: [u8; 16], end: int) -> bool {
    forall|i: int| 0 <= i < end ==> (#[trigger] scopes[i])@ != scope@
}

}

/// Whether two scopes are the same one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> left@ == right@))]
fn same_scope(left: &[u8; 16], right: &[u8; 16]) -> bool {
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= 16,
            forall|i: int| 0 <= i < next ==> #[trigger] left@[i] == right@[i],
        decreases 16 - next,
    ))]
    while next < 16 {
        if left[next] != right[next] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(left@[next as int] != right@[next as int]); }
            return false;
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

/// Where `scope` first occurs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(at) ==> at < scopes@.len() && scopes@[at as int]@ == scope@ && absent(scopes@, *scope, at as int),
        out is None ==> absent(scopes@, *scope, scopes@.len() as int),
))]
pub(super) fn position_of(scopes: &[[u8; 16]], scope: &[u8; 16]) -> Option<usize> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= scopes@.len(),
            absent(scopes@, *scope, at as int),
        decreases scopes@.len() - at,
    ))]
    while at < scopes.len() {
        if same_scope(&scopes[at], scope) { return Some(at); }
        at += 1;
    }
    None
}

/// The nearest scope that a reader follows and that occurs in `scopes`: its rank in `follows`, and where it first occurs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(found) ==> {
            &&& found.0 < follows@.len()
            &&& found.1 < scopes@.len()
            &&& scopes@[found.1 as int]@ == follows@[found.0 as int]@
            &&& forall|r: int| 0 <= r < found.0 ==> absent(scopes@, #[trigger] follows@[r], scopes@.len() as int)
        },
        out is None ==> forall|r: int| 0 <= r < follows@.len() ==> absent(scopes@, #[trigger] follows@[r], scopes@.len() as int),
))]
pub(super) fn nearest_at(follows: &[[u8; 16]], scopes: &[[u8; 16]]) -> Option<(usize, usize)> {
    let mut rank = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            rank <= follows@.len(),
            forall|r: int| 0 <= r < rank ==> absent(scopes@, #[trigger] follows@[r], scopes@.len() as int),
        decreases follows@.len() - rank,
    ))]
    while rank < follows.len() {
        match position_of(scopes, &follows[rank]) {
            Some(at) => return Some((rank, at)),
            None => {}
        }
        rank += 1;
    }
    None
}

/// The first half of a digest, which has the length of a scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == digest@.subrange(0, 16)))]
pub(super) fn first_half(digest: &[u8; 32]) -> [u8; 16] {
    let half = [
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
        digest[8], digest[9], digest[10], digest[11], digest[12], digest[13], digest[14], digest[15],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(half@ =~= digest@.subrange(0, 16)); }
    half
}

/// Whether `count` links reach `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> count < limit))]
pub(super) fn reaches(count: usize, limit: usize) -> bool {
    count >= limit
}

/// The longer of two chains.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= one, out >= other,
        out == one || out == other,
))]
pub(super) fn longer(one: usize, other: usize) -> usize {
    if one < other { other } else { one }
}

/// Whether a fold gives the readers of a scope a link of their own: the erase covers them, and their scope occurs in the links.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (covered && occurs)))]
pub(super) fn installs(covered: bool, occurs: bool) -> bool {
    covered && occurs
}

/// Whether a fold has to keep the end of the readers of a scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !occurs && !member))]
pub(super) fn has_readers(occurs: bool, member: bool) -> bool {
    occurs || member
}

/// What the next patch changes in the view of a reader. A new data object takes the pages of the old one with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Data <==> data,
        out is Overlay <==> overlay && !data,
))]
pub(super) fn layer_of(data: bool, overlay: bool) -> Layer {
    if data {
        Layer::Data
    } else if overlay {
        Layer::Overlay
    } else {
        Layer::Kept
    }
}

/// Whether the pages of a data object are read from the metadata: the erase covers the reader, whose data is still that object.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (covered && !replaced)))]
pub(super) fn believes_metadata(covered: bool, replaced: bool) -> bool {
    covered && !replaced
}

/// Where a reader of a page has to end. `overlaid`: its metadata names the pages that were replaced.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !overlaid ==> out == PageEnd::<T, L>::Held(held),
        overlaid ==> match named {
            Some(target) => out == PageEnd::<T, L>::Named(target),
            None => if held is Some { out is Disagrees } else { out is First },
        },
))]
pub(super) fn page_end<T, L>(overlaid: bool, named: Option<T>, held: Option<L>) -> PageEnd<T, L> {
    if !overlaid { return PageEnd::Held(held); }
    match (named, held) {
        (Some(target), _) => PageEnd::Named(target),
        (None, Some(_)) => PageEnd::Disagrees,
        (None, None) => PageEnd::First,
    }
}

/// An installing reader must see the same data and overlay through the final patch alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!installing || last_agrees != Some(false)),
))]
pub(super) fn consistent_view(installing: bool, last_agrees: Option<bool>) -> bool {
    match last_agrees {
        Some(false) => !installing,
        Some(true) | None => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_installing_reader_cannot_discard_an_earlier_overlay() {
    assert!(!consistent_view(true, Some(false)));
    assert!(consistent_view(false, Some(false)));
    assert!(consistent_view(true, None));
}
