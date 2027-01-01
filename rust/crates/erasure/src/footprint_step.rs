//! How far an erase reaches into one object, and which files it passes over.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How much of an object an erase reaches.
#[derive(Clone, Copy)]
pub(super) enum Extent {
    Untouched,
    Pages,
    Whole,
}

/// Which of two reaches into one object is their union.
#[derive(Clone, Copy)]
pub(super) enum Union {
    Left,
    Right,
    /// The pages of both.
    Both,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The union of two extents: the greater of them.
pub(super) open spec fn joined(left: Extent, right: Extent) -> Extent {
    if left is Whole || right is Whole {
        Extent::Whole
    } else if left is Pages || right is Pages {
        Extent::Pages
    } else {
        Extent::Untouched
    }
}
}

/// Which of the two sides holds all that both reach.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Both <==> left is Pages && right is Pages,
        out is Left ==> left == joined(left, right),
        out is Right ==> right == joined(left, right),
))]
pub(super) fn union(left: Extent, right: Extent) -> Union {
    match (left, right) {
        (Extent::Pages, Extent::Pages) => Union::Both,
        (Extent::Untouched, _) | (Extent::Pages, Extent::Whole) => Union::Right,
        (Extent::Whole, _) | (Extent::Pages, Extent::Untouched) => Union::Left,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> extent is Untouched,
))]
pub(super) fn is_touched(extent: Extent) -> bool {
    !matches!(extent, Extent::Untouched)
}

/// How much of an object `pages` of its pages are.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !(out is Whole), out is Untouched <==> pages == 0,
))]
pub(super) fn of_pages(pages: usize) -> Extent {
    if pages == 0 { Extent::Untouched } else { Extent::Pages }
}

/// A table is absent only when neither subject map names it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!whole && !exact),
))]
pub(super) fn names_table(whole: bool, exact: bool) -> bool {
    whole || exact
}

/// Whether a file may hold an erased version, where that is known without its summary. `None` where the summary decides.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !named ==> out == Some(false),
        named && !summarised ==> out == Some(true),
        named && summarised ==> out is None,
))]
pub(super) fn without_summary(named: bool, summarised: bool) -> Option<bool> {
    if !named {
        Some(false)
    } else if !summarised {
        Some(true)
    } else {
        None
    }
}

/// Whether a file may hold a subject. One that does not tell its range may.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> in_range == Some(false),
))]
pub(super) fn may_be_in(in_range: Option<bool>) -> bool {
    match in_range { Some(any) => any, None => true }
}

/// The later of the newest time found so far and one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= time,
        held is Some ==> out >= held->Some_0,
        out == time || held == Some(out),
))]
pub(super) fn newest(held: Option<i64>, time: i64) -> i64 {
    match held {
        Some(held) if held > time => held,
        _ => time,
    }
}

/// Whether an erase names the pages of a data file. Only a sealed file has pages of its own keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sealed && routed),
))]
pub(super) fn names_pages(sealed: bool, routed: bool) -> bool {
    sealed && routed
}

/// Whether the kind that a derived file records is `wanted`, byte for byte.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (kind@ == wanted@),
))]
pub(super) fn same_kind(kind: &[u8], wanted: &[u8]) -> bool {
    if kind.len() != wanted.len() {
        return false;
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= kind@.len(),
            kind@.len() == wanted@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] kind@[i] == wanted@[i],
        decreases kind@.len() - next,
    ))]
    while next < kind.len() {
        if kind[next] != wanted[next] {
            return false;
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(kind@ =~= wanted@); }
    true
}
