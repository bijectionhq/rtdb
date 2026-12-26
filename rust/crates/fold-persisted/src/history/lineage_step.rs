//! Restore evidence across the feed window, inherited history and filtered forks.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn evidence(compact: usize, recent: usize, spans: usize, inherited: bool) -> bool {
    compact != 0 || recent != 0 || spans != 0 || inherited
}

pub open spec fn overlaps(first: u64, through: u64, cap: u64, marker: u64) -> bool {
    cap < through && first < marker
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (compact > 0 || recent > 0),
))]
pub(crate) fn local_restores(compact: usize, recent: usize) -> bool {
    compact != 0 || recent != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (spans > 0 || inherited),
))]
pub(crate) fn inherited_restores(spans: usize, inherited: bool) -> bool {
    spans != 0 || inherited
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == evidence(compact, recent, spans, inherited),
))]
pub(crate) fn any_restore(compact: usize, recent: usize, spans: usize, inherited: bool) -> bool {
    local_restores(compact, recent) || inherited_restores(spans, inherited)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (through > cap),
))]
pub(crate) fn past_cap(through: u64, cap: u64) -> bool {
    through > cap
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first < marker),
))]
pub(crate) fn before_marker(first: u64, marker: u64) -> bool {
    first < marker
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == overlaps(first, through, cap, marker),
))]
pub(crate) fn intersects(first: u64, through: u64, cap: u64, marker: u64) -> bool {
    past_cap(through, cap) && before_marker(first, marker)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (found || match inherited {
        None => false,
        Some(span) => overlaps(first, through, span.0, span.1),
    }),
))]
pub(crate) fn may_hold(found: bool, first: u64, through: u64, inherited: Option<(u64, u64)>) -> bool {
    found || match inherited {
        Some((cap, marker)) => intersects(first, through, cap, marker),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (depth > 0),
))]
pub(crate) fn keeps_edge(depth: u32) -> bool {
    depth != 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn filtered_forks_keep_evidence_but_neither_endpoint_is_undone() {
    assert!(any_restore(0, 0, 0, true));
    assert!(any_restore(1, 0, 0, false));
    let span = Some((4, 9));
    assert!(!may_hold(false, 1, 4, span));
    assert!(may_hold(false, 5, 8, span));
    assert!(!may_hold(false, 9, 12, span));
    assert!(may_hold(true, 5, 8, None));
}
