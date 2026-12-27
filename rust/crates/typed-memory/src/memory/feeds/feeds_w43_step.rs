//! Decisions accumulated across registrations at a single feed opening.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Conclusion<R, E> {
    Restored(R),
    Ended(E),
    Notice(u64, usize),
    Page,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn earliest(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(if x <= y { x } else { y }),
        (Some(x), None) => Some(x),
        (None, _) => b,
    }
}

pub(super) open spec fn eligible(at: u64, upper: u64, drained: bool) -> bool {
    drained && at <= upper
}

pub(super) open spec fn winner(prior: Option<(u64, usize)>, at: u64, index: usize) -> (u64, usize) {
    match prior {
        Some((v, i)) => if v < at || (v == at && i <= index) { (v, i) } else { (at, index) },
        None => (at, index),
    }
}

pub(super) open spec fn offer(
    prior: Option<(u64, usize)>, at: u64, index: usize, upper: u64, drained: bool,
) -> Option<(u64, usize)> {
    if eligible(at, upper, drained) { Some(winner(prior, at, index)) } else { None }
}

pub(super) open spec fn outcome<R, E>(
    restored: Option<R>, ended: Option<E>, ready: Option<(u64, usize)>,
) -> Conclusion<R, E> {
    match (restored, ended, ready) {
        (Some(r), _, _) => Conclusion::Restored(r),
        (None, Some(e), _) => Conclusion::Ended(e),
        (None, None, Some((at, index))) => Conclusion::Notice(at, index),
        (None, None, None) => Conclusion::Page,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == earliest(prior, offered),
    out.is_none() <==> prior.is_none() && offered.is_none(),
))]
pub(super) fn first_recheck(prior: Option<i64>, offered: Option<i64>) -> Option<i64> {
    match (prior, offered) {
        (Some(x), Some(y)) => if y < x { Some(y) } else { Some(x) },
        (Some(x), None) => Some(x),
        (None, next) => next,
    }
}

/// None means this registration must still contribute coverage. It does not erase a prior notice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == offer(prior, at, index, upper, drained),
))]
pub(super) fn ready_notice(
    prior: Option<(u64, usize)>, at: u64, index: usize, upper: u64, drained: bool,
) -> Option<(u64, usize)> {
    if at > upper || !drained { return None; }
    if let Some((v, i)) = prior {
        if at > v || (at == v && index >= i) { return Some((v, i)); }
    }
    Some((at, index))
}

/// Only a fully scanned opening may resolve provisional evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == outcome(restored, ended, ready),
))]
pub(super) fn conclude<R, E>(
    restored: Option<R>, ended: Option<E>, ready: Option<(u64, usize)>,
) -> Conclusion<R, E> {
    if let Some(marker) = restored { return Conclusion::Restored(marker); }
    if let Some(error) = ended { return Conclusion::Ended(error); }
    match ready {
        Some((at, index)) => Conclusion::Notice(at, index),
        None => Conclusion::Page,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn earlier_evidence_and_terminal_precedence() {
    assert_eq!(first_recheck(None, Some(0)), Some(0));
    assert_eq!(first_recheck(Some(0), Some(-1)), Some(-1));
    assert_eq!(first_recheck(Some(-1), None), Some(-1));
    let prior = Some((7, 1));
    assert_eq!(ready_notice(prior, 6, 3, 5, true), None);
    assert_eq!(ready_notice(prior, 6, 3, 6, false), None);
    assert_eq!(ready_notice(prior, 7, 2, 7, true), prior);
    let next = ready_notice(prior, 6, 3, 6, true);
    assert!(matches!(conclude(Some(4), Some(5), next), Conclusion::Restored(4)));
    assert!(matches!(conclude(None::<u8>, Some(5), next), Conclusion::Ended(5)));
    assert!(matches!(conclude::<(), ()>(None, None, next), Conclusion::Notice(6, 3)));
    assert!(matches!(conclude::<(), ()>(None, None, None), Conclusion::Page));
}
