//! Read-ahead completion, point cache admission and page validation.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn charged(held: usize, added: usize) -> int {
    if held + added > usize::MAX { usize::MAX as int } else { held + added }
}

pub open spec fn fits(total: int, limit: usize) -> bool { total <= limit / 8 }

pub open spec fn on_branch(id: u128, lo: u128, hi: u128) -> bool { lo <= id && id <= hi }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (pending == 0),
))]
pub(crate) fn batch_done(pending: usize) -> bool {
    pending == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (exhausted && pending > 0),
))]
pub(crate) fn drain_reads(exhausted: bool, pending: usize) -> bool {
    exhausted && pending != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charged(held, added),
))]
pub(crate) fn total_bytes(held: usize, added: usize) -> usize {
    if added > usize::MAX - held { usize::MAX } else { held + added }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == limit / 8,
))]
pub(crate) fn cache_limit(limit: usize) -> usize {
    limit / 8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fits(total as int, limit),
))]
pub(crate) fn fits_cache(total: usize, limit: usize) -> bool {
    total <= cache_limit(limit)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (listed == Some(true)),
))]
pub(crate) fn selected(listed: Option<bool>) -> bool {
    match listed { Some(member) => member, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> on_branch(id, lo, hi),
))]
pub(crate) fn on_path(id: u128, lo: u128, hi: u128) -> bool {
    lo <= id && id <= hi
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (precedes_previous != Some(true)),
))]
pub(crate) fn in_order(precedes_previous: Option<bool>) -> bool {
    match precedes_previous { None => true, Some(before) => !before }
}

pub(super) enum VisitResult<E> { Next, Stop, Failed(E) }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Next) <==> result == Ok::<bool, E>(true),
        (out is Stop) <==> result == Ok::<bool, E>(false),
        result matches Err(error) ==> out == VisitResult::<E>::Failed(error),
))]
pub(super) fn visit_result<E>(result: Result<bool, E>) -> VisitResult<E> {
    match result {
        Ok(true) => VisitResult::Next,
        Ok(false) => VisitResult::Stop,
        Err(error) => VisitResult::Failed(error),
    }
}

#[cfg(test)]
#[test]
fn early_stop_is_distinct_from_a_failed_read() {
    assert!(matches!(visit_result(Ok::<_, u8>(false)), VisitResult::Stop));
    assert!(matches!(visit_result(Err(7)), VisitResult::Failed(7)));
}
