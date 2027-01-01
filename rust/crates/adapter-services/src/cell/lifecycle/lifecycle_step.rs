//! What a request for a database names, and which limit a refusal names.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether two ids are the same, byte for byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> left@ == right@))]
pub(super) fn same_id(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= left@.len(),
            left@.len() == right@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] left@[i] == right@[i],
        decreases left@.len() - next,
    ))]
    while next < left.len() {
        if left[next] != right[next] {
            return false;
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

/// Whether a create made the database that was asked for. A request that names none takes any.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    asked is None ==> out,
    asked is Some ==> (out <==> asked->Some_0@ == created@),
))]
pub(super) fn made_as_asked(asked: Option<&[u8]>, created: &[u8]) -> bool {
    match asked { Some(asked) => same_id(asked, created), None => true }
}

/// Whether the number of a kind of limit names one. Zero is the kind that its sender left out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> kind == 0))]
pub(super) fn names_limit(kind: i32) -> bool {
    kind != 0
}


/// Only a reply to this retry can witness acquisition of the standing fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> requested@ == returned@,
    out matches Some(candidate) ==> candidate == receipt,
))]
pub(super) fn freeze_candidate<T>(requested: &[u8], returned: &[u8], receipt: T) -> Option<T> {
    if same_id(requested, returned) { Some(receipt) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> requested == suspended,
))]
pub(super) fn holds_writer(requested: u64, suspended: u64) -> bool {
    suspended == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (!ended && requested > retired_through),
))]
pub(super) fn writer_ended(ended: bool, requested: u64, retired_through: u64) -> bool {
    ended || requested <= retired_through
}

/// The token and fence must both come from the suspension receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (scope is Some && fence is Some),
    out matches Some(pair) ==> scope == Some(pair.0) && fence == Some(pair.1),
))]
pub(super) fn suspension_parts<S, F>(scope: Option<S>, fence: Option<F>) -> Option<(S, F)> {
    match (scope, fence) {
        (Some(reference), Some(cut)) => Some((reference, cut)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum PoolBinding<T> { Role(T), CheckOperator, Denied }

/// A role for another pool must never fall through to operator authorization.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is CheckOperator <==> role is None,
    out is Denied <==> role matches Some((_, false)),
    out matches PoolBinding::Role(r) ==> role == Some((r, true)),
    out is Role <==> role matches Some((_, true)),
))]
pub(super) fn pool_binding<T>(role: Option<(T, bool)>) -> PoolBinding<T> {
    match role {
        Some((grant, true)) => PoolBinding::Role(grant),
        Some((_, false)) => PoolBinding::Denied,
        None => PoolBinding::CheckOperator,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match realm { Ok(value) => out == Some(value), Err(_) => out is None },
))]
pub(super) fn operator_realm<T, E>(realm: Result<T, E>) -> Option<T> {
    match realm { Ok(value) => Some(value), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if acquired { frozen } else { existing },
))]
pub(super) fn freeze_kind<T>(acquired: bool, frozen: T, existing: T) -> T {
    if acquired { frozen } else { existing }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match decoded { Ok(class) => if kind == 0 { None } else { Some(class) }, Err(_) => None },
))]
pub(super) fn limit_class<T, E>(kind: i32, decoded: Result<T, E>) -> Option<T> {
    match decoded { Ok(class) if names_limit(kind) => Some(class), _ => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (undone || retired || basis_retired),
))]
pub(super) fn lost_parent(undone: bool, retired: bool, basis_retired: bool) -> bool {
    undone || retired || basis_retired
}

/// Preserve a specific administrative refusal when the general category has no mapping.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if specific is Some { specific } else { general },
))]
pub(super) fn admin_detail<T>(specific: Option<T>, general: Option<T>) -> Option<T> {
    match specific { Some(detail) => Some(detail), None => general }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_an_absent_role_allows_an_operator_check() {
    assert!(matches!(pool_binding(Some((1, false))), PoolBinding::Denied));
    assert!(matches!(pool_binding(None::<(u8, bool)>), PoolBinding::CheckOperator));
    assert!(matches!(pool_binding(Some((7, true))), PoolBinding::Role(7)));
    assert_eq!(operator_realm::<u8, _>(Err(())), None);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn administrative_replies_keep_specific_evidence() {
    assert_eq!(freeze_kind(true, 1, 2), 1);
    assert_eq!(limit_class::<_, ()>(0, Ok(7)), None);
    assert!(lost_parent(false, false, true));
    assert_eq!(admin_detail(Some(1), Some(2)), Some(1));
}
