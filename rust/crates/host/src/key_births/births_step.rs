//! When a binding of a key names the birth, the scope and the anchor that a request asks for.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Whether something is there and is the same.
pub(super) open spec fn confirmed(same: Option<bool>) -> bool {
    same == Some(true)
}

/// Whether something is there and is another.
pub(super) open spec fn disputed(same: Option<bool>) -> bool {
    same == Some(false)
}
}

/// Whether two texts of bytes are one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> one@ =~= other@,
))]
pub(super) fn same_bytes(one: &[u8], other: &[u8]) -> bool {
    if one.len() != other.len() { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= one@.len(), one@.len() == other@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] one@[i] == other@[i],
        decreases one@.len() - at,
    ))]
    while at < one.len() {
        if one[at] != other[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(one@[at as int] != other@[at as int]); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether a second read found what the first one did. A read that found nothing confirms nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> confirmed(same),
))]
pub(super) fn is_confirmed(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => false,
    }
}

/// Whether something that is there differs. Where nothing is there, nothing differs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> disputed(same),
))]
pub(super) fn differs(same: Option<bool>) -> bool {
    match same {
        Some(same) => !same,
        None => false,
    }
}

/// Whether the outcome of a key may be told: the principal is admitted to the database, and it is still the birth that the
/// key was bound to.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (admitted && same_birth),
))]
pub(super) fn may_tell(admitted: bool, same_birth: bool) -> bool {
    admitted && same_birth
}

/// The horizon that a new binding is judged by. A key that is bound was judged before, and a perpetual one has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bound ==> out is None,
        !bound ==> out == horizon,
))]
pub(super) fn judged_horizon(bound: bool, horizon: Option<i64>) -> Option<i64> {
    if bound { None } else { horizon }
}

/// Whether the binding is of the birth that the request names, so that its anchor has to be the request's too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && same_feed),
))]
pub(super) fn binds_here(same_database: bool, same_feed: bool) -> bool {
    same_database && same_feed
}

/// A successor cannot be a database whose loss the chain already traversed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (earlier == successor),
))]
pub(super) fn revisits(earlier: u128, successor: u128) -> bool {
    earlier == successor
}

/// A lookup without a feed checks only the database. A supplied feed must match in full.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && match requested {
        None => true,
        Some(key) => recorded@ =~= key@,
    }),
))]
pub(super) fn current_birth(same_database: bool, recorded: &[u8], requested: Option<&[u8]>) -> bool {
    if !same_database { return false; }
    match requested {
        None => true,
        Some(key) => same_bytes(recorded, key),
    }
}

#[test]
fn a_loss_chain_compares_the_whole_database_id() {
    assert!(revisits(7, 7));
    assert!(!revisits(7, (1u128 << 64) | 7));
}

#[test]
fn an_omitted_feed_does_not_override_a_database_mismatch() {
    assert!(!current_birth(false, &[1], None));
    assert!(!current_birth(false, &[1], Some(&[1])));
    assert!(current_birth(true, &[1], None));
    assert!(!current_birth(true, &[1], Some(&[])));
    assert!(current_birth(true, &[1], Some(&[1])));
}
