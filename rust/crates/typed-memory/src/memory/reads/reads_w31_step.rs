//! Which cuts, redemptions and resumed places an embedded read refuses before it reads.
//!
//! `verification/verus/w31_c06_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a read is admitted at the cut that it states: its evidence embeds that cut, and the database stamped it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> embedded && stamped))]
pub(super) fn admits_cut(embedded: bool, stamped: bool) -> bool {
    embedded && stamped
}

/// Whether a read asks for the contributors of a recorded count and declines the witness that names the record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> redeems && unwitnessed))]
pub(super) fn redeems_unwitnessed(unwitnessed: bool, redeems: bool) -> bool {
    unwitnessed && redeems
}

/// Only a recorded answer bound for memory needs the durable ownership check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !journal_target && recorded,
))]
pub(super) fn check_owner(recorded: bool, journal_target: bool) -> bool {
    recorded && !journal_target
}

/// Expiry cannot rewind behind either clock, even on a historical cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= cut,
    (ordered matches Some(head) ==> out >= head),
    (witness matches Some(lower) ==> out >= lower),
    out == cut || ordered == Some(out) || witness == Some(out),
))]
pub(super) fn expiry_clock(cut: i64, ordered: Option<i64>, witness: Option<i64>) -> i64 {
    let at = match ordered {
        Some(head) if head > cut => head,
        _ => cut,
    };
    match witness {
        Some(lower) if lower > at => lower,
        _ => at,
    }
}

/// A contributor request may learn only that the presented answer is invalid.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if redeeming { None::<E> } else { Some(error) }),
))]
pub(super) fn disclose_basis<E>(redeeming: bool, error: E) -> Option<E> {
    if redeeming { None } else { Some(error) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn recorded_reads_respect_ownership_and_the_latest_expiry_bound() {
    assert!(check_owner(true, false));
    assert!(!check_owner(true, true));
    assert!(!check_owner(false, false));
    assert_eq!(expiry_clock(-9, None, None), -9);
    assert_eq!(expiry_clock(-9, Some(-3), Some(-5)), -3);
    assert_eq!(expiry_clock(-9, Some(-3), Some(0)), 0);
    assert_eq!(expiry_clock(9, Some(3), Some(5)), 9);
    assert_eq!(disclose_basis(true, 7), None);
    assert_eq!(disclose_basis(false, 7), Some(7));
}
