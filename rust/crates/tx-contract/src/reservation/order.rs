//! What a failed reservation order says about an earlier use of the same key.

use rtdb_value::error::Anomaly;
#[cfg(verus_keep_ghost)]
use rtdb_value::error::{ConflictKind, Kind};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A stale reservation cannot order a fresh keyed write and leaves the key's prior use unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.kind == error.kind, out.code == error.code,
    out.message == error.message, out.context == error.context,
    out.waits_for_nothing() == error.waits_for_nothing(),
    if error.code.detail is None && error.kind == Kind::Conflict(ConflictKind::CutUndone) {
        out.is_doubted() && out.leaves_open()
    } else {
        out == error
    },
))]
pub fn reservation_order_refusal(error: Anomaly) -> Anomaly {
    if error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::CutUndone)) {
        error.with_prior_use_unknown()
    } else {
        error
    }
}

#[cfg(test)]
#[test]
fn only_an_undone_order_adds_doubt_without_losing_the_restore_cut() {
    let undone = super::reservation_restored([7; 16], 12, 8, Some(40));
    let refused = reservation_order_refusal(undone.clone());
    assert!(refused.prior_use_unknown());
    assert_eq!(refused, undone.with_prior_use_unknown());

    let expired = Anomaly::from_code(crate::errors::RESERVATION_EXPIRED, "Expired");
    assert_eq!(reservation_order_refusal(expired.clone()), expired);
    let uncertain = expired.with_prior_use_unknown();
    assert_eq!(reservation_order_refusal(uncertain.clone()), uncertain);
}
