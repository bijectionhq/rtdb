//! Admission routes, orders and wire shapes of a transaction record.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whose rule admits a record, by the namespace of its receipt.
pub(crate) enum AdmissionRoute {
    Resolution,
    Router,
    /// The namespace belongs to a retired extension.
    Retired,
    Ordinary,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn routed(resolution: bool, router: bool, retired: bool) -> int {
    if resolution { 0 } else if router { 2 } else if retired { 3 } else { 4 }
}

// lean-link: anchored_request = RTDB.Writer.AnchoredReceipts.requestBinding
pub closed spec fn request_binding_spec(same_key: bool, admitted: i64, committed: i64, frame: Option<(i64, i64)>) -> bool {
    match frame {
        Some((observed, assigned)) => same_key && admitted == observed && committed == assigned,
        None => same_key && admitted <= committed,
    }
}

pub closed spec fn label_shaped(len: usize) -> bool {
    len == 0 || len == 32
}

pub open spec fn extended(section: bool, addresses: bool, retired_receipt: bool, retired_effect: bool) -> bool {
    section || addresses || retired_receipt || retired_effect
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Resolution <==> routed(resolution, router, retired) == 0,
        out is Router <==> routed(resolution, router, retired) == 2,
        out is Retired <==> routed(resolution, router, retired) == 3,
        out is Ordinary <==> !resolution && !router && !retired,
))]
pub(crate) fn admission_route(resolution: bool, router: bool, retired: bool) -> AdmissionRoute {
    if resolution {
        AdmissionRoute::Resolution
    } else if router {
        AdmissionRoute::Router
    } else if retired {
        AdmissionRoute::Retired
    } else {
        AdmissionRoute::Ordinary
    }
}

/// Whether a record carries anything of an extension that this version does not read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> extended(section, addresses, retired_receipt, retired_effect),
))]
pub(crate) fn extends_record(section: bool, addresses: bool, retired_receipt: bool, retired_effect: bool) -> bool {
    section || addresses || retired_receipt || retired_effect
}

/// An ended label is named by its digest, or is the unknown label.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> label_shaped(len),
))]
pub(crate) fn label_length(len: usize) -> bool {
    len == 0 || len == 32
}

/// A Submit records both clocks. Other requests can precede their commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == request_binding_spec(same_key, admitted, committed, frame),
))]
pub(super) fn request_binding(same_key: bool, admitted: i64, committed: i64, frame: Option<(i64, i64)>) -> bool {
    if !same_key { return false; }
    match frame {
        None => admitted <= committed,
        Some((observed, assigned)) => observed == admitted && assigned == committed,
    }
}

/// Only an admitted router record can use a retired generation as its sole effect.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(check_admission, ()), call_requires(retired, ()),
    ensures
        out ==> router && call_ensures(check_admission, (), true) && call_ensures(retired, (), true),
        !out ==> !router || call_ensures(check_admission, (), false)
            || (call_ensures(check_admission, (), true) && call_ensures(retired, (), false)),
))]
pub(super) fn router_retirement<A: FnOnce() -> bool, R: FnOnce() -> bool>(router: bool, check_admission: A, retired: R) -> bool {
    if !router { return false; }
    if !check_admission() { return false; }
    retired()
}

/// A recorded denial must agree with the cause and carry a definite kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (unknown || !same_kind || !same_code),
))]
pub(super) fn consistent_refusal(unknown: bool, same_kind: bool, same_code: bool) -> bool {
    !unknown && same_kind && same_code
}

/// An erased unit has its own payload even when the kind could also name a caller error.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        unit && erased_name ==> out == Some(erased),
        !(unit && erased_name) ==> out == if caller && kind_name { Some(kind) } else { None },
))]
pub(super) fn fallback_code(
    unit: bool, erased_name: bool, caller: bool, kind_name: bool, erased: i32, kind: i32,
) -> Option<i32> {
    if unit && erased_name { Some(erased) }
    else if caller && kind_name { Some(kind) }
    else { None }
}

/// The count that a record declares beside a list, so that a lost entry is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(len as u64),
))]
pub(crate) fn declared_count(len: usize) -> Option<u64> {
    Some(len as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_frame_binds_both_clocks_even_when_the_observation_exceeds_the_assignment() {
        assert!(request_binding(true, 12, 10, Some((12, 10))));
        assert!(!request_binding(false, 12, 10, Some((12, 10))));
        assert!(!request_binding(true, 12, 10, Some((11, 10))));
        assert!(!request_binding(true, 12, 10, Some((12, 11))));
        assert!(!request_binding(true, 12, 10, None));
        assert!(request_binding(true, 10, 10, None));
        assert!(request_binding(true, 9, 10, None));
        assert!(!request_binding(false, 9, 10, None));
    }

    #[test]
    fn retirement_checks_the_namespace_before_admission_and_admission_before_the_generation() {
        assert!(!router_retirement(false, || unreachable!(), || unreachable!()));
        assert!(!router_retirement(true, || false, || unreachable!()));
        assert!(!router_retirement(true, || true, || false));
        assert!(router_retirement(true, || true, || true));
    }
}
