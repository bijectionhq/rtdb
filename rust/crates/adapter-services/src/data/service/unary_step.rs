//! Which unary requests need a measured body, and what the writer owes each caller.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum UnaryBudget {
    Uncharged,
    Message(usize),
    Read(usize),
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum FailureAt {
    Admission,
    Execution,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The first amount is checked against the read limit before the second is reserved.
pub(super) open spec fn charges(budget: UnaryBudget, bytes: usize) -> (Option<usize>, Option<(usize, usize)>) {
    match budget {
        UnaryBudget::Uncharged => (None, None),
        UnaryBudget::Message(n) => (None, Some((bytes, n))),
        UnaryBudget::Read(n) => (Some(bytes), Some((bytes, n))),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> budget is Uncharged,
        budget matches UnaryBudget::Message(n) ==> out == Some(n),
        budget matches UnaryBudget::Read(n) ==> out == Some(n),
))]
pub(super) fn expansion(budget: UnaryBudget) -> Option<usize> {
    match budget {
        UnaryBudget::Uncharged => None,
        UnaryBudget::Message(factor) => Some(factor),
        UnaryBudget::Read(factor) => Some(factor),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(budget is Uncharged),
))]
pub(super) fn needs_size(budget: UnaryBudget) -> bool {
    expansion(budget).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> budget is Read,
))]
pub(super) fn read_limited(budget: UnaryBudget) -> bool {
    matches!(budget, UnaryBudget::Read(_))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charges(budget, bytes).0,
))]
pub(super) fn read_check(budget: UnaryBudget, bytes: usize) -> Option<usize> {
    if read_limited(budget) { Some(bytes) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charges(budget, bytes).1,
))]
pub(super) fn reserve(budget: UnaryBudget, bytes: usize) -> Option<(usize, usize)> {
    match expansion(budget) {
        Some(factor) => Some((bytes, factor)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charges(budget, bytes),
))]
pub(super) fn charge_plan(budget: UnaryBudget, bytes: usize) -> (Option<usize>, Option<(usize, usize)>) {
    (read_check(budget, bytes), reserve(budget, bytes))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stage is Execution,
))]
pub(super) fn after_handoff(stage: FailureAt) -> bool {
    matches!(stage, FailureAt::Execution)
}

/// Only routed replies acquire an origin witness. Keep the actual serving database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        routed ==> out == Some(database),
        !routed ==> out is None,
))]
pub(super) fn outgoing_witness<D>(routed: bool, database: D) -> Option<D> {
    if routed { Some(database) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn budget_keeps_measured_bytes_separate_from_expansion() {
        use UnaryBudget::*;
        assert!(!needs_size(Uncharged));
        assert_eq!(charge_plan(Uncharged, usize::MAX), (None, None));
        assert!(needs_size(Message(0)));
        assert!(!read_limited(Message(2)));
        assert_eq!(charge_plan(Message(2), 7), (None, Some((7, 2))));
        assert!(needs_size(Read(3)));
        assert!(read_limited(Read(3)));
        assert_eq!(charge_plan(Read(3), 0), (Some(0), Some((0, 3))));
        assert_eq!(charge_plan(Read(2), usize::MAX), (Some(usize::MAX), Some((usize::MAX, 2))));
    }

    #[test]
    fn handoff_and_origin_follow_the_call_stage_and_route() {
        assert!(!after_handoff(FailureAt::Admission));
        assert!(after_handoff(FailureAt::Execution));
        assert_eq!(outgoing_witness(false, 7), None);
        assert_eq!(outgoing_witness(true, 7), Some(7));
    }
}
