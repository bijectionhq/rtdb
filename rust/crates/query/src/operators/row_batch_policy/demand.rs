//! The batch requirements of one operator and their union over a plan.

#![allow(unexpected_cfgs)]

use rtdb_plan::JoinKind;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RowBatchPolicy {
    pub fill: bool,
    pub limit: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn union(a: RowBatchPolicy, b: RowBatchPolicy) -> RowBatchPolicy {
    RowBatchPolicy { fill: a.fill || b.fill, limit: a.limit || b.limit }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for RowBatchPolicy {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out.fill, !out.limit))]
    fn default() -> Self { Self { fill: false, limit: false } }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RowBatchPolicy {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == union(self, other),
            out.fill == (self.fill || other.fill),
            out.limit == (self.limit || other.limit),
    ))]
    pub(super) fn merge(self, other: Self) -> Self {
        Self { fill: self.fill || other.fill, limit: self.limit || other.limit }
    }

    /// The remaining subtree cannot add a requirement.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.fill && self.limit),
    ))]
    pub(super) fn complete(self) -> bool {
        self.fill && self.limit
    }

    /// Stop the walk exactly when the accumulated requirements absorb every remaining subtree.
    #[cfg_attr(verus_keep_ghost, verus_spec(stop =>
        ensures
            *final(self) == union(*old(self), next),
            stop == (final(self).fill && final(self).limit),
            stop ==> forall|rest: RowBatchPolicy| #[trigger] union(*final(self), rest) == *final(self),
    ))]
    pub(super) fn include(&mut self, next: Self) -> bool {
        *self = self.merge(next);
        self.complete()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.fill, out.limit == (groups > 0),
    ))]
    pub(super) fn aggregate(groups: usize) -> Self {
        Self { fill: true, limit: groups != 0 }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.limit == (!(kind is Inner) && !(kind is Cross)),
            out.fill == (!(kind is Cross) && conditioned && !(direct && !nested)),
    ))]
    pub(super) fn join(kind: JoinKind, conditioned: bool, nested: bool, direct: bool) -> Self {
        let limit = match kind {
            JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::Single
            | JoinKind::Semi | JoinKind::Anti => true,
            JoinKind::Inner | JoinKind::Cross => false,
        };
        Self { fill: !matches!(kind, JoinKind::Cross) && conditioned && (nested || !direct), limit }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures !out.fill, out.limit == (keys >= 2 && computed),
    ))]
    pub(super) fn sort(keys: usize, computed: bool) -> Self {
        Self { fill: false, limit: keys > 1 && computed }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.limit == complex, out.fill == (complex && !scan),
    ))]
    pub(super) fn project(complex: bool, scan: bool) -> Self {
        Self { fill: complex && !scan, limit: complex }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((a_left && b_right) || (b_left && a_right)),
))]
pub(super) fn crosses_inputs(a_left: bool, b_left: bool, a_right: bool, b_right: bool) -> bool {
    if a_left && b_right { true } else { a_right && b_left }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_default_policy_adds_no_requirements_to_either_side_of_a_merge() {
        let empty = RowBatchPolicy::default();
        for policy in [RowBatchPolicy::aggregate(0), RowBatchPolicy::sort(2, true)] {
            for merged in [empty.merge(policy), policy.merge(empty)] {
                assert_eq!((merged.fill, merged.limit), (policy.fill, policy.limit));
            }
        }
    }

    #[test]
    fn fill_and_limit_from_separate_nodes_stop_the_walk_in_either_order() {
        let fill = RowBatchPolicy::aggregate(0);
        let limit = RowBatchPolicy::sort(2, true);
        for (one, other) in [(fill, limit), (limit, fill)] {
            let mut policy = RowBatchPolicy::default();
            assert!(!policy.include(one));
            assert!(!policy.include(one));
            assert!(policy.include(other));
            assert!(policy.include(RowBatchPolicy::default()));
            assert!(policy.fill && policy.limit);
        }
    }

    #[test]
    fn only_a_root_direct_join_skips_filling_a_conditioned_inner_join() {
        let root = RowBatchPolicy::join(JoinKind::Inner, true, false, true);
        let nested = RowBatchPolicy::join(JoinKind::Inner, true, true, true);
        assert!(!root.fill);
        assert!(nested.fill);
        assert!(RowBatchPolicy::join(JoinKind::Inner, true, false, false).fill);
        assert!(!nested.complete());
        assert!(nested.merge(RowBatchPolicy::project(true, true)).complete());
        assert!(!nested.merge(RowBatchPolicy::sort(1, true)).complete());
    }

    #[test]
    fn either_equality_orientation_must_span_the_two_inputs() {
        assert!(crosses_inputs(true, false, false, true));
        assert!(crosses_inputs(false, true, true, false));
        assert!(!crosses_inputs(true, true, false, false));
        assert!(!crosses_inputs(false, false, true, true));
    }
}
