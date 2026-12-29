//! Which paths a physical rewrite replaces, and where a floor stops retiring spans.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum Rewrite {
    Reuse,
    Replace,
    Remove,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn action(present: bool, unchanged: bool) -> Rewrite {
    if !present { Rewrite::Remove }
    else if unchanged { Rewrite::Reuse }
    else { Rewrite::Replace }
}

pub(super) open spec fn expired(first: u64, floor: u64) -> bool {
    first < floor
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires unchanged ==> present,
    ensures out == action(present, unchanged),
))]
pub(super) fn rewrite(present: bool, unchanged: bool) -> Rewrite {
    if unchanged {
        Rewrite::Reuse
    } else if present {
        Rewrite::Replace
    } else {
        Rewrite::Remove
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> expired(first, floor),
))]
pub(super) fn retire(first: u64, floor: u64) -> bool {
    floor > first
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires match (current, prior) {
        (Some(new), Some(old)) => call_requires(same, (new, old)),
        _ => true,
    },
    ensures match (current, prior) {
        (None, _) => out is Remove,
        (Some(_), None) => out is Replace,
        (Some(new), Some(old)) => out is Reuse && call_ensures(same, (new, old), true)
            || out is Replace && call_ensures(same, (new, old), false),
    },
))]
pub(super) fn compare_revision<T, F: FnOnce(T, T) -> bool>(current: Option<T>, prior: Option<T>, same: F) -> Rewrite {
    match (current, prior) {
        (None, _) => rewrite(false, false),
        (Some(_), None) => rewrite(true, false),
        (Some(new), Some(old)) => rewrite(true, same(new, old)),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_pair_of_revisions_needs_comparison() {
        assert!(matches!(compare_revision(Some(1), None, |_, _| unreachable!()), Rewrite::Replace));
        assert!(matches!(compare_revision(None, Some(1), |_, _| unreachable!()), Rewrite::Remove));
        assert!(matches!(compare_revision(Some(2), Some(1), |new, prior| new > prior), Rewrite::Reuse));
    }
}
