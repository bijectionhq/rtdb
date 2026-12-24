//! Whether an erase by unit may take the unit postings.
//!
//! A posting is what a member finds its own rows by when it resolves the erase, and one posting stands for every version of
//! its row. So the postings stay until each living member below the issuer has resolved the erase. Everything else that the
//! erase covers goes at once.
//!
//! Verus area `resolved_posting`. The caller reads the members (`posting_wait.rs`).
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A database below the issuer that has a root, as its newest root and its records show it.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) struct Standing {
    /// It ended for good, or its successor resolves in its place. Nobody names a row of its history any more.
    pub(super) ended: bool,
    /// Its newest root shows the erase resolved.
    pub(super) resolved: bool,
    /// Its newest root names no table of unit postings, so no file that it reads holds one.
    pub(super) unposted: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn answered(member: Standing) -> bool { member.ended || member.resolved || member.unposted }

}

/// Whether the postings wait for `member`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !answered(member)))]
pub(super) const fn waits_for(member: Standing) -> bool { !member.ended && !member.resolved && !member.unposted }

/// Whether the postings may go. They wait for one member as for many.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> forall|i: int| 0 <= i < members@.len() ==> answered(#[trigger] members@[i]),
))]
pub(super) fn may_take(members: &[Standing]) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= members@.len(),
            forall|i: int| 0 <= i < next ==> answered(#[trigger] members@[i]),
        decreases members@.len() - next,
    ))]
    while next < members.len() {
        if waits_for(members[next]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!answered(members@[next as int])); }
            return false;
        }
        next += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_living_member_that_has_not_resolved_keeps_every_posting() {
        let sleeps = Standing { ended: false, resolved: false, unposted: false };
        let (ended, resolved) = (Standing { ended: true, ..sleeps }, Standing { resolved: true, ..sleeps });
        let unposted = Standing { unposted: true, ..sleeps };
        assert!(may_take(&[]) && may_take(&[resolved, ended, unposted]));
        assert!(!may_take(&[resolved, sleeps, ended, unposted]));
    }
}
