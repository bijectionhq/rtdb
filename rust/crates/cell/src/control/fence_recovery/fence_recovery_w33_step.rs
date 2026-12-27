//! Where a census member is now, whether its Drop was ordered, and when a page of its directory leads to the next one.
//!
//! `verification/verus/w33_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A page that has a next one ends with it, and it lies behind the place where the page began.
pub(super) open spec fn leads_on(next: Option<u128>, last: Option<u128>, after: Option<u128>) -> bool {
    match next {
        None => true,
        Some(id) => last == Some(id) && match after { None => true, Some(began) => began < id },
    }
}

pub(super) open spec fn standing_pool<T>(routed: Option<T>, census: T) -> T {
    match routed { Some(pool) => pool, None => census }
}

/// `frozen` is absent for a member that is not recorded frozen, and else says whether a Drop was issued for it.
pub(super) open spec fn ordered(frozen: Option<bool>) -> bool {
    frozen == Some(true)
}

}

/// Whether a page of a directory may be read further, or ends the directory.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> leads_on(next, last, after)))]
pub(super) fn page_leads_on(next: Option<u128>, last: Option<u128>, after: Option<u128>) -> bool {
    match (next, last) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(id), Some(end)) => id == end && match after {
            None => true,
            Some(began) => id > began,
        },
    }
}

/// The pool of a member now: the one of its route, which a move may have changed since the cut of the census.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == standing_pool(routed, census)))]
pub(super) fn pool_now<T>(routed: Option<T>, census: T) -> T {
    match routed {
        Some(pool) => pool,
        None => census,
    }
}

/// Whether an earlier call recorded the Drop of the member.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ordered(frozen)))]
pub(super) fn drop_ordered(frozen: Option<bool>) -> bool {
    match frozen {
        Some(issued) => issued,
        None => false,
    }
}

/// Whether a retired reservation may settle the member. One that was frozen had a head, so it was born.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> frozen is None))]
pub(super) fn may_be_unborn(frozen: Option<bool>) -> bool {
    match frozen {
        Some(_) => false,
        None => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_page_leads_only_to_its_own_end_behind_its_beginning() {
    assert!(page_leads_on(None, None, Some(4)));
    assert!(page_leads_on(Some(5), Some(5), Some(4)));
    assert!(page_leads_on(Some(5), Some(5), None));
    assert!(!page_leads_on(Some(5), Some(5), Some(5)));
    assert!(!page_leads_on(Some(5), Some(6), Some(4)));
    assert!(!page_leads_on(Some(5), None, None));
}
