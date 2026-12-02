//! A terminal page must cover the exact committed count.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const PAGE_KEYS: u64 = 64;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_request && positive_inventory && same_census),
))]
pub(crate) fn confirms_retirement_page(same_request: bool, positive_inventory: bool, same_census: bool) -> bool {
    same_request && positive_inventory && same_census
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (exhausted && seen == sealed && inventory_matches),
))]
pub(crate) fn completes_retirement_census(exhausted: bool, seen: u64, sealed: u64, inventory_matches: bool) -> bool {
    exhausted && seen == sealed && inventory_matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_some() <==> (size <= PAGE_KEYS && prior as int + size as int <= total as int
        && (if exhausted { prior as int + size as int == total as int }
            else { size > 0 && (prior as int + size as int) < total as int })),
    out matches Some(after) ==> after as int == prior as int + size as int,
))]
pub(crate) fn page_end(prior: u64, size: u64, total: u64, exhausted: bool) -> Option<u64> {
    let after = prior.checked_add(size)?;
    if size > PAGE_KEYS || after > total {
        return None;
    }
    if exhausted {
        if after == total { Some(after) } else { None }
    } else if size > 0 && after < total {
        Some(after)
    } else {
        None
    }
}
