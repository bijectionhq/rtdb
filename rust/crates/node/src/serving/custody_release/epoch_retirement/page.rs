//! A terminal page must cover the exact committed count.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn retirement_key_after(prior: Seq<u8>, next: Seq<u8>) -> bool {
    exists |at: int| 0 <= at < 32 && prior[at] < next[at]
        && (forall |prefix: int| 0 <= prefix < at ==> prior[prefix] == next[prefix])
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == retirement_key_after(prior@, next@),
))]
pub(crate) fn advances_retirement_reader_key(prior: &[u8; 32], next: &[u8; 32]) -> bool {
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant index <= 32, prior@.len() == 32, next@.len() == 32,
            forall |offset: int| 0 <= offset < index ==> prior@[offset] == next@[offset],
        decreases 32 - index,
    ))]
    while index < 32 {
        if prior[index] < next[index] {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(exists |at: int| 0 <= at < 32 && prior@[at] < next@[at]
                    && (forall |prefix: int| 0 <= prefix < at ==> prior@[prefix] == next@[prefix]))
                    by { let at = index as int; }
            }
            return true;
        }
        if prior[index] > next[index] {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(!retirement_key_after(prior@, next@)) by {
                    if retirement_key_after(prior@, next@) {
                        let at = choose |at: int| 0 <= at < 32 && prior@[at] < next@[at]
                            && (forall |prefix: int| 0 <= prefix < at ==> prior@[prefix] == next@[prefix]);
                        if at < index as int {
                            assert(prior@[at] == next@[at]);
                        } else if at > index as int {
                            assert(prior@[index as int] == next@[index as int]);
                        }
                    }
                }
            }
            return false;
        }
        index += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(prior@ =~= next@); }
    false
}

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
    out == (!exhausted || inventory_matches),
))]
pub(crate) fn admits_retirement_inventory(exhausted: bool, inventory_matches: bool) -> bool {
    !exhausted || inventory_matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!route_open && total > 0 && complete == total),
))]
pub(crate) fn completes_epoch_route_roster(route_open: bool, complete: usize, total: usize) -> bool {
    !route_open && total > 0 && complete == total
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_writer && same_close),))]
pub(crate) fn confirms_mounted_epoch_terminal(same_writer: bool, same_close: bool) -> bool {
    same_writer && same_close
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
