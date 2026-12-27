//! Which stored events of one row a feed page delivers, and in what order.
//!
//! A row history is read newest first, since an erase hides the versions below it. The page delivers each event that
//! its window holds once, the oldest first. Verus area `window_events`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The places of the events that the page holds in a newest-first history, the oldest event first. `held` has what the page
/// says of each event, or none for an event outside the page.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|i: int, j: int| 0 <= i < j < out@.len() ==> out@[i] > out@[j],
    forall|k: usize| #[trigger] out@.contains(k) <==> k < held@.len() && held@[k as int] is Some,
))]
pub(super) fn oldest_first<T>(held: &[Option<T>]) -> Vec<usize> {
    let mut order: Vec<usize> = Vec::new();
    let mut at = held.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= held@.len(),
            forall|i: int| 0 <= i < order@.len() ==> at <= #[trigger] order@[i],
            forall|i: int, j: int| 0 <= i < j < order@.len() ==> order@[i] > order@[j],
            forall|k: usize| #[trigger] order@.contains(k) <==> at <= k < held@.len() && held@[k as int] is Some,
        decreases at,
    ))]
    while at > 0 {
        at -= 1;
        if held[at].is_some() {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = order@; }
            order.push(at);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(order@[before.len() as int] == at);
                assert forall|k: usize| #[trigger] order@.contains(k) <==> before.contains(k) || k == at by {
                    if before.contains(k) {
                        let i = choose|i: int| 0 <= i < before.len() && before[i] == k;
                        assert(order@[i] == k);
                    }
                    if order@.contains(k) && k != at {
                        let i = choose|i: int| 0 <= i < order@.len() && order@[i] == k;
                        assert(before[i] == k);
                    }
                }
            }
        }
    }
    order
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_event_of_the_page_is_named_once_and_the_oldest_first() {
        assert_eq!(oldest_first(&[None, Some('d'), Some('c'), None, Some('a')]), [4, 2, 1]);
        assert!(oldest_first::<char>(&[None, None]).is_empty());
        assert!(oldest_first::<char>(&[]).is_empty());
    }
}
