//! Which of two versions of a row is the later one. A read takes them from its sources in any order.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The place of a version in the history of its row.
pub(super) type Precedence = (Timestamp, (u128, u64));

#[cfg(verus_keep_ghost)]
verus! {

/// `seen` is not later than `held`.
pub(super) open spec fn covers(held: Precedence, seen: Precedence) -> bool {
    seen.0.0 < held.0.0 || seen.0.0 == held.0.0 && (seen.1.0 < held.1.0 || seen.1.0 == held.1.0 && seen.1.1 <= held.1.1)
}

}

/// Whether `next` is later than `held`. What `held` covers, a later version covers as well. So one that is replaced by each
/// later version ends as the newest of all, and as an erase it hides whatever an older erase hid.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match held {
    None => out,
    Some(held) => out == !covers(held, next)
        && (out ==> forall|seen: Precedence| #[trigger] covers(held, seen) ==> covers(next, seen)),
}))]
pub(super) fn is_later(held: Option<Precedence>, next: Precedence) -> bool {
    match held {
        None => true,
        Some(held) => next.0.0 > held.0.0
            || (next.0.0 == held.0.0 && (next.1.0 > held.1.0 || (next.1.0 == held.1.0 && next.1.1 > held.1.1))),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_order_is_the_one_of_the_tuples() {
        let places: Vec<Precedence> = [-1, 0, 1].into_iter()
            .flat_map(|at| [0, 1].into_iter().flat_map(move |version| [0, 1].map(|ordinal| (Timestamp(at), (version, ordinal))))).collect();
        for &held in &places {
            assert!(is_later(None, held));
            for &next in &places { assert_eq!(is_later(Some(held), next), next > held, "{held:?} {next:?}"); }
        }
    }
}
