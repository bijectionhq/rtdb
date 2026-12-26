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

/// The clock is signed, the bucket distinguishes transactions within one clock tick,
/// and an ordinal orders writes of the same transaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (time > held_time || (time == held_time
        && (bucket > held_bucket || (bucket == held_bucket && ordinal > held_ordinal)))),
))]
// lean-link: row_precedence = RTDB.Read.RowPrecedence.later
fn follows(held_time: i64, held_bucket: u128, held_ordinal: u64, time: i64, bucket: u128, ordinal: u64) -> bool {
    time > held_time
        || (time == held_time && (bucket > held_bucket || (bucket == held_bucket && ordinal > held_ordinal)))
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
        Some(held) => follows(held.0.0, held.1.0, held.1.1, next.0.0, next.1.0, next.1.1),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_order_is_the_one_of_the_tuples() {
        let places: Vec<Precedence> = [i64::MIN, -1, 0, 1, i64::MAX].into_iter()
            .flat_map(|at| [0, 1, 1u128 << 64, u128::MAX].into_iter()
                .flat_map(move |version| [0, 1, u64::MAX].map(|ordinal| (Timestamp(at), (version, ordinal))))).collect();
        for &held in &places {
            assert!(is_later(None, held));
            for &next in &places { assert_eq!(is_later(Some(held), next), next > held, "{held:?} {next:?}"); }
        }
    }
}
