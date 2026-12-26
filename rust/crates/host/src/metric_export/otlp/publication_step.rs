//! OTLP publication timing, response handling and point fields.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The loop maintains equal lengths and checks its index.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn point_start(cumulative: bool, started: u64) -> u64 {
    if !cumulative { 0 } else { started }
}

pub open spec fn percentile(slot: usize) -> u8 {
    if slot == 0 { 50 } else if slot == 1 { 95 } else { 99 }
}

pub open spec fn rejection_count(partial: Option<i64>) -> i64 {
    match partial { Some(count) => count, None => 0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if due { None } else { Some(next) },
))]
pub(super) fn pending_tick<T>(next: T, due: bool) -> Option<T> {
    if due { None } else { Some(next) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == exported, out@[1] == failed, out@[2] == errors,
))]
pub(super) fn counters(exported: u64, failed: u64, errors: u64) -> [u64; 3] {
    [exported, failed, errors]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (message_bytes > 0),
))]
pub(super) fn warn_response(message_bytes: usize) -> bool {
    message_bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rejection_count(partial),
))]
pub(super) fn rejected(partial: Option<i64>) -> i64 {
    match partial {
        Some(rejected) => rejected,
        None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == point_start(cumulative, started),
))]
pub(super) fn number_start(cumulative: bool, started: u64) -> u64 {
    if cumulative { started } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if consistent { Some(count) } else { None },
))]
pub(super) fn timer_count(count: u64, consistent: bool) -> Option<u64> {
    if consistent { Some(count) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires slot < 3,
    ensures out == percentile(slot), 50 <= out <= 99,
))]
pub(super) fn quantile_percent(slot: usize) -> u8 {
    match slot { 0 => 50, 1 => 95, _ => 99 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left@.len() == right@.len()
        && forall|i: int| 0 <= i < left@.len() ==> #[trigger] left@[i] == right@[i]),
))]
pub(super) fn same_unit(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= left.len(),
            left.len() == right.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] left@[j] == right@[j],
        decreases left.len() - i,
    ))]
    while i < left.len() {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(left@[i as int] != right@[i as int]); }
            return false;
        }
        i += 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn response_and_point_fields_keep_their_meaning() {
    assert_eq!(rejected(None), 0);
    assert_eq!(rejected(Some(-1)), -1);
    assert_eq!(number_start(false, 5), 0);
    assert_eq!([0, 1, 2].map(quantile_percent), [50, 95, 99]);
    assert!(!same_unit(&[115], &[66, 121]));
}
