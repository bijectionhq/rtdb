//! What the registry of metrics charges to its budget, and where a sample goes.
//!
//! `verification/verus/w14_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `out` is `total` where a `usize` holds it, and none otherwise.
pub open spec fn held(out: Option<usize>, total: int) -> bool {
    match out {
        Some(bytes) => bytes == total,
        None => total > usize::MAX,
    }
}

/// What the rows of one snapshot are charged.
pub open spec fn rows_total(rows: int, node: int, provided: int, meters: int) -> int {
    rows * (node + 2048) + provided + meters + 4096
}

}

/// The shard of the thread that drew `ticket`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shards > 0,
    ensures out == ticket % shards, out < shards,
))]
pub(super) fn shard_of(ticket: usize, shards: usize) -> usize { ticket % shards }

/// Whether a shard takes one more sample without growing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (pending < room)))]
pub(super) fn has_room(pending: usize, room: usize) -> bool { pending < room }

/// The bytes of the samples that wait: a full set in the shards, another in the state, and the shards themselves.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 2 * samples <= usize::MAX,
    ensures held(out, 2 * samples * sample + shards * shard),
))]
pub(super) fn sample_bytes(samples: usize, sample: usize, shards: usize, shard: usize) -> Option<usize> {
    let Some(waiting) = (2 * samples).checked_mul(sample) else { return None; };
    let Some(around) = shards.checked_mul(shard) else { return None; };
    waiting.checked_add(around)
}

/// The bytes that a registry reserves for as long as it lives.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures held(out, own + timers * timer + node + samples + 4096),
))]
pub(super) fn registry_bytes(own: usize, timers: usize, timer: usize, node: usize, samples: usize) -> Option<usize> {
    let Some(windows) = timers.checked_mul(timer) else { return None; };
    let Some(state) = own.checked_add(windows) else { return None; };
    let Some(named) = state.checked_add(node) else { return None; };
    let Some(sampled) = named.checked_add(samples) else { return None; };
    sampled.checked_add(4096)
}

/// The milliseconds of a metric clock, which stops at its last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        0 <= out,
        elapsed <= i64::MAX ==> out == elapsed,
        elapsed > i64::MAX ==> out == i64::MAX,
))]
pub(super) fn clock_ms(elapsed: u128) -> i64 {
    if elapsed <= i64::MAX as u128 { elapsed as i64 } else { i64::MAX }
}

/// The number of the registration after `id`. None repeats, so the last number is not given.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> id == u64::MAX,
        out matches Some(next) ==> next == id + 1,
))]
pub(super) fn next_registration(id: u64) -> Option<u64> { id.checked_add(1) }

/// The bytes that a copy of the list of `providers` providers reserves.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures held(out, providers * 256 + 256)))]
pub(super) fn snapshot_bytes(providers: usize) -> Option<usize> {
    let Some(listed) = providers.checked_mul(256) else { return None; };
    listed.checked_add(256)
}

/// One more part of a count or of a number of bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures held(out, total + part)))]
pub(super) fn with_part(total: usize, part: usize) -> Option<usize> { total.checked_add(part) }

/// The rows of one snapshot. Beside a row for each timer, meter and provided row stand 16 of the registry's own: six execution
/// counters, three of connections, and seven gauges.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires timers <= usize::MAX - 16,
    ensures held(out, timers + 16 + meters + provided),
))]
pub(super) fn row_count(timers: usize, meters: usize, provided: usize) -> Option<usize> {
    let Some(metered) = (timers + 16).checked_add(meters) else { return None; };
    metered.checked_add(provided)
}

/// The bytes that the rows of one snapshot reserve. Each may name the node.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes == rows_total(rows as int, node as int, provided as int, meters as int),
        out is None ==> node + 2048 > usize::MAX
            || rows_total(rows as int, node as int, provided as int, meters as int) > usize::MAX,
))]
pub(super) fn rows_bytes(rows: usize, node: usize, provided: usize, meters: usize) -> Option<usize> {
    let Some(each) = node.checked_add(2048) else { return None; };
    let Some(own) = rows.checked_mul(each) else { return None; };
    let Some(carried) = own.checked_add(provided) else { return None; };
    let Some(labelled) = carried.checked_add(meters) else { return None; };
    labelled.checked_add(4096)
}

/// The bytes of a provided row before its tags.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures held(out, name + 512)))]
pub(super) fn named_row_bytes(name: usize) -> Option<usize> { name.checked_add(512) }

/// The bytes of a provided row with one more tag.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures held(out, bytes + key + value + 256)))]
pub(super) fn tagged_row_bytes(bytes: usize, key: usize, value: usize) -> Option<usize> {
    let Some(keyed) = bytes.checked_add(key) else { return None; };
    let Some(whole) = keyed.checked_add(value) else { return None; };
    whole.checked_add(256)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == std::cmp::Ordering::Less) <==> left < right,
    (out == std::cmp::Ordering::Equal) <==> left == right,
    (out == std::cmp::Ordering::Greater) <==> left > right,
))]
pub(super) fn sample_order(left: i64, right: i64) -> std::cmp::Ordering {
    if left < right { std::cmp::Ordering::Less }
    else if left > right { std::cmp::Ordering::Greater }
    else { std::cmp::Ordering::Equal }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn sample_order_handles_ties_and_the_full_clock_range() {
    use std::cmp::Ordering;
    assert_eq!(sample_order(i64::MAX, i64::MIN), Ordering::Greater);
    assert_eq!(sample_order(0, 0), Ordering::Equal);
    assert_eq!(sample_order(-1, 0), Ordering::Less);
}
