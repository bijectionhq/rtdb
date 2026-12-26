//! Disk cache sizing, gauge order and counter sampling.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Capacity {
    Fixed(u64),
    VolumeRatio,
}

pub(crate) enum Sample { Live, Step }
pub(crate) enum Storage { Provider, Rows }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn available(maximum: u64, used: u64) -> int {
    maximum as int - used as int
}

pub open spec fn clock(ms: u128) -> int {
    if ms > i64::MAX as u128 { i64::MAX as int } else { ms as int }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures limit matches Some(bytes) ==> out == Capacity::Fixed(bytes),
        limit is None ==> out is VolumeRatio,
))]
pub(crate) fn capacity(limit: Option<u64>) -> Capacity {
    match limit {
        Some(bytes) => Capacity::Fixed(bytes),
        None => Capacity::VolumeRatio,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if storage is Provider { 512usize } else { 4096usize },
))]
pub(crate) fn reservation(storage: Storage) -> usize {
    match storage {
        Storage::Provider => 512,
        Storage::Rows => 4096,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == available(maximum, used),
))]
pub(crate) fn free_bytes(maximum: u64, used: u64) -> i128 {
    maximum as i128 - used as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == used, out.1 == available(maximum, used), out.2 == maximum,
))]
pub(crate) fn gauge_values(maximum: u64, used: u64) -> (u64, i128, u64) {
    (used, free_bytes(maximum, used), maximum)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clock(ms),
))]
pub(crate) fn elapsed_ms(ms: u128) -> i64 {
    if ms > i64::MAX as u128 { i64::MAX } else { ms as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out@[0], out@[1], out@[2], out@[3]) == (misses, read, written, unkept),
))]
pub(crate) fn traffic(misses: u64, read: u64, written: u64, unkept: u64) -> [u64; 4] {
    [misses, read, written, unkept]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|i: int| 0 <= i < 4 ==> #[trigger] out@[i] == match snapshot {
        None => None,
        Some(values) => Some(values@[i]),
    },
))]
pub(crate) fn observations(snapshot: Option<[u64; 4]>) -> [Option<u64>; 4] {
    match snapshot {
        None => [None; 4],
        Some(v) => [Some(v[0]), Some(v[1]), Some(v[2]), Some(v[3])],
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> sample is Step,
))]
pub(crate) fn step_sample(sample: Sample) -> bool {
    matches!(sample, Sample::Step)
}
