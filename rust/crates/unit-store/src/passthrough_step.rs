//! Plaintext key admission and the conditional-write retry sequence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn valid_segment_rule(first: Option<u8>) -> bool {
    first is Some && first != Some(47u8)
}

pub open spec fn next_ceiling_rule(ms: u64) -> u64 {
    if ms == 0 { 2 } else if ms >= 32 { 64 } else { (ms * 2) as u64 }
}

pub open spec fn needs_delay_rule(ms: u64) -> bool {
    ms > 0
}

pub open spec fn advance_seed_rule(seed: u64) -> u64 {
    ((seed as int + 0x9e3779b97f4a7c15) % 0x10000000000000000) as u64
}

pub open spec fn mix_first_rule(sample: u64) -> u64 {
    (sample ^ (sample >> 30))
}

pub open spec fn mix_second_rule(sample: u64) -> u64 {
    (sample ^ (sample >> 27))
}

pub open spec fn mix_last_rule(sample: u64) -> u64 {
    (sample ^ (sample >> 31))
}

pub open spec fn delay_ms_rule(ceiling: u64, sample: u64) -> u64 {
    ((ceiling / 2) as int + (sample as int) % ((ceiling / 2) as int + 1)) as u64
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_segment_rule(first),
))]
pub(crate) fn valid_segment(first: Option<u8>) -> bool {
    match first { Some(byte) => byte != 47, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == next_ceiling_rule(ms),
))]
pub(crate) fn next_ceiling(ms: u64) -> u64 {
    if ms >= 32 { 64 } else if ms == 0 { 2 } else { ms * 2 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == needs_delay_rule(ms),
))]
pub(crate) fn needs_delay(ms: u64) -> bool {
    ms != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == advance_seed_rule(seed),
))]
pub(crate) fn advance_seed(seed: u64) -> u64 {
    seed.wrapping_add(0x9e3779b97f4a7c15)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mix_first_rule(sample),
))]
pub(crate) fn mix_first(sample: u64) -> u64 {
    sample ^ (sample >> 30)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mix_second_rule(sample),
))]
pub(crate) fn mix_second(sample: u64) -> u64 {
    sample ^ (sample >> 27)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mix_last_rule(sample),
))]
pub(crate) fn mix_last(sample: u64) -> u64 {
    sample ^ (sample >> 31)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == delay_ms_rule(ceiling, sample),
))]
pub(crate) fn delay_ms(ceiling: u64, sample: u64) -> u64 {
    let half = ceiling / 2;
    half + sample % (half + 1)
}
