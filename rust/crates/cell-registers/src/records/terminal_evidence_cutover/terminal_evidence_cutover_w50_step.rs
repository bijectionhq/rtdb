//! The time through which activation can skip receipts in this pool.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn expiry_floor_rule(watermark: Option<i64>) -> i64 {
    match watermark { Some(through) => through, None => i64::MIN }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == expiry_floor_rule(watermark),
))]
pub(super) fn expiry_floor(watermark: Option<i64>) -> i64 {
    match watermark { None => i64::MIN, Some(through) => through }
}
