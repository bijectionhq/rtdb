//! An embedded read checks expiry at the later of its cut and its latest clock evidence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn expiry(cut: i64, latest: Option<i64>) -> i64 {
    match latest {
        Some(time) => if time < cut { cut } else { time },
        None => cut,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == expiry(cut, latest), out >= cut))]
pub(super) fn expiry_time(cut: i64, latest: Option<i64>) -> i64 {
    match latest {
        Some(time) if time > cut => time,
        _ => cut,
    }
}
