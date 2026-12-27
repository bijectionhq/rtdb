//! Where a page of the deadline index goes on after a key.
//!
//! `verification/verus/w41_c05_steps` mounts this file and `rust/crates/row-deadline-store` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The least key above `key` in byte order.
pub(super) open spec fn key_after(key: Seq<u8>) -> Seq<u8> { key.push(0u8) }

}

/// The least key above `key`, so a page that begins there neither repeats an entry nor leaves one out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == key_after(key@)))]
pub(super) fn strictly_after(key: Vec<u8>) -> Vec<u8> {
    let mut next = key;
    next.push(0);
    next
}
