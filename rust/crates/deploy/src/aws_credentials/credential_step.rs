//! Credential input validation and matching cache lifetimes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::life_step::{self, CredentialLifetime};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn ttl(seconds: u64) -> int {
    if seconds * 1_000_000 > u64::MAX { u64::MAX as int } else { seconds * 1_000_000 }
}

pub open spec fn complete(id: usize, secret: usize) -> bool {
    id > 0 && secret > 0
}

pub(crate) open spec fn supplied(expiry: Option<i64>) -> CredentialLifetime {
    match expiry {
        None => CredentialLifetime::Unbounded,
        Some(end) => CredentialLifetime::ExpiresAt(end),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (length != 0),
))]
pub(super) fn nonempty(length: usize) -> bool {
    length > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == complete(id, secret),
))]
pub(super) fn valid_keys(id: usize, secret: usize) -> bool {
    nonempty(id) && nonempty(secret)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (seconds * 1_000_000 <= u64::MAX),
))]
pub(super) fn fits_micros(seconds: u64) -> bool {
    seconds <= u64::MAX / 1_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires seconds * 1_000_000 <= u64::MAX,
    ensures out == seconds * 1_000_000,
))]
pub(super) fn exact_micros(seconds: u64) -> u64 {
    seconds * 1_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ttl(seconds),
))]
pub(super) fn ttl_micros(seconds: u64) -> u64 {
    if fits_micros(seconds) { exact_micros(seconds) } else { u64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == supplied(expiry),
))]
pub(super) fn provider_lifetime(expiry: Option<i64>) -> CredentialLifetime {
    match expiry {
        Some(instant) => CredentialLifetime::ExpiresAt(instant),
        None => CredentialLifetime::Unbounded,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (life_step::end_of(life), life),
))]
pub(super) fn expose(life: CredentialLifetime) -> (Option<i64>, CredentialLifetime) {
    (life_step::end(life), life)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let end = match stated { Some(s) => s * 1_000_000, None => now + reuse };
        &&& out is Some <==> now < end <= i64::MAX
        &&& out matches Some(pair) ==> pair.0 == Some(end as i64)
            && pair.0 == life_step::end_of(pair.1) && (pair.1 is ExpiresAt <==> stated is Some)
    }),
))]
pub(super) fn file_window(stated: Option<u64>, now: i64, reuse: u64) -> Option<(Option<i64>, CredentialLifetime)> {
    match life_step::of_file(stated, now, reuse) {
        Some(life) => Some(expose(life)),
        None => None,
    }
}
