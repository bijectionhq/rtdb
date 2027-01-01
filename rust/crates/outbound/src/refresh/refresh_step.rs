//! Credential cache decisions under the refresh lock, using the provider's lifetime rules.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::life_step::{self, CredentialLifetime};

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn capped(micros: u128) -> int {
    if micros > u64::MAX { u64::MAX as int } else { micros as int }
}

pub(super) open spec fn hit(life: CredentialLifetime, now: i64, margin: u64) -> bool {
    match life {
        CredentialLifetime::Unbounded => true,
        CredentialLifetime::ExpiresAt(end) => now + margin < end,
        CredentialLifetime::ReadAgainAt(end) => now < end,
    }
}

pub(super) open spec fn backup(life: CredentialLifetime, unavailable: bool, now: i64) -> bool {
    unavailable && (life matches CredentialLifetime::ExpiresAt(end) && now < end)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (micros <= u64::MAX),
))]
pub(super) fn fits_margin(micros: u128) -> bool {
    micros <= u64::MAX as u128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires micros <= u64::MAX,
    ensures out == micros,
))]
pub(super) fn exact_margin(micros: u128) -> u64 {
    micros as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(micros),
))]
pub(super) fn margin_micros(micros: u128) -> u64 {
    if fits_margin(micros) { exact_margin(micros) } else { u64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match expiry {
        Some(end) => CredentialLifetime::ExpiresAt(end),
        None => CredentialLifetime::Unbounded,
    },
))]
pub(super) fn lifetime(expiry: Option<i64>) -> CredentialLifetime {
    match expiry {
        None => CredentialLifetime::Unbounded,
        Some(instant) => CredentialLifetime::ExpiresAt(instant),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if usable { Some(credential) } else { None },
))]
pub(super) fn available<T>(credential: T, usable: bool) -> Option<T> {
    if usable { return Some(credential); }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if hit(life, now, margin) { Some(credential) } else { None },
))]
pub(super) fn cached<T>(credential: T, life: CredentialLifetime, now: i64, margin: u64) -> Option<T> {
    available(credential, life_step::reuses(life, now, margin))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if backup(life, unavailable, now) { Some(credential) } else { None },
))]
pub(super) fn fallback<T>(credential: T, life: CredentialLifetime, unavailable: bool, now: i64) -> Option<T> {
    available(credential, life_step::stands_in(life, unavailable, now))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some((credential, life)),
))]
pub(super) fn replacement<T>(credential: T, life: CredentialLifetime) -> Option<(T, CredentialLifetime)> {
    Some((credential, life))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match backup { Some(credential) => Ok(credential), None => Err(error) },
))]
pub(super) fn after_failure<T, E>(backup: Option<T>, error: E) -> Result<T, E> {
    match backup {
        Some(credential) => Ok(credential),
        None => Err(error),
    }
}
