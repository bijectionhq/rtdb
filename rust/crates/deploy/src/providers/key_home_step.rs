//! Key-home routing and the conditions for opening both copies.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn routed<B, K>(primary: B, replica: B, key: K, backup: K) -> ((B, K), (B, K)) {
    let first = (primary, key);
    (first, (replica, backup))
}

pub open spec fn recovery<B, K>(history: B, media: ((B, K), (B, K))) -> (B, K) {
    (history, media.1.1)
}

pub open spec fn separate(primary: Seq<char>, replica: Seq<char>) -> bool {
    primary != replica
}

pub open spec fn safe_bucket(versioned: Option<bool>) -> bool {
    versioned == Some(false)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "primary"@,
))]
pub(crate) fn primary_directory() -> &'static str {
    "primary"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "secondary"@,
))]
pub(crate) fn replica_directory() -> &'static str {
    "secondary"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "log"@,
))]
pub(crate) fn log_directory() -> &'static str {
    "log"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "kms.key"@,
))]
pub(crate) fn kms_file() -> &'static str {
    "kms.key"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == routed(primary, replica, key, backup),
))]
pub(crate) fn pair_media<B, K>(primary: B, replica: B, key: K, backup: K) -> ((B, K), (B, K)) {
    ((primary, key), (replica, backup))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == recovery(history, media),
))]
pub(crate) fn history_route<B, K>(history: B, media: ((B, K), (B, K))) -> (B, K) {
    let (_, (_, key)) = media;
    (history, key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == separate(primary@, replica@),
))]
pub(crate) fn distinct(primary: &str, replica: &str) -> bool {
    !(primary == replica)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == safe_bucket(versioned),
))]
pub(crate) fn unversioned(versioned: Option<bool>) -> bool {
    match versioned {
        Some(enabled) => !enabled,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is None) <==> separate(primary@, replica@),
        out is Some ==> (out->0)@ == "the key home needs two distinct buckets"@,
))]
pub(crate) fn bucket_conflict(primary: &str, replica: &str) -> Option<&'static str> {
    if distinct(primary, replica) { None } else { Some("the key home needs two distinct buckets") }
}
