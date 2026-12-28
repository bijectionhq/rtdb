//! Deployed register families, envelope formats and memory media.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn family(pool: bool) -> Seq<char> {
    if pool { "pool-domain"@ } else { "domain-media"@ }
}

pub open spec fn suffix(pool: bool) -> Seq<char> {
    if pool { "domain"@ } else { "names"@ }
}

pub open spec fn envelope(pool: bool) -> u32 {
    if pool { 3 } else { 2 }
}

pub open spec fn memory_key(replica: bool) -> Seq<char> {
    if replica { "memory:secondary"@ } else { "memory:primary"@ }
}

pub open spec fn memory_log_key(replica: bool) -> Seq<char> {
    if replica { "memory:log-secondary"@ } else { "memory:log-primary"@ }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == family(false),
))]
pub(crate) const fn media_family() -> &'static str {
    "domain-media"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == suffix(false),
))]
pub(crate) const fn media_suffix() -> &'static str {
    "names"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == envelope(false),
))]
pub(crate) const fn media_format() -> u32 {
    2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == family(true),
))]
pub(crate) const fn pool_family() -> &'static str {
    "pool-domain"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == suffix(true),
))]
pub(crate) const fn pool_suffix() -> &'static str {
    "domain"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == envelope(true),
))]
pub(crate) const fn pool_format() -> u32 {
    3
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "memory:objects"@,
))]
pub(crate) fn memory_objects() -> &'static str {
    "memory:objects"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == memory_key(replica),
))]
pub(crate) fn memory_keys(replica: bool) -> &'static str {
    if replica { "memory:secondary" } else { "memory:primary" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "memory:logkeeper"@,
))]
pub(crate) fn memory_log_registers() -> &'static str {
    "memory:logkeeper"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == memory_log_key(replica),
))]
pub(crate) fn memory_log_keys(replica: bool) -> &'static str {
    if replica { "memory:log-secondary" } else { "memory:log-primary" }
}
