//! S3 mount admission, upload lifetime, conditional write tag and retirement selector.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Missing {
    Bucket,
    Region,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> !empty_bucket && !empty_region,
        out == Err(Missing::Bucket) <==> empty_bucket,
        out == Err(Missing::Region) <==> !empty_bucket && empty_region,
))]
pub(super) fn check_location(empty_bucket: bool, empty_region: bool) -> Result<(), Missing> {
    if empty_bucket {
        Err(Missing::Bucket)
    } else if empty_region {
        Err(Missing::Region)
    } else {
        Ok(())
    }
}

pub(super) enum LockPolicy {
    NotConfigured,
    Disabled,
    Refuse,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NotConfigured <==> enabled is None,
        out is Disabled <==> enabled == Some(false),
        out is Refuse <==> enabled == Some(true),
))]
pub(super) fn lock_policy(enabled: Option<bool>) -> LockPolicy {
    match enabled {
        None => LockPolicy::NotConfigured,
        Some(false) => LockPolicy::Disabled,
        Some(true) => LockPolicy::Refuse,
    }
}

/// The conditions that one part of a lifecycle rule puts on an object: its key's prefix, tags and size limits.
pub(super) struct Selection<'a> {
    pub(super) prefix: Option<&'a [u8]>,
    pub(super) tagged: bool,
    pub(super) larger: bool,
    pub(super) smaller: bool,
}

/// A rule's filter, with the conditions of its `And` when it has one.
pub(super) struct FilterScope<'a> {
    pub(super) own: Selection<'a>,
    pub(super) both: Option<Selection<'a>>,
}

/// The objects that a lifecycle rule names, by its deprecated prefix and by its filter.
pub(super) struct RuleScope<'a> {
    pub(super) legacy: Option<&'a [u8]>,
    pub(super) filter: Option<FilterScope<'a>>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn leads(prefix: Option<&[u8]>, keys: Seq<u8>) -> bool {
    match prefix {
        Some(stated) => stated@.len() <= keys.len() && keys.take(stated@.len() as int) == stated@,
        None => true,
    }
}

pub(super) open spec fn unconditional(part: Selection<'_>, keys: Seq<u8>) -> bool {
    !part.tagged && !part.larger && !part.smaller && leads(part.prefix, keys)
}

pub(super) open spec fn covers(scope: RuleScope<'_>, keys: Seq<u8>) -> bool {
    leads(scope.legacy, keys) && match scope.filter {
        None => true,
        Some(filter) => unconditional(filter.own, keys) && match filter.both {
            None => true,
            Some(both) => filter.own.prefix is None && unconditional(both, keys),
        },
    }
}

pub(super) open spec fn shortest(held: i32, enabled: bool, covering: bool, days: Option<i32>) -> i32 {
    match days {
        Some(n) => if enabled && covering && n > 0 && (held == 0 || n < held) { n } else { held },
        None => held,
    }
}

pub(super) open spec fn seconds(days: i32) -> int {
    days * 86_400
}

pub(super) open spec fn opaque(byte: u8) -> bool {
    33 <= byte <= 126 && byte != 34 && byte != 44
}

pub(super) open spec fn single_tag(tag: Seq<u8>) -> bool {
    tag.len() >= 3 && tag[0] == 34 && tag[tag.len() - 1] == 34
        && (forall|i: int| 1 <= i < tag.len() - 1 ==> opaque(#[trigger] tag[i]))
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> https && host && !username && !password && !query && !fragment,
))]
pub(super) fn valid_endpoint(
    https: bool, host: bool, username: bool, password: bool, query: bool, fragment: bool,
) -> bool {
    https && host && !(username || password || query || fragment)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> configured || custom_endpoint,
))]
pub(super) fn path_style(configured: bool, custom_endpoint: bool) -> bool {
    configured || custom_endpoint
}

/// A suspended bucket can replace the null slot between inventory and delete.
#[allow(clippy::indexing_slicing, reason = "The exact length guard covers all four bytes.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> version@.len() == 4 && version@[0] == 110 && version@[1] == 117
        && version@[2] == 108 && version@[3] == 108,
))]
pub(super) fn is_null_version(version: &[u8]) -> bool {
    version.len() == 4 && version[0] == b'n' && version[1] == b'u'
        && version[2] == b'l' && version[3] == b'l'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> leads(prefix, keys@),
))]
fn prefix_leads(prefix: Option<&[u8]>, keys: &[u8]) -> bool {
    let Some(stated) = prefix else { return true; };
    let found = keys.starts_with(stated);
    #[cfg(verus_keep_ghost)]
    proof! {
        if found { assert(keys@.take(stated@.len() as int) =~= stated@); }
    }
    found
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> unconditional(*part, keys@),
))]
fn selects_all(part: &Selection<'_>, keys: &[u8]) -> bool {
    !part.tagged && !part.larger && !part.smaller && prefix_leads(part.prefix, keys)
}

/// Whether the rule reaches every object whose key starts with `keys`, whatever its tags and size.
/// S3 allows no prefix beside an `And`, so a filter that states both covers nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> covers(*scope, keys@),
))]
pub(super) fn rule_covers(scope: &RuleScope<'_>, keys: &[u8]) -> bool {
    if !prefix_leads(scope.legacy, keys) { return false; }
    match &scope.filter {
        None => true,
        Some(filter) => selects_all(&filter.own, keys) && match &filter.both {
            None => true,
            Some(both) => filter.own.prefix.is_none() && selects_all(both, keys),
        },
    }
}

/// Zero is the empty fold. Only an enabled rule covering RTDB's prefix with a tighter positive bound replaces it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires held >= 0,
    ensures
        out == shortest(held, enabled, covering, days),
        out >= 0,
        held > 0 ==> 0 < out <= held,
))]
pub(super) fn abort_days(held: i32, enabled: bool, covering: bool, days: Option<i32>) -> i32 {
    match days {
        Some(n) if enabled && covering && n > 0 && (held == 0 || n < held) => n,
        Some(_) | None => held,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> days > 0,
        out matches Some(age) ==> age as int == seconds(days) && age > 0,
))]
pub(super) fn abort_seconds(days: i32) -> Option<u64> {
    if days <= 0 { return None; }
    Some(days as u64 * 86_400)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> opaque(byte),
))]
fn tag_byte(byte: u8) -> bool {
    byte >= b'!' && byte <= b'~' && byte != b',' && byte != b'"'
}

#[allow(clippy::indexing_slicing, reason = "The minimum length and loop guard bound all indices.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> single_tag(tag@),
))]
pub(super) fn strong_etag(tag: &[u8]) -> bool {
    if tag.len() < 3 { return false; }
    let last = tag.len() - 1;
    if tag[0] != b'"' || tag[last] != b'"' { return false; }
    let mut i = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            tag@.len() >= 3,
            last + 1 == tag@.len(),
            tag@[0] == 34, tag@[last as int] == 34,
            1 <= i <= last,
            forall|j: int| 1 <= j < i ==> opaque(#[trigger] tag@[j]),
        decreases last - i,
    ))]
    while i < last {
        if !tag_byte(tag[i]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!opaque(tag@[i as int])); }
            return false;
        }
        i += 1;
    }
    true
}

/// Only an explicit unversioned observation permits current-only reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Ok(false) <==> observed == Some(false),
        out == Ok(true) <==> observed == Some(true),
        out is Err <==> observed is None,
))]
pub(super) fn version_history(observed: Option<bool>) -> Result<bool, ()> {
    match observed {
        Some(enabled) => Ok(enabled),
        None => Err(()),
    }
}
