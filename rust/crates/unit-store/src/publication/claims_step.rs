//! Canonical claimant tags and the database boundary on claim keys.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Segment {
    Epoch,
    Tail,
    Rewrite,
    Erase,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn permitted(owner: Option<u128>, database: u128) -> bool {
    owner is None || owner == Some(database)
}

pub open spec fn decoded(tag: Seq<char>) -> Option<Segment> {
    if tag == "epoch"@ { Some(Segment::Epoch) }
    else if tag == "log-tail"@ { Some(Segment::Tail) }
    else if tag == "rewrite"@ { Some(Segment::Rewrite) }
    else if tag == "erase-job"@ { Some(Segment::Erase) }
    else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "epoch"@,
))]
pub(crate) fn epoch_tag() -> &'static str {
    "epoch"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "log-tail"@,
))]
pub(crate) fn tail_tag() -> &'static str {
    "log-tail"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "rewrite"@,
))]
pub(crate) fn rewrite_tag() -> &'static str {
    "rewrite"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "erase-job"@,
))]
pub(crate) fn erase_tag() -> &'static str {
    "erase-job"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "-"@,
))]
pub(crate) fn unsealed_tag() -> &'static str {
    "-"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (tag@ == expected@),
))]
pub(crate) fn same_tag(tag: &str, expected: &str) -> bool {
    tag == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == decoded(tag@),
))]
pub(crate) fn segment(tag: &str) -> Option<Segment> {
    if same_tag(tag, epoch_tag()) {
        Some(Segment::Epoch)
    } else if same_tag(tag, tail_tag()) {
        Some(Segment::Tail)
    } else if same_tag(tag, rewrite_tag()) {
        Some(Segment::Rewrite)
    } else if same_tag(tag, erase_tag()) {
        Some(Segment::Erase)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> permitted(owner, database),
))]
pub(crate) fn owner_allows(owner: Option<u128>, database: u128) -> bool {
    match owner {
        None => true,
        Some(id) => id == database,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (owner, position, expires) {
        (Some(id), Some(at), Some(end)) => Some((id, at, end)),
        (None, _, _) | (Some(_), None, _) | (Some(_), Some(_), None) => None,
    },
))]
pub(crate) fn claim_fields<T>(owner: Option<T>, position: Option<u64>, expires: Option<u64>) -> Option<(T, u64, u64)> {
    match (owner, position, expires) {
        (Some(id), Some(at), Some(end)) => Some((id, at, end)),
        (None, _, _) | (Some(_), None, _) | (Some(_), Some(_), None) => None,
    }
}
