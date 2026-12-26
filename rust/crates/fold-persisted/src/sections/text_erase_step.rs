//! Text erase coverage, projection and mandatory wire fields.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn encoded_revision(revision: u32) -> Option<u32> { Some(revision) }

pub open spec fn accepts(wire: Option<u32>, revision: u32) -> bool {
    wire == Some(revision)
}

pub open spec fn retains(leaves: bool) -> bool { !leaves }

pub open spec fn named(labels: Option<usize>) -> bool { labels is Some }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (0 < version && clock < i64::MAX),
))]
pub(crate) fn valid_cut(version: u64, clock: i64) -> bool {
    version != 0 && clock != i64::MAX
}

/// A source transition can be the only evidence at a place, but the place must still be listed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (labels matches Some(n) && (n > 0 || source)),
))]
pub(crate) fn valid_place(labels: Option<usize>, source: bool) -> bool {
    match labels { None => false, Some(n) => source || n != 0 }
}

/// Published samples are closed intervals strictly before the applying version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (0 < count && from <= through < version),
))]
pub(crate) fn valid_sample(count: i128, from: u64, through: u64, version: u64) -> bool {
    count > 0 && from <= through && through < version
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> width == 32))]
pub(crate) fn valid_term(width: usize) -> bool {
    width == 32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0),
))]
pub(crate) fn has_sources(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> named(labels),
))]
pub(crate) fn covers_section(labels: Option<usize>) -> bool {
    labels.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (membership == Some(true)),
))]
pub(crate) fn covers_place(membership: Option<bool>) -> bool {
    matches!(membership, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> retains(leaves),
))]
pub(crate) fn keep_place(leaves: bool) -> bool {
    !leaves
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(database),
))]
pub(crate) fn wire_database(database: [u8; 16]) -> Option<[u8; 16]> {
    Some(database)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires version > 0,
    ensures out == (Some(version), Some(clock)),
))]
pub(crate) fn wire_cut(version: u64, clock: i64) -> (Option<u64>, Option<i64>) {
    (Some(version), Some(clock))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == encoded_revision(revision),
))]
pub(crate) fn wire_revision(revision: u32) -> Option<u32> {
    Some(revision)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> accepts(wire, revision),
))]
pub(crate) fn accept_revision(wire: Option<u32>, revision: u32) -> bool {
    match wire { Some(id) => id == revision, None => false }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn published_counts_end_strictly_before_the_erase() {
        assert!(valid_cut(1, i64::MIN));
        assert!(!valid_cut(0, 0));
        assert!(!valid_cut(u64::MAX, i64::MAX));
        assert!(valid_sample(i128::MAX, 0, 0, 1));
        assert!(valid_sample(1, 0, u64::MAX - 1, u64::MAX));
        assert!(!valid_sample(1, 0, u64::MAX, u64::MAX));
        assert!(!valid_sample(1, 2, 1, 3));
        assert!(!valid_sample(0, 1, 1, 2));
        assert!(!valid_sample(-1, 1, 1, 2));
    }

    #[test]
    fn a_source_can_supply_the_evidence_only_for_a_named_place() {
        assert!(!valid_place(None, true));
        assert!(!valid_place(Some(0), false));
        assert!(valid_place(Some(0), true));
        assert!(valid_place(Some(1), false));
        assert!(valid_place(Some(1), true));
        assert!(!valid_term(31));
        assert!(valid_term(32));
        assert!(!valid_term(33));
    }
}
