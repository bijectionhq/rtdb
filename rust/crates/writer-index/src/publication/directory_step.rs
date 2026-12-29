//! Pure Verus-verified part-name bounds, release-slot framing, memory budgeting,
//! balance accounting, and refusal classification decisions for
//! `writer/src/publication/directory.rs`.
//!
//! `verification/verus/w12_aigabw_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure discriminator of `StagingDisposition` for refusal mapping.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DispositionTag {
    Abandoned,
    Erased,
    Restored,
    Lapsed,
}

/// Whether a staged part name is non-empty and within `max_len` (`MAX_KEY_BYTES`).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (len > 0usize && len <= max_len),
))]
pub fn part_name_len_valid(len: usize, max_len: usize) -> bool {
    len > 0 && len <= max_len
}

/// Maps a release slot (`Abandon` vs `Discard`) to its leading ledger prefix byte (`0` vs `1`).
#[cfg_attr(verus_keep_ghost, verus_spec(tag =>
    ensures
        tag == if is_abandon { 0u8 } else { 1u8 },
))]
pub fn release_slot_prefix_tag(is_abandon: bool) -> u8 {
    if is_abandon { 0 } else { 1 }
}

/// Number of manifest-digest bytes between the release prefix and inverted position in a slot key.
#[cfg_attr(verus_keep_ghost, verus_spec(bytes =>
    ensures
        bytes == if is_abandon { 0usize } else { digest_bytes },
))]
pub fn release_slot_named_bytes(is_abandon: bool, digest_bytes: usize) -> usize {
    if is_abandon { 0 } else { digest_bytes }
}

/// Exclusive scan upper-bound length for `release_for` (`prefix_len + named_bytes + 9`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> (prefix_len as int + named_bytes as int + 9int > usize::MAX as int),
        out matches Some(n) ==> (n as int == prefix_len as int + named_bytes as int + 9int),
))]
pub fn release_scan_end_len(prefix_len: usize, named_bytes: usize) -> Option<usize> {
    match prefix_len.checked_add(named_bytes) {
        Some(base) => base.checked_add(9),
        None => None,
    }
}

/// Whether a release disposition is filed under the caller-abandoned slot (without manifest digest).
#[cfg_attr(verus_keep_ghost, verus_spec(abandon =>
    ensures
        abandon == is_abandoned,
))]
pub fn release_disposition_is_abandon(is_abandoned: bool) -> bool {
    is_abandoned
}

/// Exact byte capacity of a release-retirement secondary index key (`9 + primary_len`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> (9int + primary_len as int > usize::MAX as int),
        out matches Some(n) ==> (n as int == 9int + primary_len as int),
))]
pub fn release_retirement_key_len(primary_len: usize) -> Option<usize> {
    primary_len.checked_add(9)
}

/// Whether `retire_releases_before` has a positive batch limit (`limit > 0`).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (limit > 0usize),
))]
pub fn retirement_limit_positive(limit: usize) -> bool {
    limit > 0
}

/// Accumulates total staged part body bytes during `prepare_publish` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> (used as int + part_bytes as int > usize::MAX as int),
        out matches Some(n) ==> (n as int == used as int + part_bytes as int),
))]
pub fn publish_body_bytes_step(used: usize, part_bytes: usize) -> Option<usize> {
    used.checked_add(part_bytes)
}

/// Memory reservation bytes required to open and assemble staged bodies (`total_body_bytes * 4`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> (total_body_bytes as int * 4int > usize::MAX as int),
        out matches Some(n) ==> (n as int == total_body_bytes as int * 4int),
))]
pub fn publish_memory_reserve_bytes(total_body_bytes: usize) -> Option<usize> {
    total_body_bytes.checked_mul(4)
}

/// Accumulates total released bytes across publications settled by restore without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> (total as int + released as int > u64::MAX as int),
        out matches Some(n) ==> (n as int == total as int + released as int),
))]
pub fn restore_released_step(total: u64, released: u64) -> Option<u64> {
    total.checked_add(released)
}

/// Whether the total bytes accounted by a restore settlement equal the held staging balance.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (released_total == charged_bytes),
))]
pub fn restore_balance_matches(released_total: u64, charged_bytes: u64) -> bool {
    released_total == charged_bytes
}

/// Whether a release-retirement secondary key carries the 9-byte tag+position header before its primary key.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (index_key_len >= 9usize),
))]
pub fn retirement_primary_offset_valid(index_key_len: usize) -> bool {
    index_key_len >= 9
}

/// Whether a release fact records strictly positive released bytes (`released_bytes > 0`).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (released_bytes > 0u64),
))]
pub fn release_fact_nonzero(released_bytes: u64) -> bool {
    released_bytes > 0
}

/// Whether a publication has at least one staged part held in the directory (`part_count > 0`).
#[cfg_attr(verus_keep_ghost, verus_spec(held =>
    ensures
        held == (part_count > 0usize),
))]
pub fn directory_holds_parts(part_count: usize) -> bool {
    part_count > 0
}

/// Maps a release disposition tag to its stable refusal ordinal (`0..=3`).
#[cfg_attr(verus_keep_ghost, verus_spec(ord =>
    ensures
        ord == 0u8 <==> tag is Abandoned,
        ord == 1u8 <==> tag is Erased,
        ord == 2u8 <==> tag is Restored,
        ord == 3u8 <==> tag is Lapsed,
        ord <= 3u8,
))]
pub fn release_disposition_ordinal(tag: DispositionTag) -> u8 {
    match tag {
        DispositionTag::Abandoned => 0,
        DispositionTag::Erased => 1,
        DispositionTag::Restored => 2,
        DispositionTag::Lapsed => 3,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn release_ordinals_distinguish_every_disposition() {
        use DispositionTag::{Abandoned, Erased, Lapsed, Restored};
        let tags = [Abandoned, Erased, Restored, Lapsed];
        assert_eq!(tags.map(release_disposition_ordinal), [0, 1, 2, 3]);
        for left in tags {
            for right in tags {
                assert_eq!(left == right, release_disposition_ordinal(left) == release_disposition_ordinal(right));
            }
        }
    }
}
