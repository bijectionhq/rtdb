//! What an erase reserves and reads for a file, and which parts of the file its replacement carries on.
//!
//! `verification/verus/w19_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `bytes`, or the most that a reservation can say.
pub(super) open spec fn capped(bytes: int) -> int { if bytes <= usize::MAX { bytes } else { usize::MAX as int } }

/// Whether the pages of the metadata object have one size.
pub(super) open spec fn one_size(parquet: bool, indexed: bool) -> bool { parquet || indexed }

/// Whether the replacement names patches.
pub(super) open spec fn patched(parquet: bool, patches: int) -> bool { !parquet && patches > 0 }

}

/// How many bytes at the head of a file of `length` tell its format.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= 6,
        out <= length,
        out == 6 || out == length,
))]
pub(super) fn format_bytes(length: u64) -> u64 {
    if length < 6 { length } else { 6 }
}

/// The bytes that `places` take in a map, each with its share of the nodes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == capped(places * 64)))]
pub(super) fn place_bytes(places: usize) -> usize {
    if places <= usize::MAX / 64 { places * 64 } else { usize::MAX }
}

/// `held`, and the bytes of a row of which an erase names `marks` versions. The row has a node of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == capped(held + 512 + marks * 64)))]
pub(super) fn with_row(held: usize, marks: usize) -> usize {
    let marked = place_bytes(marks);
    if held > usize::MAX - 512 {
        usize::MAX
    } else if marked > usize::MAX - 512 - held {
        usize::MAX
    } else {
        held + 512 + marked
    }
}

/// The bytes of what an erase names in one table: whole rows, and exact versions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == capped(rows + versions)))]
pub(super) fn named_bytes(rows: usize, versions: usize) -> usize {
    if versions <= usize::MAX - rows { rows + versions } else { usize::MAX }
}

/// Whether one replacement takes the place of a file at once: nothing of it is read from a patch, and one keyring opens its
/// data and its metadata.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> patches > 0 || !one_ring))]
pub(super) fn replaces_at_once(patches: usize, one_ring: bool) -> bool {
    patches == 0 && one_ring
}

/// Whether a page holds rows outside the bounds that its file records of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> rows == 0))]
pub(super) fn passes_bounds(rows: usize) -> bool {
    rows > 0
}

/// Whether an index section of `held` entries stays as it is, once `kept` of them outlive the erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> kept != held))]
pub(super) fn loses_none(kept: usize, held: usize) -> bool {
    kept == held
}

/// Whether the metadata object has pages of one size. Only that of an Arrow file without a run index has its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one_size(parquet, indexed)))]
pub(super) fn has_fixed_pages(parquet: bool, indexed: bool) -> bool {
    parquet || indexed
}

/// Whether the replacement names the `patches` that its data is read from. A Parquet file is whole again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> patched(parquet, patches as int)))]
pub(super) fn names_patches(parquet: bool, patches: usize) -> bool {
    !parquet && patches > 0
}

/// Only matching readback can return the descriptor for decoding under its original key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if expected@ == observed@ { Ok((key, bytes)) } else { Err(key) }),
))]
pub(super) fn readback<K, T>(key: K, expected: [u8; 32], observed: [u8; 32], bytes: T) -> Result<(K, T), K> {
    let same = expected == observed;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(expected@ =~= observed@); } }
    if same { Ok((key, bytes)) } else { Err(key) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!(erased || retracted))))]
pub(super) fn retain_entry(erased: bool, retracted: bool) -> bool {
    !erased && !retracted
}

/// Recompute statistics from the original page only if no redaction supplied replacement statistics.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (outside > 0 && !redacted),
))]
pub(super) fn refresh_original(outside: usize, redacted: bool) -> bool {
    !redacted && passes_bounds(outside)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn redaction_statistics_take_priority_over_bounds_repair() {
    assert!(!refresh_original(1, true));
    assert!(refresh_original(1, false));
    assert!(!refresh_original(0, false));
}
