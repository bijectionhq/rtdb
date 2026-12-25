//! What may follow a head that moved while a seal or a deletion of keys was prepared over it.
//!
//! `verification/verus/moved_head` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the head at `version`, last sealed at `last_seal`, is the one that a writer saw at `expected`, changed since then
/// at most in its annex.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (last_seal <= expected <= version)))]
pub(super) fn same_seal(expected: u64, last_seal: u64, version: u64) -> bool {
    last_seal <= expected && expected <= version
}

/// A head beside the one that a seal was prepared over.
#[derive(Clone, Copy)]
pub(super) struct Found {
    pub version: u64,
    pub same_pool: bool,
    /// It differs from the prepared one in the annex and the version alone.
    pub annex_only: bool,
}

/// Whether the head that refused the seal at version `prepared` differs from it only by a later annex.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (found.version > prepared && found.same_pool && found.annex_only)))]
pub(super) fn annex_moved(prepared: u64, found: Found) -> bool {
    found.version > prepared && found.same_pool && found.annex_only
}

/// Whether the seal may be prepared again over the head that was read after a refusal at version `refused`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (found.version >= refused && found.same_pool && found.annex_only && sealed_at == prepared_seal),
))]
pub(super) fn prepares_again(refused: u64, prepared_seal: u64, sealed_at: u64, found: Found) -> bool {
    sealed_at == prepared_seal && found.version >= refused && found.same_pool && found.annex_only
}

/// The head over which a deletion of keys was authorized, as it stands before the next delete.
pub(super) enum Authority {
    Stands,
    /// The segment or the version moved on. Another writer may need the keys.
    Gone,
    /// The same head has another annex. What it holds is judged again.
    Changed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stands <==> !lost && same_version && same_segment && same_object,
        out is Gone <==> lost || !same_version || !same_segment,
))]
pub(super) fn authority(lost: bool, same_version: bool, same_segment: bool, same_object: bool) -> Authority {
    if lost || !same_version || !same_segment {
        Authority::Gone
    } else if !same_object {
        Authority::Changed
    } else {
        Authority::Stands
    }
}

/// What one pass over the listed keys of a database leaves.
#[derive(Clone, Copy)]
pub(super) struct Pass {
    /// Both regions answered for the keys of the page.
    pub both_regions: bool,
    /// A key was seen that is not gone in both regions.
    pub key_seen: bool,
    /// More keys follow the page.
    pub follows: bool,
}

pub(super) enum Swept {
    /// No key is left in either region.
    Done,
    /// The page was the last one and had keys. One more look tells whether they are gone.
    Look,
    /// Keys are left, or nobody can tell.
    Left,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Done <==> pass.both_regions && !pass.key_seen && !pass.follows,
        out is Look <==> pass.both_regions && pass.key_seen && !pass.follows,
))]
pub(super) fn swept(pass: Pass) -> Swept {
    if !pass.both_regions || pass.follows {
        Swept::Left
    } else if pass.key_seen {
        Swept::Look
    } else {
        Swept::Done
    }
}

/// Whether a head still selects the control that a decision was made over: the same bytes and the same record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_bytes && same_record)))]
pub(super) fn decision_stands(same_bytes: bool, same_record: bool) -> bool { same_bytes && same_record }
