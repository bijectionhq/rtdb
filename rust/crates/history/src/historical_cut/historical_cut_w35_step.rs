//! What a receipt may stand on: the place of a birth, the form of a restore marker, and the frame that was asked for.
//!
//! `verification/verus/w35_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The first frame of a birth batch, which has no other.
pub(super) open spec fn alone(birth_batch: bool, index: u64) -> bool { birth_batch && index == 0 }

/// A frame whose version is the one that was asked for. Nothing was committed at version zero.
pub(super) open spec fn has_version(asked: u64, version: u64) -> bool { version == asked && version != 0 }

pub(super) open spec fn has_position(asked: u64, at: u64) -> bool { at == asked }

/// A restore marker that was issued here opens the segment that succeeds the restored one.
pub(super) open spec fn issued(restore: bool, alone: bool, asked: u64, at: u64) -> bool {
    restore && alone && has_position(asked, at)
}

/// A restore marker has no time of its own and stands in the stream of Home.
pub(super) open spec fn bare(untimed: bool, home: bool) -> bool { untimed && home }

}

/// Whether a frame is all that the birth batch of its segment holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == alone(birth_batch, index)))]
pub(super) fn stands_alone(birth_batch: bool, index: u64) -> bool {
    birth_batch && index == 0
}

/// Whether a genesis frame stands alone and bears the database that its segment names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!alone || !same_database || unnamed)))]
pub(super) fn genesis_is_bound(alone: bool, same_database: bool, unnamed: bool) -> bool {
    alone && same_database && !unnamed
}

/// Whether the birth of a new database opens a created segment, at the origin and under a real writer epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (created && writer_epoch > 0 && at_origin)))]
pub(super) fn created_is_placed(created: bool, writer_epoch: u64, at_origin: bool) -> bool {
    created && writer_epoch != 0 && at_origin
}

/// Whether a fork comes from a named database that is not its own. `source_is_own` is none where the fork has no point.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!unnamed_parent && !parent_is_own && source_is_own != Some(true)),
))]
pub(super) fn leaves_parent(unnamed_parent: bool, parent_is_own: bool, source_is_own: Option<bool>) -> bool {
    let from_own = match source_is_own {
        Some(own) => own,
        None => false,
    };
    !unnamed_parent && !parent_is_own && !from_own
}

/// Whether a continuing frame has the form of what it commits to. Only a restore marker is bound to one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (restore ==> bare(untimed, home))))]
pub(super) fn marker_is_formed(restore: bool, untimed: bool, home: bool) -> bool {
    !restore || (untimed && home)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == has_version(asked, version)))]
pub(super) fn version_is_asked(asked: u64, version: u64) -> bool {
    asked > 0 && version == asked
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == has_position(asked, at)))]
pub(super) fn position_is_asked(asked: u64, at: u64) -> bool {
    at == asked
}

/// Whether a frame is the restore marker that was issued at the position asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == issued(restore, alone, asked, at)))]
pub(super) fn restore_is_asked(restore: bool, alone: bool, asked: u64, at: u64) -> bool {
    restore && alone && at == asked
}
