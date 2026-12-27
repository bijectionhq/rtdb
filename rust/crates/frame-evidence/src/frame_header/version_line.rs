#![allow(unexpected_cfgs)]

//! The partial translation between physical positions and versions.
//! The inverse must handle i64::MIN without negating it at signed width.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// The log position of the frame at `version` (Lean `FrameAddress.position`; link area `frame_address`).
    // lean-link: frame_address = RTDB.Log.FrameAddress.position
    pub open spec fn located(version: u64, offset: i64) -> Option<int> {
        if 0 <= (version as int) - (offset as int) && (version as int) - (offset as int) <= u64::MAX {
            Some((version as int) - (offset as int))
        } else {
            None
        }
    }

    /// Whether a publication's cut lies below it at the version it names (Lean `FrameAddress.earlierCut`).
    // lean-link: frame_address = RTDB.Log.FrameAddress.earlierCut
    pub open spec fn names_earlier(publication: u64, through: u64, frontier: u64, offset: i64) -> Option<bool> {
        if publication <= through { Some(false) }
        else if 0 <= (through as int) + (offset as int) && (through as int) + (offset as int) <= u64::MAX {
            Some((through as int) + (offset as int) == frontier as int)
        }
        else { None }
    }
}

/// The version of the frame at log position `at` (Lean `StreamBasis.version` at a supported Home basis; link area
/// `version_line`, `link_version`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if 0 <= (at as int) + (offset as int) && (at as int) + (offset as int) <= u64::MAX {
        Some(((at as int) + (offset as int)) as u64)
    } else {
        None
    }),
))]
// lean-link: version_line = RTDB.StreamBasis.version
pub(super) fn version(at: u64, offset: i64) -> Option<u64> {
    at.checked_add_signed(offset)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (0 <= version - offset <= u64::MAX),
        out matches Some(at) ==> at + offset == version as int,
        out is None <==> located(version, offset) is None,
        out matches Some(at) ==> located(version, offset) == Some(at as int),
))]
pub(super) fn position(version: u64, offset: i64) -> Option<u64> {
    let at = (version as i128) - (offset as i128);
    if at < 0 || at > u64::MAX as i128 { None } else { Some(at as u64) }
}

/// A predecessor fixes a one-stream alignment only at a representable nonnegative offset (Lean `StreamBasis.alignedAt`;
/// link area `version_line`, `link_alignment`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if at <= version && version - at <= i64::MAX { Some((version - at) as i64) } else { None }),
))]
// lean-link: version_line = RTDB.StreamBasis.alignedAt
pub(crate) fn alignment(at: u64, version: u64) -> Option<i64> {
    let offset = version.checked_sub(at)?;
    if offset > i64::MAX as u64 { None } else { Some(offset as i64) }
}

/// Check the physical cut before converting its version. A malformed position
/// is a mismatch even if the offset would also take it out of range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Some(true)) == (through < publication && through + offset == frontier as int),
        out.is_none() == (through < publication && (through + offset < 0 || through + offset > u64::MAX)),
        out == names_earlier(publication, through, frontier, offset),
))]
pub(super) fn earlier_cut(publication: u64, through: u64, frontier: u64, offset: i64) -> Option<bool> {
    if through >= publication {
        return Some(false);
    }
    Some(version(through, offset)? == frontier)
}
