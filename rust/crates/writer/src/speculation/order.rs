//! Placement on the speculative transaction line.

#![allow(unexpected_cfgs)]

use rtdb_value::coord::{TimedCut, Version};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Both fresh decisions and rebound decisions must use the issued position.
/// Rebinding can supply an already materialized conflict footprint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if cut.basis.version == issued && (footprint.is_none() || footprint == Some(issued.0)) {
        Some(issued.0)
    } else { None },
))]
pub(crate) fn candidate_position(cut: TimedCut, issued: Version, footprint: Option<u64>) -> Option<u64> {
    let position = cut.basis.position();
    if position != issued.0 { return None; }
    if let Some(at) = footprint {
        if at != position { return None; }
    }
    Some(position)
}

#[test]
fn materialized_footprints_must_move_with_the_issued_version() {
    let cut = TimedCut { basis: rtdb_value::coord::Cut::new([9; 16], 5), system_time: rtdb_value::timestamp::Timestamp(1) };
    assert_eq!(candidate_position(cut, Version(5), None), Some(5));
    assert_eq!(candidate_position(cut, Version(5), Some(5)), Some(5));
    assert_eq!(candidate_position(cut, Version(5), Some(4)), None);
    assert_eq!(candidate_position(cut, Version(4), Some(4)), None);
}
