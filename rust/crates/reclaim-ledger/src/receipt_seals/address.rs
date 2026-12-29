//! A restore opening binds a database and physical slot before it can answer a logical version.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Lsn;
use rtdb_frame_evidence::frame_header::RestoredControlFields;
use rtdb_storage_encoding::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: restore_order = RTDB.System.OrderedRestore.publicationSlot
pub open spec fn publication_slot_spec(target: u128, owner: u128, slot: u64) -> Option<u64> {
    if target == owner { Some(slot) } else { None }
}

}

/// Only the owner of the signed record can reserve its physical slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == publication_slot_spec(target, owner, fields.marker_position.0),
    out matches Some(at) ==> target == owner && at == fields.marker_position.0,
))]
pub(super) fn publication_slot(target: u128, owner: u128, fields: &RestoredControlFields) -> Option<u64> {
    if target != owner { return None; }
    Some(fields.marker_position.0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_database && fields.marker_position == at),
))]
pub(super) fn at_position(same_database: bool, at: Lsn, fields: &RestoredControlFields) -> bool {
    same_database && fields.marker_position.0 == at.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> fields.marker_version == version,
))]
pub(super) fn at_version(version: Version, fields: &RestoredControlFields) -> bool {
    fields.marker_version.0 == version.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> length <= u32::MAX,
        out matches Some(n) ==> n as int == length as int,
))]
pub(super) fn opening_length(length: usize) -> Option<u32> {
    if length as u64 > u32::MAX as u64 { None } else { Some(length as u32) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_slot_version_and_database_are_independent_requirements() {
        let fields = RestoredControlFields {
            marker_position: Lsn(27),
            marker_version: Version(11),
            cap_position: Version(4),
            cap_time_micros: Some(50),
            previous_marker: Some(Version(7)),
            restore_time_micros: Some(75),
        };
        assert!(at_position(true, Lsn(27), &fields));
        let owner = (1_u128 << 100) | 9;
        assert_eq!(publication_slot(owner, owner, &fields), Some(27));
        assert_eq!(publication_slot(9, owner, &fields), None);
        assert!(!at_position(false, Lsn(27), &fields));
        assert!(!at_position(true, Lsn(11), &fields));
        assert!(at_version(Version(11), &fields));
        assert!(!at_version(Version(27), &fields));
        assert!(!at_version(Version(7), &fields));
        assert!(!at_version(Version(4), &fields));
    }
}
