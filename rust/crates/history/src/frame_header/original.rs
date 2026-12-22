//! A receipt can acknowledge its original frame only on its own database's
//! version line. A successful retry still names the earlier occurrence.

#![allow(unexpected_cfgs)]

use rtdb_value::coord::Cut;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Return the physical slot of a fresh receipt on this database and offset.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(at) ==>
        !request_only && basis.database.0 == database && at + offset == basis.version.0 as int,
    out.is_some() == (!request_only && basis.database.0 == database
        && 0 <= basis.version.0 - offset <= u64::MAX),
))]
pub fn original_position(database: [u8; 16], offset: i64, basis: Cut, request_only: bool) -> Option<u64> {
    if request_only || basis.database_id() != database { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(basis.database.0 =~= database); }
    super::version_line::position(basis.position(), offset)
}

#[test]
fn fresh_position_is_exact_across_the_signed_offset_range() {
    let db = [1; 16];
    let basis = Cut::new(db, 3);
    assert_eq!(original_position(db, 2, basis, false), Some(1));
    assert_eq!(original_position(db, -2, basis, false), Some(5));
    assert_eq!(original_position(db, i64::MIN, basis, false), Some(3 + (1 << 63)));
    assert_eq!(original_position(db, 4, basis, false), None);
    assert_eq!(original_position(db, -1, Cut::new(db, u64::MAX), false), None);
    assert_eq!(original_position(db, 2, basis, true), None);
    assert_eq!(original_position([2; 16], 2, basis, false), None);
}
