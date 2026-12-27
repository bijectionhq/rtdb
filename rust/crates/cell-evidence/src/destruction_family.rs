//! The one register declaration used by both the operator and the release reader.

#![allow(unexpected_cfgs)]

use rtdb_register_schema::register::{GrantClass, RegisterFamily, WriteDiscipline};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::EVIDENCE_OWNER as OWNER;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
const OWNER: rtdb_register_schema::register::Owner = rtdb_register_schema::register_owner!();

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.class() is CellAdmin, out.discipline() is CreateOnly, out.holder().word() == "rtdb-cell-evidence"@,
    out.name() == "destroyed-keeper-store"@, out.version() == 1,
))]
pub const fn keeper_destruction_family() -> RegisterFamily {
    RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::CreateOnly, OWNER, "destroyed-keeper-store", 1)
}
