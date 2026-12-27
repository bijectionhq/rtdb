#![feature(proc_macro_hygiene)]

extern crate self as rtdb_store;

use vstd::prelude::*;

#[path = "../../../rust/crates/store/src/register/write_discipline.rs"]
pub mod write_discipline;
pub use write_discipline::WriteDiscipline;
#[path = "../../../rust/crates/store/src/register/family.rs"]
pub mod family;
#[path = "../../../rust/crates/log/src/database_scope/destruction_family.rs"]
mod destruction_family;
use destruction_family::keeper_destruction_family;
#[path = "../../../rust/crates/cell-records/src/records/control_family.rs"]
pub mod control_family;

pub mod register {
    pub use crate::{family::*, write_discipline::WriteDiscipline};
}

verus! {

// The owner that `records.rs` declares with a macro. No contract speaks of it.
pub exec const OWNER: family::Owner
    ensures OWNER.word() == "rtdb-cell"@
{
    family::Owner::__from_macro_segment("rtdb-cell")
}

}

mod laws;

fn main() {}
