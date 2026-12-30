#![feature(proc_macro_hygiene)]

use vstd::prelude::*;

/// The declarations `seat_grant.rs` reads. It copies the scope and the fence and looks into neither, so it compiles against these and the
/// crate's.
verus! {
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Db(pub u128);
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lsn(pub u64);
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Version(pub u64);
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SuspensionFence { pub at: Lsn, pub version: Version, pub time_micros: Option<i64> }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScopeRef { pub database_id: Db, pub writer_epoch: u64 }
}

#[path = "../../../rust/crates/tx-contract/src/writer_admission/scope_step.rs"]
mod scope_step;
#[path = "../../../rust/crates/tx-contract/src/writer_admission/seat_grant.rs"]
mod seat_grant;

use self::seat_grant::WriterAdmission;
#[path = "../../../rust/crates/cell/src/cell_bridge/standing_admission/step.rs"]
mod standing_step;

mod laws;

fn main() {}
