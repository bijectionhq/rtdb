#![feature(proc_macro_hygiene)]

use vstd::prelude::*;

/// The declarations `seat_grant.rs` reads. It copies the three and looks into none, so it compiles against these and the
/// crate's.
verus! {
#[derive(Clone, Copy)]
pub struct Db(pub u128);
#[derive(Clone, Copy)]
pub struct TerminalCut { pub position: u64, pub time_micros: Option<i64> }
#[derive(Clone, Copy)]
pub struct ScopeRef { pub database_id: Db, pub writer_epoch: u64 }
}

#[path = "../../../rust/crates/writer/src/pipeline/grant/scope_step.rs"]
mod scope_step;
#[path = "../../../rust/crates/writer/src/pipeline/grant/seat_grant.rs"]
mod seat_grant;

mod laws;

fn main() {}
