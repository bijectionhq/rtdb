#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/session/src/connection/attached_connection/placement_step.rs"]
mod placement_step;
/// What a prepared statement carries and no checked function inspects.
mod carried {
    use vstd::prelude::*;

    verus! {
    pub struct RowUse(pub Vec<u8>);
    pub struct Schema(pub Vec<u8>);
    }
}
use carried::{RowUse, Schema};
#[path = "../../../rust/crates/session/src/statement/prepared_result.rs"]
mod prepared_result;
#[path = "../../../rust/crates/session/src/statement/rebind_step.rs"]
mod rebind_step;
#[path = "../../../rust/crates/session/src/statement_read/arrow_step.rs"]
mod arrow_step;
#[path = "../../../rust/crates/session/src/connection/control/show_step.rs"]
mod show_step;
#[path = "../../../rust/crates/session/src/connection/control_kind/columns_step.rs"]
mod columns_step;

mod laws;

fn main() {}
