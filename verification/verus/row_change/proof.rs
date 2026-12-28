#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/changes/src/changes/replaced.rs"]
mod replaced;

extern crate self as rtdb_typed_model;
extern crate self as rtdb_changes;
pub mod changes {
    pub use crate::replaced::PutOrigin;
}

#[path = "../../../rust/crates/adapter-feeds/src/feeds/row_commit.rs"]
mod row_commit;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/row_change.rs"]
mod row_change;

mod laws;

fn main() {}
