#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/changes/replaced.rs"]
mod replaced;

extern crate self as rtdb_typed_model;
pub mod changes {
    pub use crate::replaced::PutOrigin;
}

#[path = "../../../rust/crates/adapter-feeds/src/feeds/row_commit.rs"]
mod row_commit;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/row_change.rs"]
mod row_change;

mod laws;

fn main() {}
