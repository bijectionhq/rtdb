#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_typed_model;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }
#[path = "../../../rust/crates/storage-encoding/src/rows.rs"]
pub mod rows;

#[path = "../../../rust/crates/typed-model/src/planning/join_runs.rs"]
pub mod join_runs;
pub mod planning { pub use crate::join_runs; }
#[path = "../../../rust/crates/typed-model/src/query/join_mode.rs"]
pub mod join_mode;
#[path = "../../../rust/crates/typed-model/src/operators/query/join_frontier.rs"]
mod join_frontier;

mod laws;

pub(crate) mod query {
    pub(crate) use crate::join_mode;
    pub(crate) mod equijoin {
        pub(crate) use crate::join_mode::Mode;
        pub(crate) use crate::join_mode::left_alone;
    }
}

fn main() {}
