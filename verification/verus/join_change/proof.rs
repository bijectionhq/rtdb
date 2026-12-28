#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;

#[path = "../../../rust/crates/typed-model/src/query/join_mode.rs"]
pub mod join_mode;
pub mod query {
    pub use crate::join_mode;
    pub(crate) mod equijoin {
        pub(crate) use crate::join_mode::Mode;
    }
}
#[path = "../../../rust/crates/typed-model/src/maintained/counts.rs"]
pub mod counts;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/join_change.rs"]
pub mod join_change;

mod laws;

pub(crate) mod maintained {
    pub(crate) use crate::counts::Refusal;
}

fn main() {}
