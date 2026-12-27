#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;

#[path = "../../../rust/crates/typed-model/src/query/join_mode.rs"]
pub mod join_mode;
#[path = "../../../rust/crates/typed-model/src/operators/query/pair_page.rs"]
pub mod pair_page;

mod laws;

pub(crate) mod query {
    pub(crate) use crate::join_mode;
    pub(crate) mod equijoin {
        pub(crate) use crate::join_mode::Mode;
        pub(crate) use crate::join_mode::left_alone;
        pub(crate) use crate::join_mode::shows_right;
    }
}

fn main() {}
