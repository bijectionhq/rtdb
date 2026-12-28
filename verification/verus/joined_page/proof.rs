#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;

#[path = "../../../rust/crates/typed-model/src/query/join_mode.rs"]
pub mod join_mode;
pub mod query {
    pub use crate::join_mode;
    pub(crate) mod equijoin {
        pub(crate) use crate::join_mode::Mode;
        pub(crate) use crate::join_mode::left_alone;
        pub(crate) use crate::join_mode::shows_right;
    }
}
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/joined_page.rs"]
pub mod joined_page;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/joined_buckets.rs"]
pub mod joined_buckets;

mod laws;

fn main() {}
