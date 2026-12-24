#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/page.rs"]
pub mod page;
#[path = "../../../rust/crates/value/src/page_merge.rs"]
pub mod page_merge;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/effects/src/page_read.rs"]
mod page_read;

mod laws;

fn main() {}
