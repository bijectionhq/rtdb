#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/plan/contract.rs"]
pub mod contract;
pub mod plan {
    pub use crate::contract;
    pub use crate::contract::{Next, Plan};
}

#[path = "../../../rust/crates/log/src/unread/accounting.rs"]
mod accounting;
#[path = "../../../rust/crates/log/src/unread/asked.rs"]
mod asked;
#[path = "../../../rust/crates/log/src/unread/descent.rs"]
mod descent;
#[path = "../../../rust/crates/log/src/ended/drop_read.rs"]
mod drop_read;
#[path = "../../../rust/crates/log/src/unread/walk.rs"]
mod walk;
#[path = "../../../rust/crates/log/src/unread/extent_read.rs"]
mod extent_read;

pub mod ended { pub use crate::drop_read::EndKind; }

mod laws;

fn main() {}
