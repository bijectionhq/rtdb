#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/query/join_mode.rs"]
pub mod join_mode;
pub mod query { pub use crate::join_mode; }
#[path = "../../../rust/crates/typed/src/maintained/joined_page.rs"]
pub mod joined_page;
#[path = "../../../rust/crates/typed/src/maintained/joined_buckets.rs"]
pub mod joined_buckets;

mod laws;

fn main() {}
