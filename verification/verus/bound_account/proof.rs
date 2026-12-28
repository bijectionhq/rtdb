#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/algebra/fold.rs"]
pub mod algebra_fold;
pub mod algebra { pub use crate::algebra_fold as fold; }
#[path = "../../../rust/crates/storage-encoding/src/tally.rs"]
pub mod tally;

#[path = "../../../rust/crates/typed-model/src/bound/exposure.rs"]
mod exposure;
#[path = "../../../rust/crates/typed-model/src/bound/pool.rs"]
mod pool;
#[path = "../../../rust/crates/typed-model/src/bound/account.rs"]
mod account;

mod laws;

fn main() {}
