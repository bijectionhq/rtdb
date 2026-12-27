#![feature(proc_macro_hygiene)]

use vstd::prelude::*;

verus! {
pub enum Mutation { Erase(u64), Other(u64) }
}

#[path = "../../../rust/crates/typed/src/submit/erase_only.rs"]
pub mod erase_only;

fn main() {}
