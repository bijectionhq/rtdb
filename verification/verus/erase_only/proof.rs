#![feature(proc_macro_hygiene)]

use vstd::prelude::*;

/// The declarations `erase_only.rs` reads. Its matches name an erase and an adding condition alone, and everything else
/// falls to one arm, so they compile against these and the crate's.
verus! {
pub enum Mutation { Erase(u64), Other(u64) }
pub enum Condition { Adds(u64), Other(u64) }
pub struct Alternative { pub condition: Condition, pub on_false: Vec<Mutation> }
}

#[path = "../../../rust/crates/typed/src/submit/erase_only.rs"]
pub mod erase_only;

fn main() {}
