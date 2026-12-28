#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;

#[path = "../../../rust/crates/typed-model/src/read/reader_reach.rs"]
pub(crate) mod reader_reach;
mod read {
    pub(crate) use crate::reader_reach;
}

#[path = "../../../rust/crates/query/src/sections/read/read_w42_step.rs"]
mod read_w42_step;

use reader_reach::ScopeReach;
use vstd::prelude::*;

verus! {
/// A recorded read skips its sections at exactly the scope that must filter every row.
/// The cut used to answer it is the one the caller recorded.
fn replay_obeys_scope(scope: ScopeReach, cut: u64) {
    let (filtered, clear) = read_w42_step::access_flags(scope);
    let replay = read_w42_step::empty_replay(Some(cut), scope);
    assert(filtered == !clear);
    assert(filtered == (scope is Nothing));
    assert(replay == if filtered { Some(cut) } else { None });
}
}

fn main() {}
