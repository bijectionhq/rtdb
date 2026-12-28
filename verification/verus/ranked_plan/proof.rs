#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;

use vstd::prelude::*;

#[path = "../../../rust/crates/typed-model/src/request_limit.rs"]
mod request_limit;

mod read {
    use super::*;

    verus! {
    /// Why a ranking that allowed approximation was answered exactly, as `read/work.rs` names it.
    #[derive(Clone, Copy)]
    pub enum ExactFallback { ReaderScope, NoActiveRouter }
    }
}

#[path = "../../../rust/crates/typed-engine/src/operators/maintained/ranked_plan.rs"]
mod ranked_plan;

fn main() {}
