#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;
extern crate self as rtdb_value;

use std::cmp::Ordering;
use vstd::prelude::*;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

/// The wire codec and the row matcher exhaust the same six variants as the production filter.
pub mod filter {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub enum Compare { Eq, Ne, Lt, Le, Gt, Ge }
    }
}

#[path = "../../../rust/crates/typed-model/src/filter/term.rs"]
pub mod term;

#[path = "../../../rust/crates/adapter-api/src/typed/comparison_step.rs"]
mod comparison_step;

verus! {
/// Transmitting a comparison preserves its truth for every ordering of the operands.
fn wire_comparison(op: filter::Compare, ordering: Ordering) -> (out: Option<bool>)
    ensures out == Some(term::admits(op, ordering)),
{
    let tag = comparison_step::tag(op);
    match comparison_step::operator(tag) {
        Some(decoded) => Some(term::holds(decoded, ordering)),
        None => None,
    }
}
}

fn main() {}
