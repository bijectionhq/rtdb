#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

/// The operators that `term.rs` matches. Its exhaustive matches compile against this declaration and the crate's.
pub mod filter {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub enum Compare { Eq, Ne, Lt, Le, Gt, Ge }
    }
}

#[path = "../../../rust/crates/typed-model/src/seek/term.rs"]
pub mod term;

fn main() {}
