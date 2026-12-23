#![feature(proc_macro_hygiene)]

/// `Kind` with an equality that is equality of its values, as its derived one is.
mod carried {
    use vstd::prelude::*;

    verus! {
    #[derive(PartialEq, Eq, Structural)]
    pub struct Kind(pub u64);
    }
}
pub mod error { pub use crate::carried::Kind; }

#[path = "../../../rust/crates/value/src/error/code.rs"]
mod code;

mod laws;

fn main() {}
