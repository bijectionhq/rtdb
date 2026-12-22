#![feature(proc_macro_hygiene)]

/// The answer `kind_summary.rs` returns. Its constructors compile against this declaration and the crate's
/// (`rust/crates/format/src/held.rs` `Held`).
mod held {
    use vstd::prelude::*;

    verus! {
    pub enum Held<B> { Absent, Unbounded, Within(B, B) }
    }
}

#[path = "../../../rust/crates/format/src/kind_summary.rs"]
mod kind_summary;

mod laws;

fn main() {}
