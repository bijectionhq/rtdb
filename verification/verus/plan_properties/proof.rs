#![feature(proc_macro_hygiene)]

/// Why an exact answer was served. `properties.rs` carries the reason and never reads it.
pub mod read {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub struct ExactFallback(pub u64);
    }
}

#[path = "../../../rust/crates/typed/src/algebra/properties.rs"]
pub mod properties;

#[path = "../../../rust/crates/typed/src/algebra/evidence.rs"]
pub mod evidence;

fn main() {}
