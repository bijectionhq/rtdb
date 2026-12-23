#![feature(proc_macro_hygiene)]

/// `Kind` with an equality and a clone that are those of its values, as its derived ones are. Nothing is said of its
/// name.
mod carried {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy, PartialEq, Eq, Structural)]
    pub struct Kind(pub u64);

    impl Kind {
        #[verifier::external_body]
        pub fn name(&self) -> &'static str { "" }
    }
    }
}
pub mod error { pub use crate::carried::Kind; }

#[path = "../../../rust/crates/value/src/error/code.rs"]
mod code;

mod laws;

fn main() {}
