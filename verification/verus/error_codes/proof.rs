#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
#[path = "../../../rust/crates/value/src/error/same_kind.rs"]
mod same_kind;
pub mod error {
    pub use crate::kind::*;
    pub(crate) use crate::same_kind;
}

/// The name that a kind gives itself, of which nothing is said.
mod carried {
    use vstd::prelude::*;

    verus! {
    impl crate::kind::Kind {
        #[verifier::external_body]
        pub fn name(&self) -> &'static str { "" }
    }
    }
}

#[path = "../../../rust/crates/value/src/error/code.rs"]
mod code;

mod laws;

fn main() {}
