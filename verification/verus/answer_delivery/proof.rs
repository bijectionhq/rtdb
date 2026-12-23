#![feature(proc_macro_hygiene)]

extern crate self as rtdb_auth;
extern crate self as rtdb_value;

/// The permit of a chain and the labels that a reader may see. That a permit names the labels of its own chain is assumed.
mod carried {
    use vstd::prelude::*;

    verus! {
    pub struct ReaderScope(pub u64);
    impl Clone for ReaderScope {
        fn clone(&self) -> (out: Self) ensures out == *self { ReaderScope(self.0) }
    }
    pub struct DatabaseTarget(pub ReaderScope);
    pub struct Authorized<Target> { pub target: Target }

    impl Authorized<DatabaseTarget> {
        pub open spec fn scope(self) -> ReaderScope { self.target.0 }
        pub fn reader_scope(&self) -> (out: &ReaderScope) ensures *out == self.scope() { &self.target.0 }
    }
    }
}
pub use carried::{Authorized, DatabaseTarget};
pub mod labels { pub use crate::carried::ReaderScope; }

#[path = "../../../rust/crates/session/src/admission/authority.rs"]
mod authority;
#[path = "../../../rust/crates/database/src/serving/delivery_step.rs"]
mod delivery_step;
mod laws;

fn main() {}
