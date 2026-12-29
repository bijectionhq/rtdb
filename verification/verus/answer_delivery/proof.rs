#![feature(proc_macro_hygiene)]

extern crate self as rtdb_trust;
extern crate self as rtdb_domain;

/// The permit of a chain and the labels that a reader may see. That a permit names the labels of its own chain is assumed.
mod carried {
    use vstd::prelude::*;

    verus! {
    pub struct ScopeFilter(pub u64);
    impl Clone for ScopeFilter {
        fn clone(&self) -> (out: Self) ensures out == *self { ScopeFilter(self.0) }
    }
    pub struct DatabaseTarget(pub ScopeFilter);
    pub struct Authorized<Target> { pub target: Target }

    impl Authorized<DatabaseTarget> {
        pub open spec fn scope(self) -> ScopeFilter { self.target.0 }
        pub fn reader_scope(&self) -> (out: &ScopeFilter) ensures *out == self.scope() { &self.target.0 }
    }
    }
}
pub mod authorization { pub use crate::carried::{Authorized, DatabaseTarget}; }
pub mod scope { pub use crate::carried::ScopeFilter; }

#[path = "../../../rust/crates/session/src/admission/authority.rs"]
mod authority;
#[path = "../../../rust/crates/database/src/serving/delivery_step.rs"]
mod delivery_step;
mod laws;

fn main() {}
