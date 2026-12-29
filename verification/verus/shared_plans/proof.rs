#![feature(proc_macro_hygiene)]

mod shared_plan_key {
    use vstd::prelude::*;

    verus! {
    /// Models the equality of the SQL source and all planning options.
    #[derive(PartialEq, Eq, Structural)]
    pub struct SharedPlanKey {
        pub source: u64,
        pub options: u64,
    }
    }
}

#[path = "../../../rust/crates/session/src/shared_plan_entries.rs"]
mod production;
#[path = "../../../rust/crates/plan/src/lookup_replay.rs"]
mod replay;

mod laws;

fn main() {}
