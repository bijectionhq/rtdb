#![feature(proc_macro_hygiene)]

extern crate self as bijection_effects;
pub use effects::Tick;

/// Nanoseconds of a clock that never goes back. The real tick is opaque: that it compares as this one does is assumed.
pub mod effects {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub struct Tick(pub u64);

    pub struct Elapsed(pub u64);

    impl Tick {
        pub open spec fn at(self) -> int { self.0 as int }

        pub fn checked_duration_since(self, earlier: Tick) -> (out: Option<Elapsed>) ensures out is Some <==> earlier.0 <= self.0 {
            if earlier.0 <= self.0 { Some(Elapsed(self.0 - earlier.0)) } else { None }
        }
    }
    }
}

#[path = "../../../rust/crates/maintenance/src/jobs/refusal_step.rs"]
mod refusal_step;

mod laws;

fn main() {}
