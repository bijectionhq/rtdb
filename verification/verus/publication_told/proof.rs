#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/ending.rs"]
pub mod ending;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
pub mod error {
    pub use crate::kind::*;
    pub use crate::outcome::OutcomeEffect;
}

#[path = "../../../rust/crates/effects/src/plan/outcome.rs"]
pub mod act;
pub mod plan {
    pub use crate::act::Outcome;
}

#[path = "../../../rust/crates/writer/src/pipeline/writer/publication_told.rs"]
mod publication_told;

mod laws;

fn main() {}
