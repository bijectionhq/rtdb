#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/custody_observation.rs"]
pub mod custody_observation;
#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
pub mod error {
    pub use crate::kind::*;
}

#[path = "../../../rust/crates/value/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/wire/src/fields_rule.rs"]
mod fields_rule;
mod laws;

#[path = "../../../rust/crates/analytical-client/src/admission/reply_step.rs"]
mod reply_step;

#[path = "../../../rust/crates/analytical-client/src/refusal/refusal_step.rs"]
mod refusal_step;

#[path = "../../../rust/crates/analytical-client/src/request_step.rs"]
mod request_step;

fn main() {}
