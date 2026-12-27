#![feature(proc_macro_hygiene)]

extern crate self as rtdb_domain;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/domain/src/erase_observation.rs"]
pub mod erase_observation;
#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
#[path = "../../../rust/crates/value/src/error/public.rs"]
pub mod public;
pub mod error {
    pub use crate::public;
    pub use crate::kind::*;
}

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/wire/src/fields_rule.rs"]
mod fields_rule;
mod laws;

#[path = "../../../rust/crates/client/src/arrow/admission/reply_step.rs"]
mod reply_step;

#[path = "../../../rust/crates/client/src/arrow/refusal/refusal_step.rs"]
mod refusal_step;

#[path = "../../../rust/crates/client/src/arrow/request_step.rs"]
mod request_step;

fn main() {}
