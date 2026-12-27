#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/value/src/cut_selection.rs"]
mod cut_selection;
#[path = "../../../rust/crates/value/src/domain/declared.rs"]
mod declared;
mod domain { pub use crate::declared::*; }
#[path = "../../../rust/crates/value/src/epochs/advance_step.rs"]
mod advance_step;
#[path = "../../../rust/crates/value/src/epochs/compare_step.rs"]
mod compare_step;
#[path = "../../../rust/crates/value/src/epochs/domain_epoch.rs"]
mod domain_epoch;
#[path = "../../../rust/crates/value/src/epochs/expected.rs"]
mod expected;
mod epochs { pub use crate::expected::EpochChange; }
#[path = "../../../rust/crates/adapter-api/src/typed/epochs/mismatch_step.rs"]
mod mismatch_step;
#[path = "../../../rust/crates/adapter-api/src/typed/epochs/epoch_step.rs"]
mod epoch_step;

mod laws;

fn main() {}
