#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/scalar/src/comparison.rs"]
mod comparison;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/value/src/domain/declared.rs"]
mod declared;
mod domain { pub use crate::declared::*; }
#[path = "../../../rust/crates/value/src/epochs/advance_step.rs"]
mod advance_step;
#[path = "../../../rust/crates/value/src/epochs/domain_epoch.rs"]
mod domain_epoch;
#[path = "../../../rust/crates/value/src/epochs/mask.rs"]
mod mask;

mod laws;

fn main() {}
