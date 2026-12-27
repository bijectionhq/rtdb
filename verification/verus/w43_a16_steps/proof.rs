#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/filter/kind.rs"]
pub mod kind;
pub mod filter { pub use crate::kind; }

#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/values/values_w43_step.rs"]
mod values_w43_step;
#[path = "../../../rust/crates/typed-model/src/filter/operand/operand_w43_step.rs"]
mod operand_w43_step;

mod laws;

fn main() {}
