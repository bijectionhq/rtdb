#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/float_text_step.rs"]
mod float_text_step;
#[path = "../../../rust/crates/cell/src/damaged_receipts_step.rs"]
mod damaged_receipts_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog/retirement_step.rs"]
mod retirement_step;
#[path = "../../../rust/crates/keys/src/compartment_step.rs"]
mod compartment_step;
#[path = "../../../rust/crates/session/src/serving/held_query_delivery_step.rs"]
mod held_query_delivery_step;

mod laws;

fn main() {}
