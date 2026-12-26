#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/maintained/ranked_answer/layout_step.rs"]
mod layout_step;

#[path = "../../../rust/crates/format/src/ipc/decoded_schema_step.rs"]
mod decoded_schema_step;
#[path = "../../../rust/crates/typed/src/filter/operand_step.rs"]
mod operand_step;
#[path = "../../../rust/crates/row-deadlines/src/reaction_cuts_step.rs"]
mod reaction_cuts_step;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/fetch_step.rs"]
mod fetch_step;

#[path = "../../../rust/crates/adapter-api/src/evidence/retired_wire_step.rs"]
mod retired_wire_step;

mod laws;

fn main() {}
