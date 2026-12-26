#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/text/src/score/counts.rs"]
mod counts;
#[path = "../../../rust/crates/text/src/score/stability/stability_step.rs"]
mod stability_step;
#[path = "../../../rust/crates/fold-persisted/src/history/reaction_retirement/fields.rs"]
mod retirement_fields;
#[path = "../../../rust/crates/typed/src/pending/pending_step.rs"]
mod pending_step;
#[path = "../../../rust/crates/cell/src/control/revocation_carry/revocation_carry_step.rs"]
mod revocation_carry_step;

mod laws;

fn main() {}
