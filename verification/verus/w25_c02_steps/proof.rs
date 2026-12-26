#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/text/src/score/stability/stability_step.rs"]
mod stability_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/binding/binding_step.rs"]
mod binding_step;
#[path = "../../../rust/crates/typed/src/pending/pending_step.rs"]
mod pending_step;
#[path = "../../../rust/crates/cell/src/control/revocation_carry/revocation_carry_step.rs"]
mod revocation_carry_step;

mod laws;

fn main() {}
