#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/erasure/src/passes/collection/unrooted_uploads/unrooted_step.rs"]
mod unrooted_step;
#[path = "../../../rust/crates/typed/src/judge/bounds/movement.rs"]
mod movement;
#[path = "../../../rust/crates/writer/src/pipeline/erasure/held_copies/held_copies_step.rs"]
mod held_copies_step;
#[path = "../../../rust/crates/identity/src/operator/operator_step.rs"]
mod operator_step;

mod laws;

fn main() {}
