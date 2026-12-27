#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-services/src/data/adapter/authority_step.rs"]
mod authority_step;
#[path = "../../../rust/crates/adapter-services/src/protocol/lapse_step.rs"]
mod lapse_step;
#[path = "../../../rust/crates/adapter-services/src/protocol/renewal_step.rs"]
mod renewal_step;
mod laws;

fn main() {}
