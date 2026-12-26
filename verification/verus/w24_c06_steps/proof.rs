#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/text/src/score/counts.rs"]
mod counts;
#[path = "../../../rust/crates/adapter-server/src/ingress/family_step.rs"]
mod family_step;
#[path = "../../../rust/crates/host/src/health_step.rs"]
mod health_step;
#[path = "../../../rust/crates/query/src/context/held_judgement_step.rs"]
mod held_judgement_step;
#[path = "../../../rust/crates/adapter-server/src/protocol/interests/place_step.rs"]
mod place_step;

#[path = "../../../rust/crates/cell/src/head_access/head_access_step.rs"]
mod head_access_step;

mod laws;

fn main() {}
