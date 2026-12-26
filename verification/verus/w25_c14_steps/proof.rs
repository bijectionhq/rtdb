#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/text/src/score/counts.rs"]
mod counts;
#[path = "../../../rust/crates/identity/src/issuer_records/accounts_step.rs"]
mod accounts_step;
#[path = "../../../rust/crates/writer/src/exact_mirror_step.rs"]
mod exact_mirror_step;
#[path = "../../../rust/crates/adapter-server/src/data/service/unary_step.rs"]
mod unary_step;

mod laws;

fn main() {}
