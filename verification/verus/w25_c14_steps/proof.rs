#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/text/src/score/counts.rs"]
mod counts;
#[path = "../../../rust/crates/cell/src/lifecycle/key_answer.rs"]
mod key_answer;
#[path = "../../../rust/crates/identity-records/src/issuer_records/accounts_step.rs"]
mod accounts_step;
#[path = "../../../rust/crates/plan/src/catalog_step.rs"]
mod catalog_step;
#[path = "../../../rust/crates/plan/src/control_step.rs"]
mod control;
#[path = "../../../rust/crates/plan/src/statement_step.rs"]
mod statement_step;
#[path = "../../../rust/crates/writer/src/exact_mirror_step.rs"]
mod exact_mirror_step;
#[path = "../../../rust/crates/adapter-services/src/data/service/unary_step.rs"]
mod unary_step;

mod laws;

fn main() {}
