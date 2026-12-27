#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/text/src/score/score_step.rs"]
mod score_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/unseen.rs"]
mod unseen;
use unseen::Shown;

#[path = "../../../rust/crates/text/src/score/tally_step.rs"]
mod tally_step;
#[path = "../../../rust/crates/format/src/batch/columns_step.rs"]
mod columns_step;
#[path = "../../../rust/crates/maintenance/src/driver_step.rs"]
mod driver_step;
#[path = "../../../rust/crates/session/src/sql_preparation_step.rs"]
mod sql_preparation_step;

#[path = "../../../rust/crates/typed-model/src/submit/decision/leaf_step.rs"]
mod leaf_step;

mod laws;

fn main() {}
