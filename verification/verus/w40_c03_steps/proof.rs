#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/iam/src/key_home/key_home_w40_step.rs"]
mod key_home_w40_step;
#[path = "../../../rust/crates/local-log/src/site/site_w40_step.rs"]
mod site_w40_step;
#[path = "../../../rust/crates/typed-model/src/read/series/series_w40_step.rs"]
mod series_w40_step;
#[path = "../../../rust/crates/row-deadline-store/src/interest_cuts/interest_cuts_w40_step.rs"]
mod interest_cuts_w40_step;
#[path = "../../../rust/crates/adapter-services/src/cell/lifecycle/in_place/in_place_w40_step.rs"]
mod in_place_w40_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/row_deadlines/row_deadlines_w40_step.rs"]
mod row_deadlines_w40_step;
#[path = "../../../rust/crates/adapter-api/src/typed/read_admission/materialized/materialized_w40_step.rs"]
mod materialized_w40_step;

mod laws;

fn main() {}
