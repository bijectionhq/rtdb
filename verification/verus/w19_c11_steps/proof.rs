#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/sample_retention/sample_retention_step.rs"]
mod sample_retention_step;
#[path = "../../../rust/crates/typed/src/digest_step.rs"]
mod digest_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/recovery/space/space_step.rs"]
mod space_step;
#[path = "../../../rust/crates/row-deadlines/src/reaction_debt/reaction_debt_step.rs"]
mod reaction_debt_step;
#[path = "../../../rust/crates/tx/src/transact/decide/router/router_step.rs"]
mod router_step;
#[path = "../../../rust/crates/fold-persisted/src/history/structural_epochs/structural_epochs_step.rs"]
mod structural_epochs_step;

mod laws;

fn main() {}
