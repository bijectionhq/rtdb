#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/deploy/src/aws_credentials/life_step.rs"]
mod life_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog/placed_step.rs"]
mod placed_step;
#[path = "../../../rust/crates/query/src/text_scores_step.rs"]
mod text_scores_step;
#[path = "../../../rust/crates/cell/src/seat/maintenance_step.rs"]
mod maintenance_step;
#[path = "../../../rust/crates/deploy/src/aws_credentials/refresh_step.rs"]
mod refresh_step;
#[path = "../../../rust/crates/maintenance/src/jobs/untaken_step.rs"]
mod untaken_step;
#[path = "../../../rust/crates/query-scan/src/side_index_step.rs"]
mod side_index_step;

mod laws;

fn main() {}
