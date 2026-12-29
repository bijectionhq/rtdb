#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/outbound/src/refresh/life_step.rs"]
mod life_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog_image/placed_step.rs"]
mod placed_step;
#[path = "../../../rust/crates/query/src/text_scores_step.rs"]
mod text_scores_step;
#[path = "../../../rust/crates/cell/src/seat/maintenance_step.rs"]
mod maintenance_step;
#[path = "../../../rust/crates/outbound/src/refresh/refresh_step.rs"]
mod refresh_step;
#[path = "../../../rust/crates/maintenance/src/jobs/untaken_step.rs"]
mod untaken_step;
#[path = "../../../rust/crates/plan/src/side_index_step.rs"]
mod side_index_step;

mod laws;

fn main() {}
