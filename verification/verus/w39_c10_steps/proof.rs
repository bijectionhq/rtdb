#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client/src/interests/interests_step.rs"]
mod interests_step;
#[path = "../../../rust/crates/client/src/interests/subscription/subscription_step.rs"]
mod subscription_step;
#[path = "../../../rust/crates/domain/src/placement/placement_step.rs"]
mod placement_step;
#[path = "../../../rust/crates/embedded/src/maintenance/maintenance_step.rs"]
mod maintenance_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog_image/pages/root/root_w39_step.rs"]
mod root_w39_step;
#[path = "../../../rust/crates/adapter-api/src/typed/read_admission/materialized/materialized_w40_step.rs"]
mod materialized_w40_step;

mod laws;

fn main() {}
