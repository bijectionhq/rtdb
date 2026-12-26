#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/history/pins/placing/placing_step.rs"]
mod placing_step;
#[path = "../../../rust/crates/query/src/registry_step.rs"]
mod registry_step;
#[path = "../../../rust/crates/columnar/src/float_vectors/float_vectors_step.rs"]
mod float_vectors_step;
#[path = "../../../rust/crates/database/src/view_cache/refresh_step.rs"]
mod refresh_step;
#[path = "../../../rust/crates/maintenance/src/maintenance_step.rs"]
mod maintenance_step;
#[path = "../../../rust/crates/query-scan/src/basis/basis_step.rs"]
mod basis_step;

mod laws;

fn main() {}
