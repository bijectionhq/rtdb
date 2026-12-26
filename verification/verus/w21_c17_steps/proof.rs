#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-server/src/admin/cell_operator/fence_rebuild_step.rs"]
mod fence_rebuild_step;
#[path = "../../../rust/crates/columnar/src/layout_step.rs"]
mod layout_step;
#[path = "../../../rust/crates/fold-persisted/src/sections/text_erase_step.rs"]
mod text_erase_step;
#[path = "../../../rust/crates/native-api/src/grpc/changes_step.rs"]
mod changes_step;
#[path = "../../../rust/crates/query/src/temporal_join_step.rs"]
mod temporal_join_step;
#[path = "../../../rust/crates/writer/src/pipeline/bound_seed_step.rs"]
mod bound_seed_step;

mod laws;

fn main() {}
