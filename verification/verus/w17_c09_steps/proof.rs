#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/typed/wire_ipc/wire_ipc_step.rs"]
mod wire_ipc_step;
#[path = "../../../rust/crates/database/src/adapter/adapter_step.rs"]
mod adapter_step;
#[path = "../../../rust/crates/typed-model/src/instant/instant_step.rs"]
mod instant_step;
#[path = "../../../rust/crates/geometry/src/cells/cells_step.rs"]
mod cells_step;
#[path = "../../../rust/crates/keys/src/bucket/bucket_step.rs"]
mod bucket_step;
#[path = "../../../rust/crates/domain/src/storage_domain/name_step.rs"]
mod name_step;

mod laws;

fn main() {}
