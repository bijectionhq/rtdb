#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/catalog/src/cold_manifest/cold_manifest_step.rs"]
mod cold_manifest_step;
#[path = "../../../rust/crates/format-keys/src/table_keys_step.rs"]
mod table_keys_step;
#[path = "../../../rust/crates/format/src/artefact/owner_step.rs"]
mod owner_step;
#[path = "../../../rust/crates/format/src/zone_map/zone_map_step.rs"]
mod zone_map_step;
#[path = "../../../rust/crates/ipc/src/admission_step.rs"]
mod admission_step;
#[path = "../../../rust/crates/columnar/src/documents/batch_step.rs"]
mod batch_step;
#[path = "../../../rust/crates/storage-encoding/src/order/order_step.rs"]
mod order_step;
#[path = "../../../rust/crates/fold-persisted/src/meta/fold_meta_step.rs"]
mod fold_meta_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/reader_step.rs"]
mod reader_step;

mod laws;

fn main() {}
