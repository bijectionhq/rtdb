#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client-api/src/schema/schema_step.rs"]
mod schema_step;
#[path = "../../../rust/crates/log/src/head_annex/succession/succession_step.rs"]
mod succession_step;
extern crate self as rtdb_storage_encoding;
#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;
#[path = "../../../rust/crates/frame-evidence/src/unborn/unborn_step.rs"]
mod unborn_step;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/basis_codec/basis_codec_step.rs"]
mod basis_codec_step;
#[path = "../../../rust/crates/client/src/evidence/evidence_w40_step.rs"]
mod evidence_w40_step;

mod laws;

fn main() {}
