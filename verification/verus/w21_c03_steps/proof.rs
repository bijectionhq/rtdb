#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/grpc/src/admission_step.rs"]
mod admission_step;
#[path = "../../../rust/crates/fold-persisted/src/head_reads/row_lookup_step.rs"]
mod row_lookup_step;
#[path = "../../../rust/crates/text/src/score/counts.rs"]
mod counts;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/storage-encoding/src/id/place.rs"]
mod place;
mod id { pub use crate::place::Place; }
#[path = "../../../rust/crates/domain/src/cell/number.rs"]
mod number;
#[path = "../../../rust/crates/domain/src/cell/routing.rs"]
mod routing;
#[path = "../../../rust/crates/adapter-services/src/admin/admin_step.rs"]
mod admin_step;

mod laws;

fn main() {}
