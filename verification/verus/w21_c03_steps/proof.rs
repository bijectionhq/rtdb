#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/grpc/src/admission_step.rs"]
mod admission_step;
#[path = "../../../rust/crates/fold-persisted/src/head/row_lookup_step.rs"]
mod row_lookup_step;
#[path = "../../../rust/crates/adapter-server/src/admin/admin_step.rs"]
mod admin_step;

mod laws;

fn main() {}
