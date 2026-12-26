#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/parquet/pages/pages_step.rs"]
mod pages_step;
#[path = "../../../rust/crates/identity/src/issuance/issuance_step.rs"]
mod issuance_step;
#[path = "../../../rust/crates/adapter-server/src/admin/service_step.rs"]
mod service_step;

mod laws;

fn main() {}
