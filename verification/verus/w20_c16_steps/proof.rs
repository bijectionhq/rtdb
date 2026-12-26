#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query-scan/src/scan_parts_step.rs"]
mod scan_parts_step;
#[path = "../../../rust/crates/host/src/resources_step.rs"]
mod resources_step;
#[path = "../../../rust/crates/resolve/src/lower/dml_step.rs"]
mod dml_step;
#[path = "../../../rust/crates/host/src/runtime_step.rs"]
mod runtime_step;
#[path = "../../../rust/crates/lang/src/pg_catalog_step.rs"]
mod pg_catalog_step;

mod laws;

fn main() {}
