#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/s3/src/aws_credentials/source_step.rs"]
mod source_step;
#[path = "../../../rust/crates/query/src/sections/read/operator_cases_step.rs"]
mod operator_cases_step;
#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/assembly_step.rs"]
mod assembly_step;
#[path = "../../../rust/crates/effects/src/cancel_step.rs"]
mod cancel_step;
#[path = "../../../rust/crates/log/src/trim_basis_step.rs"]
mod trim_basis_step;
#[path = "../../../rust/crates/blob/src/key/prefix_step.rs"]
mod prefix_step;

mod laws;

fn main() {}
