#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/evidence/cut/cut_step.rs"]
mod cut_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/seal_step.rs"]
mod seal_step;
#[path = "../../../rust/crates/query/src/operators/literals/literals_step.rs"]
mod literals_step;
#[path = "../../../rust/crates/query/src/scan/open/open_step.rs"]
mod open_step;
#[path = "../../../rust/crates/iam/src/register_access/register_access_step.rs"]
mod register_access_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/open_basis/open_basis_step.rs"]
mod open_basis_step;

mod laws;

fn main() {}
