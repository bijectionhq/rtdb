#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/read/read_step.rs"]
mod read_step;
#[path = "../../../rust/crates/domain/src/retry_identity/minted_step.rs"]
mod minted_step;
#[path = "../../../rust/crates/adapter-services/src/cell/heads/route/footprint/footprint_step.rs"]
mod footprint_step;
#[path = "../../../rust/crates/cell/src/lifecycle/desk/admission/admission_step.rs"]
mod admission_step;

extern crate self as rtdb_value;
extern crate self as rtdb_domain;
#[path = "../../../rust/crates/domain/src/birth.rs"]
pub mod birth;
#[path = "../../../rust/crates/net/src/net_step.rs"]
mod net_step;
#[path = "../../../rust/crates/domain/src/endpoint_step.rs"]
mod endpoint_step;
#[path = "../../../rust/crates/xtql/src/ast_step.rs"]
mod ast_step;

mod laws;

fn main() {}
