#![feature(proc_macro_hygiene)]

extern crate self as rtdb_blob;

#[path = "../../../rust/crates/adapter-api/src/typed/analytical/analytical_step.rs"]
mod analytical_step;
#[path = "../../../rust/crates/blob/src/upload/upload_step.rs"]
mod upload_step;
pub use upload_step::CancelSettlement;

mod laws;

fn main() {}
