#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/lang/src/scalar_id.rs"]
mod scalar_id;

#[path = "../../../rust/crates/lang/src/functions/spatial/spatial_w43_step.rs"]
mod spatial_w43_step;
#[path = "../../../rust/crates/typed-model/src/query/query_w43_step.rs"]
mod query_w43_step;

mod laws;

fn main() {}
