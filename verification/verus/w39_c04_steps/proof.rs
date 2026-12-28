#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client/src/capabilities_step.rs"]
mod capabilities_step;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/fetch_w39_step.rs"]
mod fetch_w39_step;
#[path = "../../../rust/crates/scalar/src/scalar_key_step.rs"]
mod scalar_key_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog/pages/series/series_w40_step.rs"]
mod series_w40_step;

mod laws;

fn main() {}
