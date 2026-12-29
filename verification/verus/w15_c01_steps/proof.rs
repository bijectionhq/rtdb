#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/history/src/history_pin_order_step.rs"]
mod history_pin_order_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog_image/pages/sketch_images_step.rs"]
mod sketch_images_step;
#[path = "../../../rust/crates/fold-persisted/src/history/erasure_step.rs"]
mod erasure_step;
#[path = "../../../rust/crates/domain/src/names_step.rs"]
mod names_step;
#[path = "../../../rust/crates/erasure/src/settlement_step.rs"]
mod settlement_step;
#[path = "../../../rust/crates/erasure/src/footprint_step.rs"]
mod footprint_step;

mod laws;

fn main() {}
