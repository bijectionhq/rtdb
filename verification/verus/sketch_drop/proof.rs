#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/catalog/src/registry/sketch_drop.rs"]
mod sketch_drop;

#[path = "../../../rust/crates/fold-persisted/src/catalog_image/pages/sketch_images/drop_list.rs"]
mod drop_list;

mod laws;

fn main() {}
