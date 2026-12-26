#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/fence/authority_step.rs"]
mod authority_step;
#[path = "../../../rust/crates/format/src/segment_bitmap_step.rs"]
mod segment_bitmap_step;
#[path = "../../../rust/crates/typed/src/maintained/vector_top_k_step.rs"]
mod vector_top_k_step;
#[path = "../../../rust/crates/plan/src/constants_step.rs"]
mod constants_step;

mod laws;

fn main() {}
