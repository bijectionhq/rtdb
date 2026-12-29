#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-index/src/index_projection/projection_step.rs"]
mod projection_step;
#[path = "../../../rust/crates/query/src/sections/covered/covered_step.rs"]
mod covered_step;
#[path = "../../../rust/crates/scalar/src/decimal128/decimal128_step.rs"]
mod decimal128_step;
#[path = "../../../rust/crates/query/src/sections/text/text_step.rs"]
mod text_step;

mod laws;

fn main() {}
