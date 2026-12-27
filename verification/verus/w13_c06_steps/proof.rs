#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-engine/src/maintained/maintained_step.rs"]
mod maintained_step;
#[path = "../../../rust/crates/typed-model/src/erase/binding/binding_step.rs"]
mod binding_step;
#[path = "../../../rust/crates/typed-model/src/index_projection/projection_step.rs"]
mod projection_step;
#[path = "../../../rust/crates/typed-engine/src/maintained/ranked_state/ranked_seed_step.rs"]
mod ranked_seed_step;
#[path = "../../../rust/crates/typed-model/src/query/tuple_expr/tuple_step.rs"]
mod tuple_step;
#[path = "../../../rust/crates/scalar/src/decimal128/decimal128_step.rs"]
mod decimal128_step;
#[path = "../../../rust/crates/typed-engine/src/text/text_step.rs"]
mod text_step;

mod laws;

fn main() {}
