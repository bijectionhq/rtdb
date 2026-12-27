#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/query/tuple_expr/connective.rs"]
pub mod connective;
#[path = "../../../rust/crates/typed-model/src/query/tuple_expr/kind.rs"]
pub mod kind;

mod laws;

fn main() {}
