#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_typed_model;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/framing.rs"]
pub mod framing;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/codec.rs"]
pub mod codec;
#[path = "../../../rust/crates/value/src/format_tag.rs"]
pub mod format_tag;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/value/src/key_id/generation.rs"]
mod generation;
#[path = "../../../rust/crates/value/src/key_id/generation_name.rs"]
mod generation_name;

/// The module of `rtdb-value` that has both.
pub mod key_id {
    pub use crate::generation::GenerationUnit;
    pub use crate::generation_name::{names, one_name};
}

#[path = "../../../rust/crates/typed-model/src/generation_floor/floor.rs"]
mod floor;
#[path = "../../../rust/crates/typed-model/src/generation_floor/held.rs"]
mod held;
pub mod generation_floor { pub use crate::floor::GenerationFloor; }
#[path = "../../../rust/crates/fold-persisted/src/history/generation_floors/checkpoint.rs"]
mod checkpoint;

mod laws;

fn main() {}
