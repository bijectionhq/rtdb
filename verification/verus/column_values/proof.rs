#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns the number codec and the bits of a word.
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/scalar/src/varint.rs"]
pub mod varint;
#[path = "../../../rust/crates/scalar/src/word_bits.rs"]
pub mod word_bits;
#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
pub mod field;
#[path = "../../../rust/crates/scalar/src/packed_bits.rs"]
pub mod packed_bits;
#[path = "../../../rust/crates/format/src/packed_cells.rs"]
mod packed_cells;
#[path = "../../../rust/crates/format/src/timeseries/int_step.rs"]
mod int_step;
#[path = "../../../rust/crates/format/src/timeseries/column_values.rs"]
mod column_values;
#[path = "../../../rust/crates/format/src/timeseries/column_store.rs"]
mod column_store;
#[path = "../../../rust/crates/format/src/timeseries/value_tag.rs"]
mod value_tag;
use value_tag::TimeSeriesValueType;
#[path = "../../../rust/crates/format/src/timeseries/column.rs"]
mod column;

mod laws;

fn main() {}
