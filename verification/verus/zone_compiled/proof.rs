#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;
#[path = "../../../rust/crates/storage-encoding/src/tag_marks.rs"]
mod tag_marks;
#[path = "../../../rust/crates/format/src/label_slots.rs"]
mod label_slots;
#[path = "../../../rust/crates/format/src/zone_skip.rs"]
mod zone_skip;
#[path = "../../../rust/crates/format/src/page_facts.rs"]
mod page_facts;
#[path = "../../../rust/crates/format/src/zone_map/entry.rs"]
mod entry;
#[path = "../../../rust/crates/format/src/zone_map/lattice.rs"]
mod lattice;
#[path = "../../../rust/crates/format/src/zone_map/question.rs"]
mod question;
#[path = "../../../rust/crates/format/src/zone_map/summary.rs"]
mod summary;
#[path = "../../../rust/crates/format/src/zone_map/compiled.rs"]
mod compiled;

mod laws;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
#[path = "../../../rust/crates/storage-encoding/src/algebra/join.rs"]
pub mod algebra_join;
pub mod algebra { pub use crate::algebra_cut as cut; pub use crate::algebra_join as join; }
#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;

fn main() {}
