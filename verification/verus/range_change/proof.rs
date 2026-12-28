#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/comparison.rs"]
pub mod comparison;
#[path = "../../../rust/crates/scalar/src/lookup.rs"]
pub mod lookup;
#[path = "../../../rust/crates/scalar/src/key_bounds.rs"]
pub mod key_bounds;
#[path = "../../../rust/crates/domain/src/feed_key/selection.rs"]
mod selection;
#[path = "../../../rust/crates/domain/src/birth.rs"]
mod birth;
#[path = "../../../rust/crates/changes/src/changes/told.rs"]
mod told;

extern crate self as rtdb_typed_model;
extern crate self as rtdb_changes;
extern crate self as rtdb_value;
pub mod changes {
    pub use crate::told::{RemovalSeen, names_series};
}

#[path = "../../../rust/crates/adapter-feeds/src/feeds/range_change.rs"]
mod range_change;

mod laws;

fn main() {}
