#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/value/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/value/src/span_walk.rs"]
mod span_walk;
#[path = "../../../rust/crates/blob/src/object/listing.rs"]
mod listing;
#[path = "../../../rust/crates/blob/src/object/listing_walk.rs"]
mod listing_walk;
#[path = "../../../rust/crates/pool-feed/src/first_open.rs"]
mod first_open;

mod laws;

fn main() {}
