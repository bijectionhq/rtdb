#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
mod text_order;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/value/src/domain/declared.rs"]
mod declared;
#[path = "../../../rust/crates/value/src/place/key.rs"]
mod key;
#[path = "../../../rust/crates/value/src/index_key/bound.rs"]
mod index_key;
#[path = "../../../rust/crates/value/src/place/range.rs"]
mod range;
#[path = "../../../rust/crates/value/src/place/selector.rs"]
mod selector;
#[path = "../../../rust/crates/tx/src/founder_authority_step.rs"]
mod founder_authority_step;
#[path = "../../../rust/crates/value/src/domain_step.rs"]
mod domain_step;
#[path = "../../../rust/crates/effects/src/effects_step.rs"]
mod effects_step;
#[path = "../../../rust/crates/fold-persisted/src/history/owner_counters_step.rs"]
mod owner_counters_step;
#[path = "../../../rust/crates/tx/src/transact/decide/resolve_step.rs"]
mod resolve_step;
#[path = "../../../rust/crates/value/src/place_step.rs"]
mod place_step;

mod laws;

fn main() {}
