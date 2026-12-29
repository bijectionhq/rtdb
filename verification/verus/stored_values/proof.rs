#![feature(proc_macro_hygiene)]

extern crate self as rtdb_schema;

extern crate self as rtdb_read;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/value/src/model/decimal_type.rs"]
mod decimal_type;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/signed_bytes.rs"]
pub mod signed_bytes;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;

pub mod messages;
pub mod model {
    pub use crate::decimal_type::{decimal_scale, DECIMAL_END, MAX_DECIMAL_PRECISION};
    pub use crate::messages::model::*;
}
extern crate self as rtdb_tx_contract;
pub use messages::proto;

#[path = "../../../rust/crates/tx-derive/src/family/stored_values.rs"]
mod stored_values;

mod laws;

fn main() {}
