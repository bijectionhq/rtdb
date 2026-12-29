#![feature(proc_macro_hygiene)]

extern crate self as rtdb_schema;

extern crate self as rtdb_read;

#[path = "../../../rust/crates/value/src/model/decimal_type.rs"]
mod decimal_type;

pub mod messages;
pub mod model {
    pub use crate::decimal_type::{decimal_digits, MAX_DECIMAL_PRECISION};
    pub use crate::messages::model::*;
}
extern crate self as rtdb_tx_contract;
pub use messages::proto;

#[path = "../../../rust/crates/tx-derive/src/family/column_types.rs"]
mod column_types;

mod laws;

fn main() {}
