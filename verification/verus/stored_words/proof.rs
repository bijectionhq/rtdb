#![feature(proc_macro_hygiene)]

extern crate self as bytes;
extern crate self as rtdb_history;
extern crate self as rtdb_index;
extern crate self as rtdb_typed;
extern crate self as rtdb_value;
extern crate self as uuid;

#[path = "../../../rust/crates/typed/src/submit/branch.rs"]
mod branch;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

pub mod messages;
pub use messages::{changes, filter, id, logical, model, row_deadline, total, Bytes, Uuid};
pub mod submit {
    pub use crate::branch::Branch;
    pub use crate::messages::submit::*;
}
extern crate self as rtdb_tx_contract;
pub use messages::proto;

#[path = "../../../rust/crates/tx/src/family/words.rs"]
mod words;
#[path = "../../../rust/crates/tx/src/family/stored_deadlines.rs"]
mod stored_deadlines;

mod laws;

fn main() {}
