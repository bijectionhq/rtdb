#![feature(proc_macro_hygiene)]

extern crate self as rtdb_history;
extern crate self as rtdb_tx;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/tx-contract/src/system_time.rs"]
pub mod system_time;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::{DatabaseId, Version}};
}

#[path = "../../../rust/crates/history/src/attachment/read_selector.rs"]
pub mod read_selector;
pub mod attachment {
    pub use crate::read_selector;
}
mod laws;
#[path = "../../../rust/crates/database/src/head_choice.rs"]
mod head_choice;

fn main() {}
