#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord { pub use crate::database::{DatabaseId, Version}; }
pub mod hash { pub type Digest = [u8; 32]; }

#[path = "../../../rust/crates/ipc/src/record_spans/record_spans_w35_step.rs"]
mod record_spans_w35_step;
#[path = "../../../rust/crates/maintenance/src/merge/publication/key_tables_w35_step.rs"]
mod key_tables_w35_step;
#[path = "../../../rust/crates/tx/src/transact/answer_replay/ranked/ranked_w35_step.rs"]
mod ranked_w35_step;

mod laws;

fn main() {}
