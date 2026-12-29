#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/storage-encoding/src/counter.rs"]
pub mod counter;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod line;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/stretch.rs"]
pub mod stretch;

mod laws;

fn main() {}
