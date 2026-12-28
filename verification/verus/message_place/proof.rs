#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;

#[path = "../../../rust/crates/columnar/src/ipc/message_frame.rs"]
mod message_frame;

#[path = "../../../rust/crates/columnar/src/ipc/message_place.rs"]
mod message_place;

#[path = "../../../rust/crates/ipc/src/buffer_layout.rs"]
mod buffer_layout;

mod laws;

fn main() {}
