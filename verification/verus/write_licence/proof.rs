#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;
#[path = "../../../rust/crates/typed-model/src/client_write/gate.rs"]
pub mod gate;
pub mod client_write { pub use crate::gate; }
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/licence.rs"]
mod licence;

#[path = "../../../rust/crates/typed-model/src/judge/own_write.rs"]
mod own_write;

mod laws;

fn main() {}
