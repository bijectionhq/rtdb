#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/register-schema/src/register/key_step.rs"]
mod key_step;
#[path = "../../../rust/crates/storage-encoding/src/object/path.rs"]
pub mod path;

mod laws;

fn main() {}
