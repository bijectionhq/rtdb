#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/database_scope/key_step.rs"]
pub mod key_step;
#[path = "../../../rust/crates/log/src/database_scope/older_keys.rs"]
pub mod older_keys;

mod laws;

fn main() {}
