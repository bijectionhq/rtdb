#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/ordered_hex/fixed.rs"]
mod fixed;
#[path = "../../../rust/crates/scalar/src/ordered_hex/shortest.rs"]
mod shortest;
mod ordered_hex {
    pub(crate) use crate::{fixed, shortest};
}
#[path = "../../../rust/crates/storage-encoding/src/object_step.rs"]
mod object_step;
#[path = "../../../rust/crates/storage-encoding/src/object/physical.rs"]
mod physical;
mod laws;

fn main() {}
