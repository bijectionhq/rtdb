#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;

#[path = "../../../rust/crates/typed-model/src/changes/window_step.rs"]
pub mod window_step;
#[path = "../../../rust/crates/typed-engine/src/changes/envelope.rs"]
pub mod envelope;

mod laws;

pub(crate) mod changes {
    pub(crate) use crate::window_step;
}

fn main() {}
