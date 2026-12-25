#![feature(proc_macro_hygiene)]

extern crate self as rtdb_store;

#[path = "../../../rust/crates/store/src/register/write_discipline.rs"]
pub mod write_discipline;
pub use write_discipline::WriteDiscipline;
#[path = "../../../rust/crates/store/src/register/family.rs"]
pub mod family;

pub mod register {
    pub use crate::{family::*, write_discipline::WriteDiscipline};
}

#[path = "../../../rust/crates/deploy/src/iam/right_step.rs"]
mod right_step;

mod laws;

fn main() {}
