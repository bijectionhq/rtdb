#![feature(proc_macro_hygiene)]

extern crate self as rtdb_register_schema;

#[path = "../../../rust/crates/register-schema/src/register/write_discipline.rs"]
pub mod write_discipline;
pub use write_discipline::WriteDiscipline;
#[path = "../../../rust/crates/register-schema/src/register/family.rs"]
pub mod family;

pub mod register {
    pub use crate::{family::*, write_discipline::WriteDiscipline};
}

#[path = "../../../rust/crates/iam/src/grant_types.rs"]
mod grant_types;
#[path = "../../../rust/crates/iam/src/right_step.rs"]
mod right_step;
#[path = "../../../rust/crates/iam/src/policy_step.rs"]
mod policy_step;

mod laws;

fn main() {}
