#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/submit/submit_step.rs"]
pub mod submit_step;

#[path = "../../../rust/crates/typed-engine/src/maintained/ranked_state/ranked_state_step.rs"]
pub mod ranked_state_step;

#[path = "../../../rust/crates/typed-model/src/read/read_step.rs"]
pub mod read_step;

#[path = "../../../rust/crates/typed-memory/src/memory/memory_step.rs"]
pub mod memory_step;

#[path = "../../../rust/crates/typed-engine/src/place_census/admission.rs"]
pub mod census_admission;

mod laws;

fn main() {}
