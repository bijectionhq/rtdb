#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_law;
extern crate self as rtdb_domain;
extern crate self as rtdb_value;

// The dependency runner supplies the same witnessed-time rules that Cargo pins.
mod witnessed_time;
pub use witnessed_time::{DeadlineVerdict, arm_deadline, judge_spec, judge_witness, witness_before};

#[path = "../../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;
#[path = "../../../../rust/crates/domain/src/time/window.rs"]
pub mod window;
pub mod time {
    pub use crate::window::DeadlineVerdict;
}

#[path = "../../../../rust/crates/domain/src/relay_witness.rs"]
pub mod relay_witness;
pub mod relay {
    pub use crate::relay_witness;
}

#[path = "../../../../rust/crates/database/src/delivery/origin.rs"]
mod origin;

fn main() {}
