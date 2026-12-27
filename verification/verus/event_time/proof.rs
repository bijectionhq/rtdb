#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
pub mod line;
pub mod coord {
    pub use crate::line::Version;
}
#[path = "../../../rust/crates/value/src/position/key.rs"]
pub mod position;
#[path = "../../../rust/crates/value/src/interval_step.rs"]
pub mod interval_step;
#[path = "../../../rust/crates/value/src/time/interval.rs"]
pub mod interval;
#[path = "../../../rust/crates/value/src/time/event_position.rs"]
pub mod event_position;
#[path = "../../../rust/crates/value/src/time/origin_bytes.rs"]
pub mod origin_bytes;
#[path = "../../../rust/crates/value/src/time/log_cutoff.rs"]
pub mod log_cutoff;

mod laws;

fn main() {}
