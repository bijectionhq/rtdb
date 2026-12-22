#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/changes/delivery.rs"]
mod delivery;

#[path = "../../../rust/crates/typed/src/changes/coverage.rs"]
mod coverage;

#[path = "../../../rust/crates/typed/src/changes/scoped_number.rs"]
mod scoped_number;

#[path = "../../../rust/crates/fold-persisted/src/history/signed_line.rs"]
mod signed_line;

#[path = "../../../rust/crates/value/src/coord/line.rs"]
mod line;
pub mod coord {
    pub use crate::line::Version;
}
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/position/key.rs"]
pub mod position;

mod laws;

fn main() {}
