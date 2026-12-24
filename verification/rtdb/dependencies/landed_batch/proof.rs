#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_contract;

// Logkeeper's own positions, from the pin that production and the proofs share.
mod positions;
pub use positions::Lsn;

#[path = "../../../../rust/crates/log/src/segment_log/landed.rs"]
mod landed;
#[path = "../../../../rust/crates/log/src/segment_log/landing.rs"]
mod landing;

mod laws;

fn main() {}
