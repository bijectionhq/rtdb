#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_law;
extern crate self as logkeeper_contract;

// Logkeeper's own modules, from the pin that production and the proofs share.
mod acceptance;
mod append_claim;
mod batch_wire;
pub mod big_endian;
mod positions;
pub use acceptance::digest_eq;
pub use append_claim::{AppendExpectation, Digest32};
pub use batch_wire::BatchSeal;
pub use positions::{Lsn, SegmentId};

#[path = "../../../../rust/crates/log/src/segment_log/image_end.rs"]
mod image_end;
#[path = "../../../../rust/crates/log/src/segment_log/packet_end.rs"]
mod packet_end;

mod laws;

fn main() {}
