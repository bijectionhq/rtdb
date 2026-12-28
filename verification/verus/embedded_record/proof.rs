#![feature(proc_macro_hygiene)]

// A derived codec names its traits through the crate that owns them, and the step names the kind through its own.
extern crate self as rtdb_frame_evidence;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/framing.rs"]
pub mod framing;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/codec.rs"]
pub mod codec;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/decision_kind.rs"]
pub mod decision_kind;
pub mod frame_header { pub use crate::decision_kind::DecisionKind; }

#[path = "../../../rust/crates/embedded/src/record/record_step.rs"]
mod record_step;

mod laws;

fn main() {}
