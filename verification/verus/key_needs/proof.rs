#![feature(proc_macro_hygiene)]

extern crate self as rtdb_blob;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/object/path.rs"]
pub mod key_path;
pub mod object { pub use crate::key_path as path; }
#[path = "../../../rust/crates/blob/src/key/path.rs"]
mod path;
pub use path::ObjectKey;
#[path = "../../../rust/crates/blob/src/key/space.rs"]
mod space;
pub use space::FamilySpace;
pub mod key { pub use crate::path::ObjectKey; }
#[path = "../../../rust/crates/blob/src/object/gathering.rs"]
mod gathering;
pub use gathering::{Observed, ReadSince};
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/value/src/coord/cut.rs"]
mod cut;
pub mod coord { pub use crate::{cut::DatabaseId, line::Version}; }

#[path = "../../../rust/crates/reclaim/src/kernel_step.rs"]
pub mod kernel_step;
#[path = "../../../rust/crates/reclaim/src/unneeded.rs"]
mod unneeded;
#[path = "../../../rust/crates/reclaim/src/condemned.rs"]
mod condemned;
#[path = "../../../rust/crates/reclaim/src/ring_end.rs"]
mod ring_end;
#[path = "../../../rust/crates/reclaim/src/family_end.rs"]
mod family_end;
#[path = "../../../rust/crates/log/src/database_scope/key_step.rs"]
pub mod key_step;
#[path = "../../../rust/crates/log/src/database_scope/older_keys.rs"]
pub mod older_keys;

mod laws;

fn main() {}
