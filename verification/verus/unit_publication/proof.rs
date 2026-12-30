#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_blob;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/object/path.rs"]
pub mod key_path;
pub mod object { pub use crate::key_path as path; }
#[path = "../../../rust/crates/unit-contract/src/key/path.rs"]
mod path;
pub use path::ObjectKey;
#[path = "../../../rust/crates/unit-contract/src/key/space.rs"]
mod space;
pub use space::FamilySpace;

#[path = "../../../rust/crates/unit-contract/src/unit_name/family.rs"]
mod family;
mod unit_name {
    pub use crate::family::KeyFamily;
}

#[path = "../../../rust/crates/blob/src/digest_step.rs"]
mod digest_step;
#[path = "../../../rust/crates/unit-store/src/answer_step.rs"]
mod answer_step;
#[path = "../../../rust/crates/unit-contract/src/writer_kind.rs"]
mod writer_kind;

mod laws;

fn main() {}
