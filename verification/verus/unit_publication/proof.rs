#![feature(proc_macro_hygiene)]

extern crate self as rtdb_blob;

#[path = "../../../rust/crates/blob/src/key/path.rs"]
mod path;
pub use path::ObjectKey;
#[path = "../../../rust/crates/blob/src/key/space.rs"]
mod space;
pub use space::FamilySpace;

#[path = "../../../rust/crates/unit-store/src/unit_name/family.rs"]
mod family;
mod unit_name {
    pub use crate::family::KeyFamily;
}

#[path = "../../../rust/crates/unit-store/src/digest_step.rs"]
mod digest_step;
#[path = "../../../rust/crates/unit-store/src/answer_step.rs"]
mod answer_step;
#[path = "../../../rust/crates/unit-store/src/publication/writer_kind.rs"]
mod writer_kind;

mod laws;

fn main() {}
