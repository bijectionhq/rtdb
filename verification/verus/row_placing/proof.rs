#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/id/placing.rs"]
mod placing;
#[path = "../../../rust/crates/storage-encoding/src/id/place.rs"]
mod place;
#[path = "../../../rust/crates/storage-encoding/src/id/placement_class.rs"]
mod placement_class;

mod laws;

fn main() {}
