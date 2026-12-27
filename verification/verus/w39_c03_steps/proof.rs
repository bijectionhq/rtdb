#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client-api/src/archive/custody/custody_step.rs"]
mod custody_step;
#[path = "../../../rust/crates/embedded/src/archive/archive_step.rs"]
mod archive_step;
#[path = "../../../rust/crates/database/src/feeds/join_read/join_read_step.rs"]
mod join_read_step;
#[path = "../../../rust/crates/lineage/src/lineage/settled_children/settled_children_step.rs"]
mod settled_children_step;

mod laws;

fn main() {}
