#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/embedded/src/archive/archive_step.rs"]
mod archive_step;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/join_read/join_read_step.rs"]
mod join_read_step;
#[path = "../../../rust/crates/unit-store/src/lineage/settled_children/settled_children_step.rs"]
mod settled_children_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/failover/failover_w40_step.rs"]
mod failover_w40_step;
#[path = "../../../rust/crates/adapter-api/src/typed/submit_stream/submit_stream_w40_step.rs"]
mod submit_stream_w40_step;

mod laws;

fn main() {}
