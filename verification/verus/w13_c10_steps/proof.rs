#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-services/src/cell/heads/route/pool_watch/pool_watch_step.rs"]
mod pool_watch_step;
#[path = "../../../rust/crates/adapter-services/src/data/adapter/change_feed/change_feed_step.rs"]
mod change_feed_step;
#[path = "../../../rust/crates/adapter-services/src/protocol/native/native_step.rs"]
mod native_step;
#[path = "../../../rust/crates/adapter-api/src/typed/rows/rows_step.rs"]
mod rows_step;
#[path = "../../../rust/crates/typed-model/src/read/arrow_rows_step.rs"]
mod arrow_rows_step;
#[path = "../../../rust/crates/geometry/src/topology/topology_step.rs"]
mod topology_step;
#[path = "../../../rust/crates/dr-recovery/src/family_head/recovery/image/image_step.rs"]
mod image_step;

mod laws;

fn main() {}
