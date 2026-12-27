#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/uring-shell/src/wal_driver_step.rs"]
mod wal_driver_step;
#[path = "../../../rust/crates/uring-shell/src/slab_step.rs"]
mod slab_step;
#[path = "../../../rust/crates/zone-maps/src/zonemap_step.rs"]
mod zonemap_step;
#[path = "../../../rust/crates/typed-memory/src/memory/family/transition/transition_w30_step.rs"]
mod transition_w30_step;

mod laws;

fn main() {}
