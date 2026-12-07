#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/system_time.rs"]
mod production;

mod laws;
mod link_projection;

fn main() {}

#[cfg(not(verus_keep_ghost))]
const CORRESPONDENCE: &[&str] = &[
    include_str!("../../../rust/crates/tx/src/decision_clock.rs"),
    include_str!("../../../rust/crates/tx/src/time.rs"),
    include_str!("../../../rust/crates/tx/src/transact/pipeline.rs"),
    include_str!("../../../rust/crates/tx/src/transact/decide.rs"),
    include_str!("../../../rust/crates/tx/src/transact/funding.rs"),
    include_str!("../../../rust/crates/tx/src/transact/funding/appointment.rs"),
    include_str!("../../../rust/crates/resolve/src/resolver/writer_batch.rs"),
];
