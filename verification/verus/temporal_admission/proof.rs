#![feature(proc_macro_hygiene)]

mod laws;
#[path = "../../../rust/crates/fold-core/src/temporal/event_step.rs"]
mod production;

fn main() {}

#[cfg(not(verus_keep_ghost))]
const CORRESPONDENCE: &[&str] = &[
    include_str!("../../../rust/crates/query/src/scan.rs"),
    include_str!("../../../rust/crates/fold-persisted/src/read.rs"),
    include_str!("../../../rust/crates/fold-persisted/src/read/capture.rs"),
    include_str!("../../../rust/crates/session/src/connection/placed_write.rs"),
    include_str!("../../../rust/crates/tx/src/transact/decide.rs"),
    include_str!("../../../rust/crates/tx/src/transact/state.rs"),
    include_str!("../../../rust/crates/tx/src/time.rs"),
    include_str!("../../../rust/crates/tx/src/decide.rs"),
    include_str!("../../../rust/crates/writer/src/speculation.rs"),
    include_str!("../../../rust/crates/writer/src/pipeline/writer.rs"),
    include_str!("../../../rust/crates/writer/src/pipeline/writer/decisions.rs"),
    include_str!("../../../rust/crates/writer/src/pipeline/writer/submission.rs"),
];
