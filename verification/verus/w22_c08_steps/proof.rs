#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/telemetry/src/metrics/carry_step.rs"]
mod carry_step;
#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/encounters/geodesic_step.rs"]
mod geodesic_step;
#[path = "../../../rust/crates/geometry/src/encounters/pieces.rs"]
mod pieces;
#[path = "../../../rust/crates/typed-model/src/bound/ledger_step.rs"]
mod ledger_step;
#[path = "../../../rust/crates/database/src/local_cut_step.rs"]
mod local_cut_step;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/restored_opening_step.rs"]
mod restored_opening_step;

mod laws;

fn main() {}
