#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-server/src/protocol/release_step.rs"]
mod release_step;
#[path = "../../../rust/crates/erasure/src/passes/collection/last_word_step.rs"]
mod last_word_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/store_step.rs"]
mod store_step;
#[path = "../../../rust/crates/session/src/settings/known_step.rs"]
mod known_step;
#[path = "../../../rust/crates/typed/src/series_frames_step.rs"]
mod series_frames_step;
#[path = "../../../rust/crates/cell-records/src/records/due_reports_step.rs"]
mod due_reports_step;

mod laws;

fn main() {}
