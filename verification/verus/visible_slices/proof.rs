#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/index/src/derive/coverage.rs"]
pub mod coverage;

#[path = "../../../rust/crates/index/src/derive/timeline.rs"]
pub mod timeline;

#[path = "../../../rust/crates/fold-persisted/src/persisted/visible/start.rs"]
pub mod start;

#[path = "../../../rust/crates/catalog/src/cold_manifest/standing.rs"]
pub mod standing;

#[path = "../../../rust/crates/typed/src/changes/window_step.rs"]
pub mod window_step;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;

#[path = "../../../rust/crates/value/src/time/event_order.rs"]
mod event_order;

#[path = "../primary_walk/page_statement.rs"]
mod page_statement;

mod laws;

fn main() {}
