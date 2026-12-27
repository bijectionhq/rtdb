#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/database_scope/release_step.rs"]
mod release_step;
#[path = "../../../rust/crates/log/src/unread/accounting.rs"]
pub(crate) mod accounting;
mod unread {
    pub(crate) use crate::accounting;
}
#[path = "../../../rust/crates/log/src/database_scope/keeper_release_step.rs"]
mod keeper_release_step;

#[path = "../../../rust/crates/log/src/lost_end_step.rs"]
mod lost_end_step;
#[path = "../../../rust/crates/grpc/src/status_step.rs"]
mod status_step;
#[path = "../../../rust/crates/wire/src/error_codec/foreign_step.rs"]
mod foreign_step;
#[path = "../../../rust/crates/cell/src/handoff_step.rs"]
mod handoff_step;

#[path = "../../../rust/crates/geometry/src/measurement_step.rs"]
mod measurement_step;

#[path = "../../../rust/crates/cell-records/src/seal_history/page_step.rs"]
mod seal_history_step;

mod laws;

fn main() {}
