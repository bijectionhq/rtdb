#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_effects;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/effects/src/actor/exclusive.rs"]
pub mod exclusive;
pub mod actor { pub use crate::exclusive; }
#[path = "../../../rust/crates/storage-encoding/src/time/event_op.rs"]
pub mod event_op;
pub mod time { pub use crate::event_op::EventOp; }

#[path = "../../../rust/crates/maintenance/src/compact/same_time_step.rs"]
pub mod same_time_step;
pub mod compact { pub use crate::same_time_step; }
#[path = "../../../rust/crates/maintenance/src/compact/cohort_step.rs"]
mod cohort_step;
#[path = "../../../rust/crates/maintenance/src/compact/resolution_step.rs"]
mod resolution_step;
#[path = "../../../rust/crates/maintenance/src/compact/visit_step.rs"]
mod visit_step;
#[path = "../../../rust/crates/maintenance/src/compact/merge_step.rs"]
mod merge_step;
#[path = "../../../rust/crates/maintenance/src/compact/step/row_step.rs"]
mod row_step;

#[path = "../../../rust/crates/storage-encoding/src/zone/yearly/yearly_step.rs"]
mod yearly_step;
#[path = "../../../rust/crates/auth/src/oidc/jwt/jwt_step.rs"]
mod jwt_step;
#[path = "../../../rust/crates/frame-evidence/src/frame_header/idle/rounds_step.rs"]
mod rounds_step;
#[path = "../../../rust/crates/cell-custody/src/logkeeper_logs/settling.rs"]
mod settling;

#[path = "../../../rust/crates/typed-engine/src/submit/global_changes/page_cut.rs"]
mod page_cut;
#[path = "../../../rust/crates/typed-engine/src/submit/global_changes/resume.rs"]
mod resume;
#[path = "../../../rust/crates/typed-engine/src/submit/global_changes/page_step.rs"]
mod page_step;

mod laws;

fn main() {}
