#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/custody_observation.rs"]
mod custody_observation;
#[path = "../../../rust/crates/adapter-api/src/evidence/edep/edep_opening_step.rs"]
mod edep_opening_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/edep/edep_step.rs"]
mod edep_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/reads/reads_step.rs"]
mod reads_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/loss/loss_step.rs"]
mod loss_step;
#[path = "../../../rust/crates/cell/src/head_access/ended/ended_step.rs"]
mod ended_step;
#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/buckets/bucket_ledger_step.rs"]
mod bucket_ledger_step;
#[path = "../../../rust/crates/value/src/column_type.rs"]
mod column_type;
// It names the types of a column by its parent, which is this root here.
#[path = "../../../rust/crates/value/src/column_type/column_type_step.rs"]
mod column_type_step;

use column_type::{ColumnKind, EndWidth, KeyWidth};

mod laws;

fn main() {}
