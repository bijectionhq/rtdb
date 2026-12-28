#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/iam/src/acts.rs"]
mod acts;
use acts::Act;
#[path = "../../../rust/crates/iam/src/acts/acts_w43_step.rs"]
mod acts_w43_step;
#[path = "../../../rust/crates/iam/src/witness/witness_step.rs"]
mod witness_step;

#[path = "../../../rust/crates/storage-encoding/src/column_type.rs"]
mod column_type;
use column_type::{ColumnKind, EndWidth, KeyWidth};
#[path = "../../../rust/crates/storage-encoding/src/column_type/column_type_step.rs"]
mod column_type_step;
#[path = "../../../rust/crates/storage-encoding/src/column_type/column_type_w43_step.rs"]
mod column_type_w43_step;

mod laws;

fn main() {}
