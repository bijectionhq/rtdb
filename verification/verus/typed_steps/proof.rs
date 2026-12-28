#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/tens.rs"]
pub mod tens;

#[path = "../../../rust/crates/scalar/src/whole_part.rs"]
pub mod whole_part;

#[path = "../../../rust/crates/typed-engine/src/erase/dated_work/earliest_end.rs"]
mod earliest_end;
#[path = "../../../rust/crates/typed-engine/src/submit/global_changes/page_cut.rs"]
mod page_cut;
#[path = "../../../rust/crates/typed-engine/src/submit/global_changes/resume.rs"]
mod resume;
#[path = "../../../rust/crates/typed-model/src/operators/query/window/recharge.rs"]
mod recharge;
#[path = "../../../rust/crates/typed-model/src/query/tuple_expr/rescale.rs"]
mod rescale;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/seed_tranche.rs"]
mod seed_tranche;
#[path = "../../../rust/crates/typed-model/src/operators/query/join_chain/stage.rs"]
mod stage;

mod laws;

fn main() {}
