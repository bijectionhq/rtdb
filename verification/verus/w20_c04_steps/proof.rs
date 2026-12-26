#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/sql/src/expression/expression_step.rs"]
mod expression_step;
#[path = "../../../rust/crates/sql/src/expression/lowering_step.rs"]
mod lowering_step;
#[path = "../../../rust/crates/adapter-server/src/cell/lifecycle/loss_holds/loss_step.rs"]
mod loss_step;
#[path = "../../../rust/crates/blob/src/read_lease/lease_step.rs"]
mod lease_step;
#[path = "../../../rust/crates/row-deadlines/src/member/member_step.rs"]
mod member_step;

#[path = "../../../rust/crates/database/src/feeds/line_point.rs"]
mod line_point;
#[path = "../../../rust/crates/database/src/retained_batches/batch_step.rs"]
mod batch_step;

mod laws;

fn main() {}
