#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/plan/src/apply_push.rs"]
pub mod apply_push;

#[path = "../../../rust/crates/plan/src/apply_shapes.rs"]
pub mod apply_shapes;

#[path = "../../../rust/crates/plan/src/join_push.rs"]
pub mod join_push;

#[path = "../../../rust/crates/plan/src/plan_shape.rs"]
pub mod plan_shape;

#[path = "../../../rust/crates/plan/src/test_stages.rs"]
pub mod test_stages;

fn main() {}
