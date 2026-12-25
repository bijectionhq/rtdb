#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/plan/src/apply_push.rs"]
pub mod apply_push;

#[path = "../../../rust/crates/plan/src/join_push.rs"]
pub mod join_push;

#[path = "../../../rust/crates/plan/src/one_page.rs"]
pub mod one_page;

#[path = "../../../rust/crates/plan/src/plan_shape.rs"]
pub mod plan_shape;

#[path = "../../../rust/crates/plan/src/row_need.rs"]
pub mod row_need;

#[path = "../../../rust/crates/plan/src/rule_shapes.rs"]
pub mod rule_shapes;

#[path = "../../../rust/crates/plan/src/selection_step.rs"]
pub mod selection_step;

#[path = "../../../rust/crates/plan/src/test_places.rs"]
pub mod test_places;

#[path = "../../../rust/crates/plan/src/test_stages.rs"]
pub mod test_stages;

fn main() {}
