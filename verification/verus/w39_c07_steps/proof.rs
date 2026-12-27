#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/budget/budget_step.rs"]
mod budget_step;
#[path = "../../../rust/crates/log/src/settled_children/settled_children_step.rs"]
mod settled_children_step;

#[path = "../../../rust/crates/client/src/admin/messages/messages_w40_step.rs"]
mod messages_w40_step;
#[path = "../../../rust/crates/client/src/answers/answers_w40_step.rs"]
mod answers_w40_step;
#[path = "../../../rust/crates/client/src/answers/answers_step.rs"]
mod answers_step;
#[path = "../../../rust/crates/typed-model/src/series_axis.rs"]
mod series_axis;
#[path = "../../../rust/crates/typed-model/src/series_query/series_query_w40_step.rs"]
mod series_query_w40_step;

mod laws;

fn main() {}
