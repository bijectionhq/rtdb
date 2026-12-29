#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/evidence/answer/answer_step.rs"]
mod answer_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/suspension/suspension_step.rs"]
mod suspension_step;
#[path = "../../../rust/crates/unit-store/src/cache_budget/budget_step.rs"]
mod budget_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/replay/change_step.rs"]
mod change_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/wake/turn_step.rs"]
mod turn_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog_image/pages/read/read_step.rs"]
mod read_step;

mod laws;

fn main() {}
