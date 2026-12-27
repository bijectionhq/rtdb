#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client/src/interests/state/state_step.rs"]
mod state_step;
#[path = "../../../rust/crates/client/src/feed/shared/shared_step.rs"]
mod shared_step;
#[path = "../../../rust/crates/typed-model/src/view/view_step.rs"]
mod view_step;
#[path = "../../../rust/crates/embedded/src/upkeep/upkeep_step.rs"]
mod upkeep_step;
#[path = "../../../rust/crates/log/src/head_annex/head_annex_w39_step.rs"]
mod head_annex_w39_step;
#[path = "../../../rust/crates/adapter-services/src/admin/cell_operator/order_step.rs"]
mod order_step;

mod laws;

fn main() {}
