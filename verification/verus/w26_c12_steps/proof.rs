#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/order/number_step.rs"]
mod number_step;
#[path = "../../../rust/crates/domain/src/admission_step.rs"]
mod admission_step;
#[path = "../../../rust/crates/geometry/src/exact_step.rs"]
mod exact_step;
#[path = "../../../rust/crates/lineage/src/lineage/split_history_step.rs"]
mod split_history_step;
#[path = "../../../rust/crates/tx/src/text_room_step.rs"]
mod text_room_step;
#[path = "../../../rust/crates/typed-model/src/read/answer_charge_step.rs"]
mod answer_charge_step;

mod laws;

fn main() {}
