#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/order/number_step.rs"]
mod number_step;
#[path = "../../../rust/crates/geometry/src/exact_step.rs"]
mod exact_step;
#[path = "../../../rust/crates/unit-store/src/lineage/split_history_step.rs"]
mod split_history_step;
#[path = "../../../rust/crates/tx/src/text_room_step.rs"]
mod text_room_step;
#[path = "../../../rust/crates/typed-model/src/read/answer_charge_step.rs"]
mod answer_charge_step;
#[path = "../../../rust/crates/typed-model/src/read/page_bytes.rs"]
mod page_bytes;
use page_bytes::AnswerCharge;

mod laws;

fn main() {}
