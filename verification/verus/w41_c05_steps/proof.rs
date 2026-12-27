#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/pipeline/erasure/hold/hold_w41_step.rs"]
mod hold_w41_step;
#[path = "../../../rust/crates/log/src/sealed_frame/sealed_frame_w41_step.rs"]
mod sealed_frame_w41_step;
#[path = "../../../rust/crates/value/src/zone_label/zone_label_w41_step.rs"]
mod zone_label_w41_step;
#[path = "../../../rust/crates/cell-registers/src/records/records_w41_step.rs"]
mod records_w41_step;
#[path = "../../../rust/crates/host/src/meters/key_home/key_home_w41_step.rs"]
mod key_home_w41_step;
#[path = "../../../rust/crates/row-deadline-store/src/lib_w41_step.rs"]
mod lib_w41_step;
#[path = "../../../rust/crates/tx/src/index_derive/index_derive_w41_step.rs"]
mod index_derive_w41_step;
#[path = "../../../rust/crates/typed-engine/src/suspension/recovery/recovery_w41_step.rs"]
mod recovery_w41_step;

mod laws;

fn main() {}
