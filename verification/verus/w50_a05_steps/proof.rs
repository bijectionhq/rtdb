#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/adapter-services/src/data/service_w50_step.rs"]
mod data_service_w50_step;
#[path = "../../../rust/crates/adapter-services/src/data/adapter/change_feed_w50_step.rs"]
mod change_feed_w50_step;

mod laws;

fn main() {}
