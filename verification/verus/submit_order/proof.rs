#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-engine/src/judge/arm.rs"]
mod arm;
#[path = "../../../rust/crates/typed-model/src/submit/order.rs"]
mod order;
#[path = "../../../rust/crates/typed-model/src/submit/page.rs"]
mod page;
mod laws;

fn main() {}
