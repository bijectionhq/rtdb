#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/judge/arm.rs"]
mod arm;
#[path = "../../../rust/crates/typed/src/submit/guard_order.rs"]
mod guard_order;
#[path = "../../../rust/crates/typed/src/submit/order.rs"]
mod order;
#[path = "../../../rust/crates/typed/src/submit/page.rs"]
mod page;
mod laws;

fn main() {}
