#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/blob/src/read_lease/lease_step.rs"]
mod lease_step;
#[path = "../../../rust/crates/row-deadlines/src/member/member_step.rs"]
mod member_step;

mod laws;

fn main() {}
