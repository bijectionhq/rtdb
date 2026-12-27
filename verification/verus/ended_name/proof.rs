#![feature(proc_macro_hygiene)]

extern crate self as rtdb_head_look;

#[path = "../../../rust/crates/head-look/src/told_end.rs"]
pub mod told_end;

#[path = "../../../rust/crates/cell-registers/src/ended_name.rs"]
pub mod ended_name;

mod laws;

fn main() {}
