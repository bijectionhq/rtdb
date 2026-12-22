#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/maintained/window_step.rs"]
pub mod window_step;

pub mod window_maps;

#[path = "../../../rust/crates/typed/src/maintained/window.rs"]
mod production;

mod laws;

fn main() {}
