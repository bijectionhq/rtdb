#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/query/src/scan/open/open_w51_step.rs"]
mod open_w51_step;
#[path = "../../../rust/crates/typed-model/src/read/series/series_w50_step.rs"]
mod series_w50_step;

mod laws;

fn main() {}
