#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/host-config/src/config/authentication_w35_step.rs"]
mod authentication_w35_step;
#[path = "../../../rust/crates/index-section/src/section/section_w35_step.rs"]
mod section_w35_step;
#[path = "../../../rust/crates/query/src/sections/text/text_w35_step.rs"]
mod text_w35_step;
#[path = "../../../rust/crates/storage-encoding/src/aligned_w35_step.rs"]
mod aligned_w35_step;

mod laws;

fn main() {}
