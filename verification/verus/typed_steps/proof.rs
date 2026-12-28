#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-engine/src/erase/dated_work/earliest_end.rs"]
mod earliest_end;
#[path = "../../../rust/crates/typed-engine/src/submit/global_changes/page_cut.rs"]
mod page_cut;
#[path = "../../../rust/crates/typed-engine/src/submit/global_changes/resume.rs"]
mod resume;

mod laws;

fn main() {}
