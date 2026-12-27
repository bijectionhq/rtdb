#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/scoped_head/installed_keepers/pages/pages_step.rs"]
mod pages_step;
#[path = "../../../rust/crates/typed/src/read/read_w30_step.rs"]
mod read_w30_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/reader_w30_step.rs"]
mod reader_w30_step;
#[path = "../../../rust/crates/bitrot-scrubber/src/scrubber/scrubber_step.rs"]
mod scrubber_step;

mod laws;

fn main() {}
