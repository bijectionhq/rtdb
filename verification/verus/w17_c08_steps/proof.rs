#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/typed/changes/changes_step.rs"]
mod changes_step;
#[path = "../../../rust/crates/adapter-feeds/src/read_tokens/read_tokens_step.rs"]
mod read_tokens_step;
#[path = "../../../rust/crates/query/src/sections/filter/cells/cells_step.rs"]
mod cells_step;
#[path = "../../../rust/crates/storage-encoding/src/calendar/calendar_step.rs"]
mod calendar_step;
#[path = "../../../rust/crates/format/src/trie/memory/memory_step.rs"]
mod memory_step;
#[path = "../../../rust/crates/lang/src/functions/search/search_step.rs"]
mod search_step;

mod laws;

fn main() {}
