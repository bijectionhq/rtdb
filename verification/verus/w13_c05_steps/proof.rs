#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/bloom/bloom_step.rs"]
mod bloom_step;
#[path = "../../../rust/crates/format/src/entity_history/entity_history_step.rs"]
mod entity_history_step;
#[path = "../../../rust/crates/format/src/page_directory/page_directory_step.rs"]
mod page_directory_step;
#[path = "../../../rust/crates/format/src/page_limit/footprint.rs"]
mod footprint;
#[path = "../../../rust/crates/cow-tree/src/cow_page/cow_page_step.rs"]
mod cow_page_step;
#[path = "../../../rust/crates/format/src/statistics/statistics_step.rs"]
mod statistics_step;
#[path = "../../../rust/crates/fold-persisted/src/live/rows/rows_step.rs"]
mod rows_step;

mod laws;

fn main() {}
