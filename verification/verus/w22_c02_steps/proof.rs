#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-engine/src/read/held/held_step.rs"]
mod held_step;
#[path = "../../../rust/crates/log/src/scoped_head/installed_keepers/keepers_step.rs"]
mod keepers_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/series_masks/masks_step.rs"]
mod masks_step;
#[path = "../../../rust/crates/unit-store/src/scoped_path/scoped_path_step.rs"]
mod scoped_path_step;
#[path = "../../../rust/crates/fold-persisted/src/history/text_sample/text_sample_step.rs"]
mod text_sample_step;
#[path = "../../../rust/crates/typed-memory/src/durable/writer/writer_step.rs"]
mod writer_step;

mod laws;

fn main() {}
