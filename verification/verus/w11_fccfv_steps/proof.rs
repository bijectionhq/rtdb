#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/catalog/src/trie_catalog_step.rs"]
mod trie_catalog_step;
#[path = "../../../rust/crates/columnar/src/values_step.rs"]
mod values_step;
#[path = "../../../rust/crates/fold-persisted/src/history/text_epochs/text_epochs_step.rs"]
mod text_epochs_step;
#[path = "../../../rust/crates/fold-persisted/src/live/state/index_step.rs"]
mod index_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog_image/pages/root_step.rs"]
mod root_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog_image/pages/pages_step.rs"]
mod pages_step;
#[path = "../../../rust/crates/storage-encoding/src/ordered_step.rs"]
mod ordered_step;
#[path = "../../../rust/crates/ipc/src/canonical_step.rs"]
mod canonical_step;

#[path = "../../../rust/crates/fold-persisted/src/history/text_epochs/erase_path.rs"]
mod erase_path;

mod laws;

fn main() {}
