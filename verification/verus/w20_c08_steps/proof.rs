#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell-registers/src/records/control_members/control_members_step.rs"]
mod control_members_step;
#[path = "../../../rust/crates/storage-encoding/src/scalar_list/scalar_list_step.rs"]
mod scalar_list_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/section_read/paged/paged_step.rs"]
mod paged_step;
#[path = "../../../rust/crates/writer/src/pipeline/turns/turns_step.rs"]
mod turns_step;
#[path = "../../../rust/crates/format/src/trie/metadata/metadata_step.rs"]
mod metadata_step;
#[path = "../../../rust/crates/format/src/trie/published/version.rs"]
mod version;
#[path = "../../../rust/crates/query-operators/src/unnest/unnest_step.rs"]
mod unnest_step;

mod laws;

fn main() {}
