#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;
extern crate self as rtdb_changes;

#[path = "../../../rust/crates/changes/src/changes/erase_notice.rs"]
mod erase_notice;

#[path = "../../../rust/crates/query/src/changes/past_restore.rs"]
mod past_restore;

mod laws;

pub(crate) mod changes {
    pub(crate) use crate::erase_notice;
    pub(crate) use crate::erase_notice::EraseNotice;
    pub(crate) use crate::erase_notice::ErasedRow;
}

fn main() {}
