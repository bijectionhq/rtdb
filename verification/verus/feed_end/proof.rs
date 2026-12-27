#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;

#[path = "../../../rust/crates/typed-model/src/changes/delivery.rs"]
mod delivery;

#[path = "../../../rust/crates/typed-model/src/changes/erase_marks.rs"]
mod erase_marks;

#[path = "../../../rust/crates/typed-model/src/changes/erase_notice.rs"]
mod erase_notice;

#[path = "../../../rust/crates/typed-model/src/changes/feed_end.rs"]
mod feed_end;

#[path = "../../../rust/crates/typed-engine/src/changes/past_restore.rs"]
mod past_restore;

mod laws;

pub(crate) mod changes {
    pub(crate) use crate::erase_notice;
    pub(crate) use crate::erase_notice::EraseNotice;
    pub(crate) use crate::erase_notice::ErasedRow;
}

fn main() {}
