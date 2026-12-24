#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/changes/delivery.rs"]
mod delivery;

#[path = "../../../rust/crates/typed/src/changes/erase_marks.rs"]
mod erase_marks;

#[path = "../../../rust/crates/typed/src/changes/erase_notice.rs"]
mod erase_notice;

#[path = "../../../rust/crates/typed/src/changes/feed_end.rs"]
mod feed_end;

#[path = "../../../rust/crates/typed/src/changes/past_restore.rs"]
mod past_restore;

mod laws;

fn main() {}
