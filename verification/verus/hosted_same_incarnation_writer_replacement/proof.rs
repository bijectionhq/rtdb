#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/transact/publication.rs"]
mod publication;
#[path = "../../../rust/crates/tx/src/transact/store_writer/close_cut.rs"]
mod close_cut;
#[path = "../../../rust/crates/fold-core/src/writer_fence.rs"]
mod writer_fence;
#[path = "../../../rust/crates/fold-persisted/src/store/page.rs"]
mod page;
#[path = "../../../rust/crates/types/src/store/read/range.rs"]
mod range;
#[path = "../../../rust/crates/flight-sql/src/v1/store/read_reply.rs"]
mod read_reply;
#[path = "../../../rust/crates/fold-persisted/src/meta/visibility/winner.rs"]
mod winner;
#[path = "../hosted_held_event_page/laws.rs"]
mod producer;
#[path = "../hosted_held_visible_rows/laws.rs"]
mod visible;

mod laws;

fn main() {}
