#![feature(proc_macro_hygiene)]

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

mod laws;

fn main() {}
