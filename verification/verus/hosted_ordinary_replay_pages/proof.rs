#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/db/src/journal/replay_order.rs"]
mod replay_order;
#[path = "../../../rust/crates/tx/src/transact/publication.rs"]
mod publication;
#[path = "../../../rust/crates/index/src/branches/store/effect_key.rs"]
mod effect_key;
#[path = "../../../rust/crates/index/src/branches/store/replayed_row.rs"]
mod replayed_row;
#[path = "../../../rust/crates/index/src/branches/store/page.rs"]
mod page;
#[path = "../../../rust/crates/index/src/branches/store/range.rs"]
mod range;
#[path = "../../../rust/crates/flight-sql/src/v1/store/read_reply.rs"]
mod read_reply;
#[path = "../../../rust/crates/index/src/branches/winner.rs"]
mod winner;
#[path = "../hosted_held_event_page/laws.rs"]
mod producer;
#[path = "../hosted_held_visible_rows/laws.rs"]
mod visible;

#[path = "../hosted_held_index_apply/laws.rs"]
mod apply;
#[path = "../../../rust/crates/db/src/commissioning/entry.rs"]
mod entry;
#[path = "../../../rust/crates/db/src/journal/record_frame.rs"]
mod record_frame;
#[path = "../hosted_ordinary_record_opening/laws.rs"]
mod opening;

#[path = "../hosted_ordinary_replay_prefix/laws.rs"]
mod finite;
#[path = "../../../rust/crates/tx/src/transact/store_writer/close_cut.rs"]
mod close_cut;
#[path = "../../../rust/crates/index/src/branches/store/writer_fence.rs"]
mod writer_fence;
#[path = "../hosted_same_incarnation_writer_replacement/laws.rs"]
mod replacement;

#[path = "../hosted_ordinary_multikey_replay/laws.rs"]
mod multikey;

mod laws;

fn main() {}
