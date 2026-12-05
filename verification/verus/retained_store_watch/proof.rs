#![feature(proc_macro_hygiene)]

use vstd::prelude::*;

#[path = "../../../rust/crates/fold-persisted/src/store/stamp.rs"]
mod stamp;
#[path = "../../../rust/crates/fold-persisted/src/store/watch/decision.rs"]
mod decision;
#[path = "../../../rust/crates/fold-persisted/src/store/store_watch_window.rs"]
mod store_watch_window;

use decision::{StoreTouch, range_minimum};
use stamp::{big_endian, encode, fill, stamp_bytes};
use store_watch_window::{Cursor, admits_touch, cursor, retained_floor};

verus! {

fn finalized_key_preserves_partition_and_ordinal(
    mut key: Vec<u8>,
    offset: usize,
    micros: i64,
    position: u64,
    ordinal: u64,
) -> (finalized: Vec<u8>)
    requires key@.skip(offset as int) == Seq::new(16, |_: int| 0u8) + big_endian(ordinal),
        offset + 16 <= key@.len(),
    ensures finalized@ == key@.take(offset as int) + stamp_bytes(micros, position) + big_endian(ordinal),
{
    let ghost pending = key@;
    let bytes = encode(micros, position);
    fill(&mut key, offset, &bytes);
    proof {
        let zeros = Seq::new(16, |_: int| 0u8);
        let ordinal_bytes = big_endian(ordinal);
        vstd::seq_lib::lemma_seq_skip_of_skip(pending, offset as int, 16);
        vstd::seq_lib::lemma_seq_append_take_skip(zeros, ordinal_bytes, 16);
        assert(pending.skip(offset as int + 16) =~= ordinal_bytes);
    }
    key
}

fn earliest_touch_keeps_every_matching_request_ordinal() {
    let (position, stop) = range_minimum(11, 9, 8);
    assert(position == 9 && stop);
    let mut touch = StoreTouch { position: 11, matched_ranges: vec![0] };
    touch.record_ordinal(position, 1);
    touch.record_ordinal(12, 2);
    touch.record_ordinal(9, 3);
    assert(touch.position == 9 && touch.matched_ranges@ == seq![1usize, 3usize]);
    let admitted = admits_touch(8, 12, touch.position);
    assert(admitted);
}

fn tied_clock_uses_the_assigned_position_bytes() {
    let earlier = encode(-17, 255);
    let later = encode(-17, 256);
    assert(earlier@.take(8) =~= later@.take(8));
    assert((255u64 >> 8u64) as u8 == 0 && (256u64 >> 8u64) as u8 == 1) by (bit_vector);
    assert(255u64 as u8 == 255 && 256u64 as u8 == 0) by (bit_vector);
    assert(earlier@[14] == 0 && later@[14] == 1);
    assert(earlier@[15] == 255 && later@[15] == 0);
}

fn snapshot_window_preserves_cursor_and_reply_bounds() {
    let floor = retained_floor(6, 8);
    let below_floor = cursor(true, 7, floor, 12);
    let foreign = cursor(false, 8, floor, 12);
    let ahead = cursor(true, 13, floor, 12);
    let at_floor = cursor(true, 8, floor, 12);
    let at_head = admits_touch(8, 12, 12);
    let at_cursor = admits_touch(8, 12, 8);
    let past_head = admits_touch(8, 12, 13);
    assert(matches!(below_floor, Cursor::Expired));
    assert(matches!(foreign, Cursor::Expired));
    assert(matches!(ahead, Cursor::Ahead));
    assert(matches!(at_floor, Cursor::Retained));
    assert(at_head && !at_cursor && !past_head);
}

}
