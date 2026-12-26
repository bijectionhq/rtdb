//! Composition laws for the decisions used by the six production callers.

use crate::{due_reports_step, known_step, last_word_step, release_step, series_frames_step};
use crate::store_step::{RootPart, root_add, root_charge, root_excess};
use vstd::prelude::*;

verus! {

/// Only a frame that the stream let in leaves as a reply.
proof fn no_reply_leaves_without_its_frame<T, E>(frame: Option<Result<T, E>>)
    ensures release_step::took(frame) is Reply <==> frame is Some && frame->0 is Ok,
{
}

/// Whom an erase waits for does not depend on the order in which its lines are read.
proof fn waiting_ignores_the_order_of_lines(open: last_word_step::Open, one: last_word_step::Open, other: last_word_step::Open)
    ensures
        last_word_step::either(last_word_step::either(open, one), other)
            == last_word_step::either(last_word_step::either(open, other), one),
        last_word_step::either(last_word_step::none_open(), one) == one,
{
}

/// The issuer is never among its relatives.
proof fn the_issuer_is_no_relative(issuer: u128, named: Option<u128>)
    ensures last_word_step::other_than(issuer, named) != Some(issuer),
{
}

fn the_estimate_ignores_the_order_of_parts(held: usize, one: usize, other: usize) {
    let forward = root_add(root_add(held, one), other);
    let backward = root_add(root_add(held, other), one);
    assert(forward == backward);
    assert(forward == if held + one + other > usize::MAX { usize::MAX as int } else { held + one + other });
}

/// A removal always passes. Dropping a part cannot turn an admitted put into a refusal.
fn a_part_less_still_fits(held: usize, part: usize, limit: usize) {
    let total = root_add(held, part);
    let put = root_excess(Some(total), limit);
    let smaller = root_excess(Some(held), limit);
    let removal = root_excess(None, limit);
    assert(removal is None);
    assert(put is None ==> smaller is None);
    assert(put is Some <==> held + part > limit && limit < usize::MAX);
}

/// One time entry costs two span entries. Saturating either estimate preserves the equality.
fn both_counts_agree_where_neither_is_cut(times: usize) {
    let manifest = root_charge(RootPart::Manifest { times });
    let header = root_charge(RootPart::NamedEntry);
    let spans = root_charge(RootPart::EraseSpans { count: times });
    let equivalent = root_add(root_add(header, spans), spans);
    assert(manifest == equivalent);
}

fn headers_and_parts_survive_the_estimate(payload: usize, serialized: usize, bytes: usize) {
    let block = root_charge(RootPart::Block { payload });
    let mask = root_charge(RootPart::Mask { serialized });
    let edit = root_charge(RootPart::Edit);
    let field = root_charge(RootPart::SampleField { bytes });
    let storage = root_add(block, mask);
    let pending = root_add(edit, field);
    assert(storage == if 288 + payload + serialized > usize::MAX { usize::MAX as int } else { 288 + payload + serialized });
    assert(pending == if 208 + bytes > usize::MAX { usize::MAX as int } else { 208 + bytes });
}

/// A beginning of a beginning is one of the whole word.
proof fn beginnings_nest(whole: Seq<u8>, middle: Seq<u8>, part: Seq<u8>)
    requires known_step::starts(whole, middle), known_step::starts(middle, part),
    ensures known_step::starts(whole, part),
{
    assert forall|i: int| 0 <= i < part.len() implies #[trigger] part[i] == whole[i] by {
        assert(part[i] == middle[i]);
        assert(middle[i] == whole[i]);
    }
}

/// A name whose value has a bearing is never taken for another reason than its value.
proof fn no_list_excuses_a_bearing<T>(only: T, same: bool, kept: bool)
    ensures known_step::judged(Some((only, same)), kept) is Taken <==> same,
{
}

/// No frame ends past the last one.
proof fn the_last_frame_ends_last(next: Option<i64>)
    ensures series_frames_step::end_of(next) <= series_frames_step::end_of(None),
{
}

/// Nobody is told of a report that was applied to an ended database.
proof fn an_ended_database_applies_nothing<T, K>(landed: due_reports_step::Landed<T>, superseded: K)
    ensures due_reports_step::answer(true, landed, superseded) is Ignored,
{
}

}
