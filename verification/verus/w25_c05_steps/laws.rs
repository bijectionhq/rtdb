//! Composition laws for the decisions used by the six production callers.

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
