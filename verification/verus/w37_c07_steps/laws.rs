//! Composition laws for the replies of a hosted database, the seat and the records of a served log, and the key of a request.

use crate::{
    answers_step::{self, Asked, Fate, Ruling, Said}, codec_step::{self, Shape}, idempotency_step, rule_step::{self, Ended, Room, Seat},
};
use vstd::prelude::*;

verus! {

/// A page that answers a read of one cut also answers a read of that cut or a later one.
proof fn an_exact_page_is_new_enough(version: u64, at: u64)
    requires answers_step::answers_at(Asked::Exact(version), at),
    ensures answers_step::answers_at(Asked::AtLeast(version), at),
{
}

/// Doubt about the key only takes from what is settled.
proof fn doubt_settles_nothing_more(said: Said)
    requires answers_step::settled(said, true),
    ensures answers_step::settled(said, false),
{
}

/// A failure under a doubted key is told as open, and so is a refusal of unknown effect that judges nothing.
proof fn an_open_outcome_is_never_told_as_final(lost: bool)
    ensures
        !answers_step::settled(Said::Failed, true),
        answers_step::fated(lost, true) != Fate::NotApplied,
{
}

/// A judgement is kept, whether or not the log holds it.
proof fn a_judgement_is_never_lost<T>(judged: T, recorded: bool)
    ensures
        answers_step::ruled(Some(judged), recorded) == Ruling::Recorded(judged)
            || answers_step::ruled(Some(judged), recorded) == Ruling::Unrecorded(judged),
{
}

/// Two batches one after the other end where one batch of both ends.
proof fn batches_leave_no_gap(next: u64, one: u64, other: u64, most: u64)
    requires
        one + other <= most,
        rule_step::placed(next, one, most) is Next,
        rule_step::placed(rule_step::placed(next, one, most)->Next_0, other, most) is Next,
    ensures
        rule_step::placed(rule_step::placed(next, one, most)->Next_0, other, most)
            == rule_step::placed(next, (one + other) as u64, most),
{
}

/// The seat goes past a batch only when a quorum acknowledged it, and an answer that proves nothing ends the seat.
proof fn only_an_acknowledged_batch_moves_the_seat(ended: Ended)
    ensures
        rule_step::left_by(ended) == Seat::Advance ==> ended == Ended::Acknowledged,
        rule_step::left_by(Ended::Unproved) == Seat::Gone,
{
}

/// What was written with the kind and the length of a shape is read as that shape.
proof fn a_written_shape_is_read_again(shape: Shape)
    ensures
        codec_step::shape_of(codec_step::kind_of(shape), codec_step::length_of(shape) as int) == Some(shape),
{
}

/// A record that lost or gained a byte has no shape of its kind.
proof fn a_cut_record_has_no_shape(shape: Shape, len: int)
    requires len != codec_step::length_of(shape),
    ensures codec_step::shape_of(codec_step::kind_of(shape), len) is None,
{
}

/// A key that has room for one more byte is still a key with it, whatever the byte is.
proof fn a_longer_key_is_still_a_key(bytes: Seq<u8>, more: u8, least: int, most: int)
    requires idempotency_step::names_request(bytes, least, most), bytes.len() < most,
    ensures idempotency_step::names_request(bytes.push(more), least, most),
{
    let k = choose|k: int| 0 <= k < bytes.len() && #[trigger] bytes[k] != 0;
    assert(bytes.push(more)[k] != 0);
}

}
