//! Composition of the production steps at their caller boundaries.

use vstd::prelude::*;
use crate::{body_step, decide_step, like_runs, like_step, peer_cache_server_step, verbs_step};

verus! {

proof fn framed_length(length: Seq<u8>, key: Seq<u8>, start: Seq<u8>, end: Seq<u8>)
    requires length.len() == 4, start.len() == 8, end.len() == 8,
    ensures peer_cache_server_step::ranged(peer_cache_server_step::prefix(length, key), start, end).len()
        == key.len() + 20,
{
}

proof fn only_loss_leaves_the_successor_undecided(end: verbs_step::End)
    ensures (verbs_step::refused(end) is Lost) <==> (end is Lost),
{
}

proof fn terminal_work_keeps_its_budget<S, B>(seal: S, budget: B)
    ensures verbs_step::authorized(seal, Some(budget)).right == Some(budget),
        verbs_step::authorized(seal, Some(budget)).seal == seal,
{
}

proof fn no_parking_seat_serves()
    ensures !verbs_step::serves(Some(verbs_step::Seat::Parking)), !verbs_step::serves(None),
{
}

proof fn a_literal_stays_exact_without_folding(wanted: char, ch: char)
    ensures
        like_step::mode(wanted, false) is Literal,
        like_runs::matches_next(like_runs::Place::Char(wanted), Some(ch)) <==> wanted == ch,
{
}

proof fn a_missed_pattern_or_scalar_cannot_succeed(place: like_runs::Place, pattern: char, ch: char)
    requires pattern != ch,
    ensures
        !like_runs::matches_next(place, None),
        !like_runs::matches_next(like_runs::Place::Char(pattern), Some(ch)),
{
}

proof fn only_a_write_can_bound_the_first_read<W, R, C>(source: decide_step::Source<W, R, C>)
    ensures (decide_step::bounded(source) is Some) <==> (decide_step::plan(source) is Write),
{
    match source {
        decide_step::Source::Write(_) => {},
        decide_step::Source::Publication => {},
        decide_step::Source::Resolution => {},
        decide_step::Source::HeldCopies => {},
        decide_step::Source::Router(_) => {},
        decide_step::Source::Calibration(_) => {},
    }
}

proof fn replay_is_the_only_progress_without_keys(awaits: bool)
    ensures decide_step::advances(0, awaits) <==> awaits,
{
}

proof fn the_empty_body_has_exactly_one_row()
    ensures body_step::row_due(0, 0), !body_step::row_due(0, 1),
{
}

proof fn a_nonempty_page_advances(left: usize, limit: usize, index: usize)
    requires left > 0, limit > 0,
    ensures body_step::row_due(left, index), 0 < body_step::width(left, limit) <= left,
{
}

}
