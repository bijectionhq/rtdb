// What a writer decides after a replay does not depend on where the replay began (`rtdb_log::signed_time::WitnessedTime`).
//
// `Committed` folds each witness of a frame by `newest_fact::fold`, and its head takes the answer by `HeadWitness::witness`.
// It starts with no fact. Every head that takes another's place keeps its bound: that is the contract of
// `rtdb_tx::transact::held` in the area `decided_once`, whose `keep` is `HeadState::keeping_witness_of`. A frame that is
// refused gives both back (`ApplyCandidate`). So the runs below are all that happens to the two.
use crate::newest_fact::{bound_of, covered, fold, low_of};
use crate::replayed::{floor, within};
use crate::timestamp::Timestamp;
use crate::witness::{combine, covering, HeadWitness};
use vstd::prelude::*;

verus! {

/// What the two readers of the seat's bound answer: the time of `WriterCore::reservation_now`, which ends lapsed turns and
/// whose `wall` is the one that `SeatedLog::lapse_time` answers, and
/// whether `Authority::prepare_inner` refuses an append because its `admit_before` has passed.
pub open spec fn answers(lower: Option<i64>, wall: i64, admit_before: i64) -> (i64, bool) {
    let known = match lower { Some(lower) => lower, None => i64::MIN };
    (if wall >= known { wall } else { known }, known >= admit_before)
}

/// The bound of a head that held `bound` and folded the witnesses with the lower bounds `lows`.
pub open spec fn after(bound: Option<Timestamp>, lows: Seq<i64>) -> Option<Timestamp>
    decreases lows.len(),
{
    if lows.len() == 0 { bound } else { combine(after(bound, lows.drop_last()), Timestamp(lows.last())) }
}

pub open spec fn micros(bound: Option<Timestamp>) -> Option<i64> {
    match bound { Some(bound) => Some(bound.0), None => None }
}

/// In the runs below a fact is its own lower bound.
pub open spec fn itself() -> spec_fn(i64) -> int { |low: i64| low as int }

fn later_of(held: i64, next: i64) -> (out: i64)
    ensures out == if held >= next { held } else { next },
{
    if held >= next { held } else { next }
}

/// A replay that began with the fact `newest` and with a head that held `head`, over frames whose witnesses have the lower
/// bounds `lows`. It keeps no fact that is later than the bound of its head, and the head's bound follows from the bound it
/// began with and the frames alone.
pub fn a_replay_keeps_no_fact_beyond_its_head(newest: Option<i64>, head: HeadWitness, lows: &[i64]) -> (out: (Option<i64>, HeadWitness))
    requires
        within(newest, micros(head.0)),
    ensures
        within(out.0, micros(out.1.0)),
        out.1.0 == after(head.0, lows@),
        covering(out.1.0, head.0),
{
    let ghost began = head.0;
    let mut newest = newest;
    let mut head = head;
    let mut read = 0usize;
    proof { assert(lows@.take(0) =~= Seq::<i64>::empty()); }
    while read < lows.len()
        invariant
            read <= lows@.len(),
            within(newest, micros(head.0)),
            head.0 == after(began, lows@.take(read as int)),
            covering(head.0, began),
        decreases lows@.len() - read,
    {
        let low = lows[read];
        let ghost before = newest;
        proof {
            assert(lows@.take(read + 1).drop_last() =~= lows@.take(read as int));
            assert(lows@.take(read + 1).last() == low);
            assert(covered(low_of(newest, itself()), bound_of(head.0)));
            assert(crate::newest_fact::bounds(later_of, before, low, low, itself()));
        }
        let bound = fold(&mut newest, head.0, low, low, later_of);
        head.witness(bound);
        proof {
            assert(head.0 == combine(after(began, lows@.take(read as int)), Timestamp(low)));
        }
        read = read + 1;
    }
    proof { assert(lows@.take(lows@.len() as int) =~= lows@); }
    (newest, head)
}

/// The promotion of a writer's own group threads the bound through every frame and raises the metadata `last` of the last
/// write to it once (`TransactState::adopt_staged_group`). No kept fact is later than that head either.
pub fn a_promoted_group_keeps_no_fact_beyond_its_head(
    newest: Option<i64>, held: Option<Timestamp>, last: HeadWitness, lows: &[i64],
) -> (out: (Option<i64>, HeadWitness))
    requires
        within(newest, micros(held)),
    ensures
        within(out.0, micros(out.1.0)),
        covering(out.1.0, held),
        covering(out.1.0, last.0),
{
    let (newest, bound) = a_replay_keeps_no_fact_beyond_its_head(newest, HeadWitness(held), lows);
    let mut last = last;
    if let Some(lo) = bound.0 { last.witness(lo); }
    (newest, last)
}

/// No decision depends on what a replay may miss. A log has the witnesses `rooted`, which a root covers, and then `above`.
/// One replay reads the whole log from a head that held `born`. The other opens the root, whose head holds the same bound,
/// and reads only `above`, so it may keep an older fact or none. Both writers go on from the same lower bound, so for every
/// wall clock and every deadline they answer alike.
pub fn no_decision_depends_on_what_a_replay_may_miss(born: HeadWitness, rooted: &[i64], above: &[i64]) -> (out: (Option<i64>, Option<i64>))
    ensures
        out.0 == out.1,
        forall|wall: i64, admit_before: i64| #[trigger] answers(out.0, wall, admit_before) == answers(out.1, wall, admit_before),
{
    let (newest, root) = a_replay_keeps_no_fact_beyond_its_head(None, born, rooted);
    let (whole, whole_head) = a_replay_keeps_no_fact_beyond_its_head(newest, HeadWitness(root.0), above);
    let (cut, cut_head) = a_replay_keeps_no_fact_beyond_its_head(None, root, above);
    let whole_bound = match whole_head.0 { Some(bound) => Some(bound.0), None => None };
    let cut_bound = match cut_head.0 { Some(bound) => Some(bound.0), None => None };
    (floor(whole, whole_bound), floor(cut, cut_bound))
}

/// A writer that goes on after a replay forgets neither bound that the replay knew.
pub fn a_takeover_forgets_no_time(fact: Option<i64>, head: Option<i64>) -> (out: Option<i64>)
    ensures
        fact matches Some(fact) ==> (out matches Some(out) && out >= fact),
        head matches Some(head) ==> (out matches Some(out) && out >= head),
        out is None ==> fact is None && head is None,
{
    floor(fact, head)
}

}
