// What the time rules of a session's claim give (Lean `RTDB.Writer.SessionClaim`).
use crate::claim_step::{self, boundary, crosses_boundary, later, stands, taken_since, unchanged, EraseSeen, Judged, Seen};
use crate::liveness::live;
use vstd::prelude::*;

verus! {

fn a_missed_resolution_consumes_no_key(digest: bool, single: bool, empty: bool, unknown: bool, local: bool, reason: u64) {
    let resolution = claim_step::resolution(digest, single, empty);
    let no_key = claim_step::answer_only(false, resolution, true);
    let committed = claim_step::answer_only(false, resolution, false);
    assert(no_key <==> digest && single && empty);
    assert(!committed);
    if resolution {
        match claim_step::failed_claim(unknown, local, reason) {
            Ok(holds) => assert(!holds && unknown && local && no_key),
            Err(error) => assert(reason == error && (!unknown || !local)),
        }
    }
}

/// Without a boundary between the read and the commit, a version is valid at both instants or at neither.
pub fn a_quiet_span_shows_the_same_version(start: i64, end: i64, lower: i64, upper: i64)
    requires start <= end,
{
    if !crosses_boundary(start, end, lower, upper) {
        assert((lower <= start && start < upper) == (lower <= end && end < upper));
    }
}

/// The commit sees a row exactly where the read showed it, for every version of a claim that holds (Lean
/// `TimedRead.a_claim_that_holds_reads_the_same_rows`).
fn a_claim_that_holds_reads_the_same_rows(claim: &Judged, versions: &[Seen]) {
    if unchanged(claim, versions) {
        assert(forall|i: int| 0 <= i < versions@.len() ==> {
            let version = #[trigger] versions@[i];
            (version.lower <= claim.valid_at && claim.valid_at < version.upper && live(version.expires, claim.live_at))
                == (version.lower <= claim.now && claim.now < version.upper && live(version.expires, claim.now))
        });
    }
}

/// One version of a claimed row in the whole history: whether it stood at the claim's cut, whether it stands at the commit,
/// and what the head shows of the erase that took it, if one did.
pub struct Stored {
    pub seen: Seen,
    pub stood: bool,
    pub remains: bool,
    pub taken: Option<EraseSeen>,
}

pub open spec fn came_since(claim: Judged, version: Stored) -> bool {
    later(claim.position, claim.time, version.seen.written, version.seen.written_at)
}

pub open spec fn shown(version: Seen, standing: bool, valid_at: i64, live_at: i64) -> bool {
    standing && version.lower <= valid_at && valid_at < version.upper && live(version.expires, live_at)
}

/// A claim over a row is read reduced: only what stood at its cut and what was written since. Where it holds over that, and
/// no erase that the head shows came after the cut, the whole history shows the same rows at the commit as at the read. The
/// premise is that a version that stood and is gone was ended by a later write, or that the head shows the erase that took it.
proof fn a_claim_over_a_reduced_read_sees_every_change(claim: Judged, history: Seq<Stored>, read: Seq<Seen>)
    requires
        forall|k: int| 0 <= k < read.len() ==> stands(claim, #[trigger] read[k]),
        forall|i: int| 0 <= i < history.len() && ((#[trigger] history[i]).stood || came_since(claim, history[i]))
            ==> exists|k: int| 0 <= k < read.len() && #[trigger] read[k] == history[i].seen,
        forall|i: int| 0 <= i < history.len() && (#[trigger] history[i]).remains && !came_since(claim, history[i])
            ==> history[i].stood,
        forall|i: int| 0 <= i < history.len() && (#[trigger] history[i]).stood && !history[i].remains ==>
            (history[i].taken is Some && taken_since(claim.position, claim.time, history[i].taken->0))
                || exists|j: int| 0 <= j < history.len() && came_since(claim, #[trigger] history[j]),
        forall|i: int| 0 <= i < history.len() && (#[trigger] history[i]).taken is Some ==>
            !taken_since(claim.position, claim.time, history[i].taken->0),
    ensures
        forall|i: int| 0 <= i < history.len() ==>
            shown((#[trigger] history[i]).seen, history[i].stood, claim.valid_at, claim.live_at)
                == shown(history[i].seen, history[i].remains, claim.now, claim.now),
{
    assert forall|j: int| 0 <= j < history.len() implies !came_since(claim, #[trigger] history[j]) by {
        if came_since(claim, history[j]) {
            let k = choose|k: int| 0 <= k < read.len() && #[trigger] read[k] == history[j].seen;
            assert(stands(claim, read[k]));
        }
    }
    assert forall|i: int| 0 <= i < history.len() implies
        shown((#[trigger] history[i]).seen, history[i].stood, claim.valid_at, claim.live_at)
            == shown(history[i].seen, history[i].remains, claim.now, claim.now)
    by {
        assert(history[i].stood == history[i].remains);
        if history[i].stood {
            let k = choose|k: int| 0 <= k < read.len() && #[trigger] read[k] == history[i].seen;
            assert(stands(claim, read[k]));
        }
    }
}

/// A decision held the claim at its time `claim.now` and moves to `now`, before or after it. If the span between the two
/// times is quiet as well, the claim holds at `now` as if it were judged there first. `position` and `time` are the cut that
/// the decision was made over.
proof fn a_claim_that_moves_with_its_decision_holds_at_the_new_time(claim: Judged, position: u64, time: i64, now: i64, version: Seen)
    requires
        stands(claim, version),
        stands(Judged { position, time, live_at: claim.now, valid_at: claim.now, now }, version),
    ensures
        stands(Judged { now, ..claim }, version),
{
}

/// A claim judged once and judged again later misses no boundary: the two spans together are the whole span.
proof fn spans_compose(start: i64, split: i64, end: i64, lower: i64, upper: i64)
    requires start <= split <= end,
    ensures boundary(start, end, lower, upper) == (boundary(start, split, lower, upper) || boundary(split, end, lower, upper)),
{
}

}
