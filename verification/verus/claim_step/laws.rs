// What the time rules of a session's claim give (Lean `RTDB.Writer.SessionClaim`).
use crate::claim_step::{boundary, crosses_boundary, unchanged, Judged, Seen};
use crate::liveness::live;
use vstd::prelude::*;

verus! {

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

/// A claim judged once and judged again later misses no boundary: the two spans together are the whole span.
proof fn spans_compose(start: i64, split: i64, end: i64, lower: i64, upper: i64)
    requires start <= split <= end,
    ensures boundary(start, end, lower, upper) == (boundary(start, split, lower, upper) || boundary(split, end, lower, upper)),
{
}

}
