// Why a read may skip a manifest of the cold archive by the caps of its newest run alone (`persisted/cold_manifests.rs`).
// The runs of a manifest have different coordinates, so a cap could hold an older one and not the newest.
use crate::fork_cap::{admitted, stands as stand_for, ForkCap};
use crate::standing::{may_stand, recorded, Standing};
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// What the two checks leave of the caps of a head for one manifest whose newest run ends at `newest`. A cap was applied to
/// each run before it entered the archive (`HeadState::check_cold_archive`), or it was born over the whole archive
/// (`ColdArchiveIndex::lies_under`).
pub open spec fn whole(caps: Seq<ForkCap>, was_applied: spec_fn(int) -> bool, newest: u64) -> bool {
    forall|i: int| 0 <= i < caps.len() && !#[trigger] was_applied(i) ==> newest <= caps[i].at
}

/// The version of a run is the one an instant shows at a cut. A cap that is not yet applied hides a version that closed it.
pub open spec fn shown(version: Standing, at: i64, cut: i64, caps: Seq<ForkCap>, was_applied: spec_fn(int) -> bool) -> bool {
    &&& version.from <= cut
    &&& at < version.valid_to
    &&& cut < version.closed
        || exists|i: int| 0 <= i < caps.len() && !#[trigger] was_applied(i) && caps[i].system_time.0 < version.closed
}

proof fn each_admits(caps: Seq<ForkCap>, n: int, capped_at: u64, time: Timestamp, position: u64, i: int)
    requires admitted(caps, n, capped_at, time, position), 0 <= i < n <= caps.len(), capped_at <= caps[i].at,
    ensures caps[i].admits(time, position),
    decreases n,
{
    if i < n - 1 { each_admits(caps, n - 1, capped_at, time, position, i); }
}

/// The one cap that stands for several is no later than any of them.
proof fn no_later(found: ForkCap, caps: Seq<ForkCap>, capped_at: u64, i: int)
    requires stand_for(Some(found), caps, caps.len() as int, capped_at), 0 <= i < caps.len(), capped_at <= caps[i].at,
    ensures found.system_time.0 <= caps[i].system_time.0,
{
    assert(found.admits(found.system_time, 0));
    assert(admitted(caps, caps.len() as int, capped_at, found.system_time, 0));
    each_admits(caps, caps.len() as int, capped_at, found.system_time, 0, i);
}

/// COLD-SKIP-1. A manifest that is skipped by the caps of its newest run has no version, in any of its runs, that the read
/// would show. `least_from` and `recency` are the bounds that the summary holds for all its runs.
pub fn a_skipped_manifest_shows_nothing(
    caps: &[ForkCap], newest: u64, least_from: i64, recency: i64, from: i64, to: i64,
    Ghost(was_applied): Ghost<spec_fn(int) -> bool>,
) -> (opened: bool)
    requires whole(caps@, was_applied, newest),
    ensures
        !opened ==> forall|version: Standing, at: i64, cut: i64|
            recorded(version, least_from, recency) && from <= at && from <= cut <= to
                ==> !#[trigger] shown(version, at, cut, caps@, was_applied),
{
    let cap = ForkCap::tightest(caps, newest);
    let time = match cap { Some(cap) => Some(cap.system_time.0), None => None };
    let opened = may_stand(least_from, recency, from, to, time);
    proof {
        if !opened {
            assert forall|version: Standing, at: i64, cut: i64|
                recorded(version, least_from, recency) && from <= at && from <= cut <= to
                    implies !#[trigger] shown(version, at, cut, caps@, was_applied) by {
                assert(!crate::standing::stands(version, at, cut, time));
                if shown(version, at, cut, caps@, was_applied) && cut >= version.closed {
                    let i = choose|i: int| 0 <= i < caps@.len() && !#[trigger] was_applied(i)
                        && caps@[i].system_time.0 < version.closed;
                    assert(newest <= caps@[i].at);
                    assert(cap is Some);
                    no_later(cap.unwrap(), caps@, newest, i);
                    assert(crate::standing::stands(version, at, cut, time));
                }
            }
        }
    }
    opened
}

/// COLD-SKIP-2. A later cap that holds the newest run holds every run, and one that the archive does not lie under can miss
/// an older run's rows. So the birth of a cap checks the archive.
pub proof fn a_cap_over_the_newest_run_holds_every_run(cap: ForkCap, runs: Seq<u64>, newest: u64)
    requires forall|i: int| 0 <= i < runs.len() ==> #[trigger] runs[i] <= newest, newest <= cap.at,
    ensures forall|i: int| 0 <= i < runs.len() ==> #[trigger] runs[i] <= cap.at,
{
}

}
