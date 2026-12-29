// Why a read may skip a manifest of the cold archive by the caps of its newest run alone (`persisted/cold_manifests.rs`).
// The runs of a manifest have different coordinates, so a cap could hold an older one and not the newest.
use crate::fork_cap::{admitted, stands as stand_for, ForkCap};
use crate::span::Span;
use crate::standing::{holds_none_below, may_stand, recorded, Standing};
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
    reveal(admitted);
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

/// COLD-SKIP-3. A manifest that is skipped by its summary has no version that the read would show, in any run: the bounds of the
/// summary hold for each run whose own bounds hold for its versions, and its newest run ends where the summary says.
fn a_skipped_summary_hides_no_run(
    runs: &[Span], caps: &[ForkCap], from: i64, to: i64, Ghost(was_applied): Ghost<spec_fn(int) -> bool>,
) -> (opened: bool)
    requires
        forall|i: int, run: int| 0 <= i < caps@.len() && 0 <= run < runs@.len() && !#[trigger] was_applied(i)
            ==> (#[trigger] runs@[run]).through <= caps@[i].at,
    ensures
        !opened ==> forall|run: int, version: Standing, at: i64, cut: i64|
            0 <= run < runs@.len() && #[trigger] recorded(version, runs@[run].least_from, runs@[run].recency)
                && from <= at && from <= cut <= to
                ==> !#[trigger] shown(version, at, cut, caps@, was_applied),
{
    let Some(all) = Span::of_all(runs) else { return false; };
    proof {
        let newest = choose|i: int| 0 <= i < runs@.len() && (#[trigger] runs@[i]).through == all.through;
        assert(runs@[newest].through == all.through);
    }
    let opened = a_skipped_manifest_shows_nothing(caps, all.through, all.least_from, all.recency, from, to, Ghost(was_applied));
    proof {
        if !opened {
            assert forall|run: int, version: Standing, at: i64, cut: i64|
                0 <= run < runs@.len() && #[trigger] recorded(version, runs@[run].least_from, runs@[run].recency)
                    && from <= at && from <= cut <= to
                    implies !#[trigger] shown(version, at, cut, caps@, was_applied) by {
                assert(all.encloses(runs@[run]));
                assert(recorded(version, all.least_from, all.recency));
            }
        }
    }
    opened
}

/// COLD-SKIP-4. A summary that has settled an erase has a run for none that has not, and one that ends before a version has no
/// run that reaches it.
fn a_summary_speaks_for_each_run(runs: &[Span], erase: u64, written: u64) -> (out: (bool, bool))
    ensures
        out.0 ==> forall|i: int| 0 <= i < runs@.len() ==> erase <= (#[trigger] runs@[i]).settled,
        out.1 ==> forall|i: int| 0 <= i < runs@.len() ==> (#[trigger] runs@[i]).through < written,
{
    match Span::of_all(runs) { Some(all) => (erase <= all.settled, all.through < written), None => (true, true) }
}

/// COLD-SKIP-5. A summary that holds nothing below a history floor has a run for none that does.
fn a_summary_above_a_floor_owes_it_nothing(runs: &[Span], floor: i64) -> (out: bool)
    ensures
        out ==> forall|run: int, version: Standing|
            0 <= run < runs@.len() && #[trigger] recorded(version, runs@[run].least_from, runs@[run].recency)
                && version.from <= version.closed
                ==> floor <= version.closed,
{
    let Some(all) = Span::of_all(runs) else { return true; };
    let out = holds_none_below(all.least_from, floor);
    proof {
        if out {
            assert forall|run: int, version: Standing|
                0 <= run < runs@.len() && #[trigger] recorded(version, runs@[run].least_from, runs@[run].recency)
                    && version.from <= version.closed
                    implies floor <= version.closed by {
                assert(all.encloses(runs@[run]));
                assert(recorded(version, all.least_from, all.recency));
            }
        }
    }
    out
}

}
