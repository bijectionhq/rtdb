//! A write that a timeline admits passes the maximum at no instant of its range.

use vstd::prelude::*;

use crate::{
    scan::{At, Point, Scan, canonical, changes, cuts, in_order, merge, peaks, quantity, quantity_is_net, quantity_joined},
    span::{net, passes},
};

verus! {

proof fn every_instant_cuts_a_run(run: Seq<Point>, t: u64) -> (cut: int)
    requires in_order(run),
    ensures cuts(run, t, cut),
    decreases run.len(),
{
    if run.len() == 0 {
        0
    } else if run.last().at.0 <= t {
        assert forall|i: int| 0 <= i < run.len() implies (#[trigger] run[i]).at.0 <= t by {
            if i < run.len() - 1 { assert(run[i].at.0 < run[run.len() - 1].at.0); }
        }
        run.len() as int
    } else {
        let fewer = run.drop_last();
        assert(in_order(fewer)) by {
            assert forall|i: int, j: int| 0 <= i < j < fewer.len() implies (#[trigger] fewer[i]).at.0 < (#[trigger] fewer[j]).at.0 by {
                assert(run[i].at.0 < run[j].at.0);
            }
        }
        let cut = every_instant_cuts_a_run(fewer, t);
        assert forall|i: int| 0 <= i < cut implies (#[trigger] run[i]).at.0 <= t by { assert(run[i] == fewer[i]); }
        assert forall|i: int| cut <= i < run.len() implies (#[trigger] run[i]).at.0 > t by {
            if i < fewer.len() { assert(run[i] == fewer[i]); }
        }
        cut
    }
}

/// The answer of a scan bounds the quantity at every instant of its range, whatever lies past the end.
proof fn no_instant_stands_higher(scan: Scan, run: Seq<Point>, rest: Seq<Point>, t: u64)
    requires
        scan.passed(run), in_order(run + rest), forall|i: int| 0 <= i < rest.len() ==> scan.is_past((#[trigger] rest[i]).at),
        scan.from.0 <= t, !scan.is_past(At(t)),
    ensures quantity(run + rest, t) <= scan.answers(),
{
    let both = run + rest;
    assert(in_order(run)) by {
        assert forall|i: int, j: int| 0 <= i < j < run.len() implies (#[trigger] run[i]).at.0 < (#[trigger] run[j]).at.0 by {
            assert(both[i] == run[i] && both[j] == run[j]);
        }
    }
    quantity_joined(run, rest, t);
    assert(cuts(rest, t, 0));
    quantity_is_net(rest, t, 0);
    assert(changes(rest).take(0) =~= Seq::<int>::empty());
    let n = every_instant_cuts_a_run(run, t);
    quantity_is_net(run, t, n);
    let cut = choose|cut: int| #[trigger] cuts(run, scan.from.0, cut) && (scan.high_is_none() <==> cut == run.len())
        && peaks(run, cut, scan.answers());
    if n < cut { assert(run[n].at.0 <= scan.from.0); }
    assert(net(changes(run).take(n)) <= scan.answers());
}

/// The quantity reaches the answer at an instant of the range, so no write is refused below it.
proof fn an_instant_stands_as_high(scan: Scan, run: Seq<Point>) -> (t: u64)
    requires scan.passed(run), in_order(run), !scan.is_past(scan.from),
    ensures scan.from.0 <= t, !scan.is_past(At(t)), quantity(run, t) == scan.answers(),
{
    let cut = choose|cut: int| #[trigger] cuts(run, scan.from.0, cut) && (scan.high_is_none() <==> cut == run.len())
        && peaks(run, cut, scan.answers());
    let n = choose|n: int| cut <= n <= run.len() && net(#[trigger] changes(run).take(n)) == scan.answers();
    let t = if n > cut { run[n - 1].at.0 } else { scan.from.0 };
    assert(cuts(run, t, n)) by {
        assert forall|i: int| 0 <= i < n implies (#[trigger] run[i]).at.0 <= t by {
            if n > cut && i < n - 1 { assert(run[i].at.0 < run[n - 1].at.0); }
        }
        assert forall|i: int| n <= i < run.len() implies (#[trigger] run[i]).at.0 > t by {
            if n > cut { assert(run[n - 1].at.0 < run[i].at.0); }
        }
    }
    quantity_is_net(run, t, n);
    t
}

/// What is held stays within the maximum at every instant of the range, once a rise is admitted that is judged on the answer.
fn an_admitted_rise_passes_nowhere(points: &Vec<Point>, from: At, to: Option<At>, rise: i128, max: u64)
    requires in_order(points@),
{
    let mut scan = Scan::new(from, to);
    proof { assert(Seq::<Point>::empty() + points@ =~= points@); }
    if let Ok(()) = scan.leaf(points.as_slice()) {
        if let Some(None) = passes(scan.answer(), rise, max) {
            proof {
                let none = Seq::<Point>::empty();
                let n = choose|n: int| 0 <= n <= points@.len() && #[trigger] scan.passed(none + points@.take(n))
                    && scan.stops(points@, n);
                let (run, rest) = (none + points@.take(n), points@.skip(n));
                assert(run + rest =~= points@);
                assert forall|t: u64| from.0 <= t && !scan.is_past(At(t)) implies #[trigger] quantity(points@, t) + rise <= max by {
                    no_instant_stands_higher(scan, run, rest, t);
                }
            }
        }
    }
}

/// A slice that is taken back leaves the quantity as it was, at every instant.
fn a_released_slice_leaves_nothing(points: &mut Vec<Point>, at: At, change: i128)
    requires canonical(old(points)@), old(points)@.len() < usize::MAX - 1, change != 0, change > i128::MIN,
{
    let ghost before = points@;
    if let Ok(()) = merge(points, Point { at, change }) {
        if points.len() < usize::MAX {
            if let Ok(()) = merge(points, Point { at, change: -change }) {
                assert(forall|t: u64| #[trigger] quantity(points@, t) == quantity(before, t));
            }
        }
    }
}

} // verus!
