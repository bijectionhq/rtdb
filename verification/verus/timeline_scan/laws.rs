//! A write that a timeline admits passes the maximum at no instant of its range.

use vstd::prelude::*;

use crate::{
    scan::{At, Point, Scan, canonical, in_order, merge, no_instant_stands_higher, quantity},
    span::passes,
};

verus! {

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
