//! Which records a declared loss gives up, over positions of the log.
//!
//! The hot segment starts at `base` and the segment before it at `older`. A point covers a segment's start if it ends right
//! before it or later, as `DurablePoint::covers` says. The store can move between two reads.

use crate::{contract::Next, point_run::*};
use vstd::prelude::*;

verus! {

/// What the keepers of the sealed segment answer to the recovery.
#[derive(Clone, Copy)]
pub enum Keepers { Publish, GiveNothing, Fail }

/// The segments below the hot one, and what the store and the keepers answer.
pub struct World {
    pub base: u64,
    pub older: u64,
    /// The end of the newest point at the first read, and at the second one.
    pub first: Option<u64>,
    pub second: Option<u64>,
    pub keepers: Keepers,
}

pub open spec fn covered(end: u64, base: u64) -> bool { base <= end + 1 }

/// No record at `position` or below is given up.
pub open spec fn kept(found: Found<u64, u64>, position: int) -> bool {
    match found {
        Found::Whole(end) => position <= end,
        Found::GivenUp { durable, .. } => position <= durable,
    }
}

fn point(end: Option<u64>, base: u64, older: u64) -> (out: Option<Point<u64>>)
    ensures match end {
        None => out is None,
        Some(end) => out == Some(Point { durable: end, reaches: covered(end, base), reaches_older: covered(end, older) }),
    },
{
    match end {
        None => None,
        Some(end) => Some(Point {
            durable: end, reaches: base == 0 || base - 1 <= end, reaches_older: older == 0 || older - 1 <= end,
        }),
    }
}

/// **A loss gives up the hot segment and nothing that a keeper or the store may still hold.** Every record below the hot segment
/// is kept. Or its keepers gave nothing, and every record below the segment before it is kept, so no third segment is ever given
/// up.
fn a_loss_gives_up_no_older_segment(world: World) -> (out: Option<Found<u64, u64>>)
    ensures
        out matches Some(found) ==> forall|position: int| position < world.base && (position < world.older || found is Whole)
            ==> #[trigger] kept(found, position),
        out matches Some(found) && found is GivenUp ==> world.keepers is GiveNothing,
{
    let first: Turn<u64, u64, ()> = begin(Below::Sealed(Some(world.older)));
    let run = match first {
        Next::Ask(_, run) => run,
        Next::Done(_) => return None,
    };
    let second: Turn<u64, u64, ()> = run.on(Told::Point(point(world.first, world.base, world.older)));
    let run = match second {
        Next::Ask(_, run) => run,
        Next::Done(Ok(found)) => return found,
        Next::Done(Err(_)) => return None,
    };
    let third: Turn<u64, u64, ()> = run.on(match world.keepers {
        Keepers::Publish => Told::Recovered,
        Keepers::GiveNothing => Told::GaveNothing(()),
        Keepers::Fail => Told::Failed(()),
    });
    let run = match third {
        Next::Ask(_, run) => run,
        Next::Done(Ok(found)) => return found,
        Next::Done(Err(_)) => return None,
    };
    let last: Turn<u64, u64, ()> = run.on(Told::Point(point(world.second, world.base, world.older)));
    match last {
        Next::Done(Ok(found)) => found,
        _ => None,
    }
}

/// **An unknown answer is never taken as "the keepers have nothing".** A recovery that failed otherwise ends the search with
/// that failure, whatever the point covers.
fn a_failed_recovery_gives_nothing_up<P, E, F>(end: Option<E>, durable: P, reaches_older: bool, why: F) -> (out: Turn<P, E, F>)
    ensures out == ends::<P, E, F>(Err(Unfinished::Failed(why))),
{
    let run = PointRun { below: Below::Sealed(end), stage: Stage::Recovering { durable, reaches_older } };
    run.on(Told::Failed(why))
}

/// **A segment without a recorded end is not given up.** Nobody could account for its records.
fn a_segment_without_an_end_is_not_given_up<P, E, F>(durable: P, reaches_older: bool, why: F) -> (out: Turn<P, E, F>)
    ensures out == ends::<P, E, F>(Err(Unfinished::Failed(why))),
{
    let run: PointRun<P, E> = PointRun { below: Below::Sealed(None), stage: Stage::Recovering { durable, reaches_older } };
    run.on(Told::GaveNothing(why))
}

}
