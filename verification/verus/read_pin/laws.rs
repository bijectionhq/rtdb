// What the pins at one version promise a reader.
use crate::pin_step::{Held, earlier, earlier_spec, join, leave};
use vstd::prelude::*;

verus! {

/// After a second reader joins and leaves, the first reader keeps its pin and both times constrain the floor.
fn a_reader_keeps_its_hold(before: Option<Held>, mine: i64, other: i64) -> (out: Option<Held>)
    requires before matches Some(held) ==> 0 < held.pins < usize::MAX - 1,
    ensures
        out matches Some(held) && held.time <= mine && held.time <= other,
        before is None ==> (out matches Some(held) && held.pins == 1 && held.time == earlier_spec(mine, other)),
        before matches Some(prior) ==> (out matches Some(held) && held.pins == prior.pins + 1
            && held.time == earlier_spec(earlier_spec(prior.time, mine), other)),
{
    let joined = join(before, mine);
    let both = join(Some(joined), other);
    leave(both)
}

/// One extra reader can leave without changing the prior count or releasing the lower time.
fn a_temporary_reader_preserves_the_bucket(before: Held, time: i64) -> (out: Option<Held>)
    requires 0 < before.pins < usize::MAX,
    ensures out matches Some(held) && held.pins == before.pins && held.time == earlier_spec(before.time, time),
{
    leave(join(Some(before), time))
}

/// At capacity the count saturates, but an earlier reader still lowers the time.
fn a_full_bucket_still_tracks_the_floor(previous: i64, time: i64) -> (out: Held)
    ensures out.pins == usize::MAX && out.time == earlier_spec(previous, time),
{
    let full = Held { pins: usize::MAX, time: previous };
    join(Some(full), time)
}

/// After either of two readers leaves, the other version cannot raise this bucket's floor.
fn floors_compose(first: i64, second: i64, elsewhere: i64) -> (out: Option<i64>)
    ensures
        out is Some,
        out matches Some(floor) ==> floor <= first && floor <= second && floor <= elsewhere,
        out matches Some(floor) ==> floor == first || floor == second || floor == elsewhere,
{
    let both = join(Some(join(None, first)), second);
    match leave(both) {
        Some(held) => Some(earlier(elsewhere, held.time)),
        None => None,
    }
}

/// The last pin that goes frees the version.
fn the_last_pin_frees_the_version(time: i64) -> (out: Option<Held>)
    ensures out is None,
{
    leave(join(None, time))
}

}
