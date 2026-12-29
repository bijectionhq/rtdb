// What the pins at one version promise a reader.
use crate::pin_step::{Held, earlier, join, leave};
use vstd::prelude::*;

verus! {

/// A reader that is still there keeps the version and a time at or below its own, whoever joins and leaves after it.
fn a_reader_keeps_its_hold(before: Option<Held>, mine: i64, other: i64)
    requires before matches Some(held) ==> 0 < held.pins < usize::MAX - 1,
{
    let joined = join(before, mine);
    let both = join(Some(joined), other);
    let left = leave(both);
    assert(left matches Some(held) && held.time <= mine);
}

/// One extra reader can leave without changing the prior count or releasing the lower time.
fn a_temporary_reader_preserves_the_bucket(before: Held, time: i64)
    requires 0 < before.pins < usize::MAX,
{
    let floor = earlier(before.time, time);
    let left = leave(join(Some(before), time));
    assert(left matches Some(held) && held.pins == before.pins && held.time == floor);
}

/// At capacity the count saturates, but an earlier reader still lowers the time.
fn a_full_bucket_still_tracks_the_floor(previous: i64, time: i64) {
    let full = Held { pins: usize::MAX, time: previous };
    let joined = join(Some(full), time);
    let floor = earlier(previous, time);
    assert(joined.pins == usize::MAX && joined.time == floor);
}

/// After either of two readers leaves, the other version cannot raise this bucket's floor.
fn floors_compose(first: i64, second: i64, elsewhere: i64) {
    let both = join(Some(join(None, first)), second);
    match leave(both) {
        Some(held) => {
            let floor = earlier(elsewhere, held.time);
            assert(floor <= first && floor <= second && floor <= elsewhere);
            assert(floor == first || floor == second || floor == elsewhere);
        },
        None => assert(false),
    }
}

/// The last pin that goes frees the version.
fn the_last_pin_frees_the_version(time: i64) {
    let left = leave(join(None, time));
    assert(left is None);
}

}
