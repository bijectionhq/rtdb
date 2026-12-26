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
