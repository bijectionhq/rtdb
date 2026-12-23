use crate::declared_line::{in_force, passed, Later};
use crate::value_line::{part_rises, rising, standing};
use crate::coord::Version;
use vstd::prelude::*;

verus! {

/// A line without its first `count` entries answers as the whole line does, from the last dropped one on.
proof fn skipped_reads<T>(entries: Seq<(Version, T)>, count: int, through: u64)
    requires rising(entries), 0 <= count <= entries.len(), count > 0 ==> entries[count - 1].0.0 <= through,
    ensures standing(entries, through) == match standing(entries.skip(count), through) {
        Some(entry) => Some(entry),
        None => if count == 0 { None } else { Some(entries[count - 1]) },
    },
    decreases entries.len(),
{
    let rest = entries.skip(count);
    if count == entries.len() {
        assert(rest.len() == 0);
        if count > 0 { assert(entries.last() == entries[count - 1]); }
    } else {
        assert(rest.last() == entries.last());
        if entries.last().0.0 > through {
            let fewer = entries.drop_last();
            part_rises(entries, 0, entries.len() - 1);
            assert(fewer =~= entries.subrange(0, entries.len() - 1));
            assert(rest.drop_last() =~= fewer.skip(count));
            if count > 0 { assert(fewer[count - 1] == entries[count - 1]); }
            skipped_reads(fewer, count, through);
        }
    }
}

/// A cut whose time is at or above the floor reads the same value after the older ones left. `clock` gives the time at a
/// position and never falls.
pub proof fn a_readable_cut_keeps_its_value<T>(
    oldest: T, later: Later<T>, clock: spec_fn(u64) -> i64, floor: i64, count: int, through: u64,
)
    requires
        rising(later), passed(later, floor, count), floor <= clock(through),
        forall|a: u64, b: u64| a <= b ==> #[trigger] clock(a) <= #[trigger] clock(b),
        forall|i: int| 0 <= i < later.len() ==> (#[trigger] later[i]).1.0.0 == clock(later[i].0.0),
    ensures
        in_force(if count == 0 { oldest } else { later[count - 1].1.1 }, later.skip(count), through)
            == in_force(oldest, later, through),
{
    if count > 0 {
        let dropped = later[count - 1];
        assert(dropped.1.0.0 < floor);
        assert(clock(dropped.0.0) < clock(through));
        if through < dropped.0.0 { assert(clock(through) <= clock(dropped.0.0)); }
    }
    skipped_reads(later, count, through);
}

/// A value whose successor was set at the floor stays, since a cut at the floor can lie below that successor.
pub proof fn a_tie_at_the_floor_keeps_the_value<T>(later: Later<T>, floor: i64, count: int, at: int)
    requires passed(later, floor, count), 0 <= at < later.len(), later[at].1.0.0 == floor,
    ensures count <= at,
{
}

}
