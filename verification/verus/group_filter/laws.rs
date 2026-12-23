use vstd::prelude::*;

use crate::group_filter::*;

verus! {

/// A value: what equality compares, the kind that an order also reads, and the form that only other expressions see.
pub struct Held {
    pub key: int,
    pub kind: int,
    pub form: int,
}

/// `a` and `b` can be in one group of a column of these kinds.
pub open spec fn grouped(kinds: Kinds, a: Held, b: Held) -> bool {
    &&& a.key == b.key
    &&& kinds is OneOrder ==> a.kind == b.kind
    &&& kinds is Identical ==> a == b
}

/// `filter` reads no more of a value than `reading` says.
pub open spec fn reads(reading: Reading, filter: spec_fn(Held) -> bool) -> bool {
    match reading {
        Reading::Equality => forall|a: Held, b: Held| a.key == b.key ==> #[trigger] filter(a) == #[trigger] filter(b),
        Reading::Order => forall|a: Held, b: Held| a.key == b.key && a.kind == b.kind ==> #[trigger] filter(a) == #[trigger] filter(b),
        Reading::Value => true,
    }
}

/// A filter that may move keeps or drops a group whole.
pub proof fn a_group_is_kept_whole(reading: Reading, kinds: Kinds, filter: spec_fn(Held) -> bool, a: Held, b: Held)
    requires alike(reading, kinds), reads(reading, filter), grouped(kinds, a, b),
    ensures filter(a) == filter(b),
{
}

/// Where a filter may not move, some filter that reads so splits a group.
pub proof fn a_refused_filter_can_split_a_group(reading: Reading, kinds: Kinds) -> (split: (spec_fn(Held) -> bool, Held, Held))
    requires !alike(reading, kinds),
    ensures reads(reading, split.0), grouped(kinds, split.1, split.2), (split.0)(split.1) != (split.0)(split.2),
{
    let first = Held { key: 0, kind: 0, form: 0 };
    if reading is Order {
        let filter = |held: Held| held.kind == 0;
        (filter, first, Held { key: 0, kind: 1, form: 0 })
    } else {
        let filter = |held: Held| held.form == 0;
        (filter, first, Held { key: 0, kind: 0, form: 1 })
    }
}

} // verus!
