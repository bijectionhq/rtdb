use crate::zone_rules::{counts, SectionZoneMap, Zoned};
use vstd::prelude::*;

verus! {

pub(crate) open spec fn zoned(entry: (Option<u64>, Option<(i64, i64)>)) -> Zoned { Zoned { place: entry.0, slice: entry.1 } }

// LAW INDEX-ZONE-1. A read passes over a section by its zone map only where no entry of the section counts for it. The map
// is the fold of `with` over the entries, as `SectionZoneMap::from_entries` folds it.
pub(crate) fn a_skipped_section_holds_nothing(
    entries: &[(Option<u64>, Option<(i64, i64)>)], clearance: Option<u64>, window: Option<(i64, i64)>,
) -> (out: bool)
    ensures !out ==> forall|i: int| 0 <= i < entries@.len() ==> !counts(zoned(#[trigger] entries@[i]), clearance, window),
{
    let mut map = SectionZoneMap::empty();
    let mut i = 0;
    while i < entries.len()
        invariant i <= entries@.len(), forall|j: int| 0 <= j < i ==> map.holds(zoned(#[trigger] entries@[j])),
        decreases entries@.len() - i,
    {
        let entry = entries[i];
        let next = map.with(entry.0, entry.1);
        proof {
            assert forall|j: int| 0 <= j < i + 1 implies next.holds(zoned(#[trigger] entries@[j])) by {
                if j < i { assert(map.holds(zoned(entries@[j]))); } else { assert(zoned(entries@[j]) == Zoned { place: entry.0, slice: entry.1 }); }
            }
        }
        map = next;
        i += 1;
    }
    map.may_count(clearance, window)
}

}
