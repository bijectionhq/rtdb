//! Validate opened restore records from newest to oldest, even when a
//! page ends between a cap and the older interval that would hide it.

#![allow(unexpected_cfgs)]

use crate::basis::RestoreLink;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// State at the next named restore. Only the validator constructs this.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RestoreBoundary {
    marker: u64,
    slot: u64,
    clock: i64,
    caps: Vec<u64>,
}

#[must_use]
pub enum RestoreStep {
    Discontinuous,
    Birth,
    Earlier(RestoreBoundary),
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn sorted(caps: Seq<u64>) -> bool {
    &&& forall|i: int| 0 <= i < caps.len() ==> 0 < (#[trigger] caps[i])
    &&& forall|i: int, j: int| 0 <= i < j < caps.len()
        ==> (#[trigger] caps[i]) < (#[trigger] caps[j])
}

spec fn through(caps: Seq<u64>, cap: u64) -> bool {
    forall|i: int| 0 <= i < caps.len() ==> (#[trigger] caps[i]) <= cap
}

pub open spec fn below(caps: Seq<u64>, marker: u64) -> bool {
    forall|i: int| 0 <= i < caps.len() ==> (#[trigger] caps[i]) < marker
}

spec fn retained(before: Seq<u64>, cap: u64, marker: u64, after: Seq<u64>) -> bool {
    &&& sorted(after)
    &&& below(after, marker)
    &&& after.len() <= before.len() + 1
    &&& forall|q: u64| #[trigger] after.contains(q)
        <==> (0 < q < marker && (q == cap || before.contains(q)))
}

proof fn partition(before: Seq<u64>, cap: u64, marker: u64, k: int, add: bool)
    requires
        sorted(before),
        through(before, cap),
        0 <= k <= before.len(),
        k == 0 || before[k - 1] < marker,
        forall|i: int| k <= i < before.len() ==> marker <= (#[trigger] before[i]),
        add == (0 < cap < marker && (k == 0 || before[k - 1] != cap)),
    ensures
        retained(before, cap, marker, if add { before.take(k).push(cap) } else { before.take(k) }),
{
    let after = if add { before.take(k).push(cap) } else { before.take(k) };
    assert forall|i: int| 0 <= i < after.len() implies 0 < (#[trigger] after[i]) < marker by {
        if i < k { assert(after[i] == before[i]); }
    }
    assert forall|i: int, j: int| 0 <= i < j < after.len()
        implies (#[trigger] after[i]) < (#[trigger] after[j]) by {
        assert(after[i] == before[i]);
        if j < k { assert(after[j] == before[j]); }
    }
    assert forall|q: u64| #[trigger] after.contains(q)
        <==> (0 < q < marker && (q == cap || before.contains(q))) by {
        if after.contains(q) {
            let i = choose|i: int| 0 <= i < after.len() && after[i] == q;
            if i < k { assert(before[i] == q); }
        }
        if 0 < q < marker {
            if q == cap {
                assert(after[after.len() - 1] == q);
            } else if before.contains(q) {
                let i = choose|i: int| 0 <= i < before.len() && before[i] == q;
                assert(after[i] == q);
            }
        }
    }
}

} // verus!

// Every retained cap is at most the new one. Discard the suffix the
// next marker has passed, then append only a distinct, unresolved cap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires sorted(caps@), through(caps@, cap),
    ensures retained(caps@, cap, marker, out@),
))]
fn retain(mut caps: Vec<u64>, marker: u64, cap: u64) -> Vec<u64> {
    let mut keep = caps.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            keep <= caps@.len(),
            forall|i: int| keep <= i < caps@.len() ==> marker <= (#[trigger] caps@[i]),
        ensures keep == 0 || caps@[keep - 1] < marker,
        decreases keep,
    ))]
    while keep > 0 {
        if caps[keep - 1] < marker { break; }
        keep -= 1;
    }
    let add = cap > 0 && cap < marker && (keep == 0 || caps[keep - 1] != cap);
    #[cfg(verus_keep_ghost)]
    proof! { partition(caps@, cap, marker, keep as int, add); }
    caps.truncate(keep);
    if add { caps.push(cap); }
    caps
}

#[cfg(verus_keep_ghost)]
verus! {

impl RestoreBoundary {
    pub closed spec fn bounds(self) -> (u64, u64, i64) {
        (self.marker, self.slot, self.clock)
    }

    pub closed spec fn unresolved(self) -> Seq<u64> { self.caps@ }
}

pub open spec fn stored(newer: Option<RestoreBoundary>) -> Seq<u64> {
    match newer {
        Some(b) => b.unresolved(),
        None => Seq::empty(),
    }
}

pub open spec fn represents(newer: Option<RestoreBoundary>, all: Seq<u64>) -> bool {
    match newer {
        None => all.len() == 0,
        Some(b) => {
            &&& sorted(b.unresolved())
            &&& below(b.unresolved(), b.bounds().0)
            &&& forall|q: u64| #[trigger] b.unresolved().contains(q)
                <==> (0 < q < b.bounds().0 && all.contains(q))
        },
    }
}

/// All newer caps, including duplicates and those no longer stored.
pub open spec fn accepts(
    newer: Option<RestoreBoundary>, entry: RestoreLink, named: Option<u64>, slot: u64, all: Seq<u64>,
) -> bool {
    &&& 0 < slot
    &&& entry.record(named)
    &&& newer matches Some(b) ==> {
        &&& entry.marker.0 == b.bounds().0
        &&& slot < b.bounds().1
        &&& entry.marker_commit.unwrap().0 < b.bounds().2
    }
    &&& forall|q: u64| #[trigger] all.contains(q) ==> !(entry.cap.0 < q < entry.marker.0)
}

proof fn greatest(newer: Option<RestoreBoundary>, all: Seq<u64>, marker: u64, cap: u64)
    requires
        represents(newer, all),
        newer matches Some(b) ==> b.bounds().0 == marker,
    ensures
        sorted(stored(newer)),
        through(stored(newer), cap) <==>
            (stored(newer).len() == 0 || stored(newer).last() <= cap),
        through(stored(newer), cap) <==>
            (forall|q: u64| #[trigger] all.contains(q) ==> !(cap < q < marker)),
{
    let caps = stored(newer);
    if caps.len() == 0 || caps.last() <= cap {
        assert forall|i: int| 0 <= i < caps.len() implies (#[trigger] caps[i]) <= cap by {
            assert(caps[caps.len() - 1] <= cap);
        }
    }
    if through(caps, cap) {
        assert forall|q: u64| #[trigger] all.contains(q) implies !(cap < q < marker) by {
            if cap < q < marker { assert(caps.contains(q)); }
        }
    } else {
        let q = caps.last();
        assert(caps.contains(q));
        assert(all.contains(q));
    }
}

proof fn advance(
    newer: Option<RestoreBoundary>, all: Seq<u64>, cap: u64, next: RestoreBoundary,
)
    requires
        represents(newer, all),
        newer matches Some(b) ==> next.marker < b.marker,
        retained(stored(newer), cap, next.marker, next.caps@),
    ensures represents(Some(next), all.push(cap)),
{
    assert forall|q: u64| #[trigger] next.caps@.contains(q)
        <==> (0 < q < next.marker && all.push(cap).contains(q)) by {
        if all.push(cap).contains(q) {
            let i = choose|i: int| 0 <= i < all.push(cap).len() && all.push(cap)[i] == q;
            if i < all.len() { assert(all[i] == q); }
        }
        if all.contains(q) {
            let i = choose|i: int| 0 <= i < all.len() && all[i] == q;
            assert(all.push(cap)[i] == q);
        }
        assert(all.push(cap)[all.len() as int] == cap);
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RestoreBoundary {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.bounds().0,
    ))]
    pub fn marker(&self) -> u64 { self.marker }

    /// The first opened record has no newer boundary. Continue with
    /// the exact boundary returned by the preceding step.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires represents(newer, all@),
        ensures
            !(out is Discontinuous) <==> accepts(newer, entry, named, slot, all@),
            out is Birth <==> accepts(newer, entry, named, slot, all@) && named is None,
            out matches RestoreStep::Earlier(next) ==> {
                &&& named == Some(next.bounds().0)
                &&& next.bounds().1 == slot
                &&& next.bounds().2 == entry.marker_commit.unwrap().0
                &&& next.unresolved().len() <= stored(newer).len() + 1
                &&& represents(Some(next), all@.push(entry.cap.0))
            },
    ))]
    pub(crate) fn step(
        newer: Option<Self>, entry: RestoreLink, named: Option<u64>, slot: u64,
        #[cfg(verus_keep_ghost)] all: Ghost<Seq<u64>>,
    ) -> RestoreStep {
        if slot == 0 { return RestoreStep::Discontinuous; }
        let Some(time) = entry.checked_time(named) else { return RestoreStep::Discontinuous };
        let caps = match newer {
            None => Vec::new(),
            Some(b) => {
                if entry.marker.0 != b.marker || slot >= b.slot || time.0 >= b.clock {
                    return RestoreStep::Discontinuous;
                }
                b.caps
            }
        };
        #[cfg(verus_keep_ghost)]
        proof! { greatest(newer, all@, entry.marker.0, entry.cap.0); }
        if !caps.is_empty() && caps[caps.len() - 1] > entry.cap.0 {
            return RestoreStep::Discontinuous;
        }
        let Some(marker) = named else { return RestoreStep::Birth };
        let caps = retain(caps, marker, entry.cap.0);
        let next = Self { marker, slot, clock: time.0, caps };
        #[cfg(verus_keep_ghost)]
        proof! { advance(newer, all@, entry.cap.0, next); }
        RestoreStep::Earlier(next)
    }
}
