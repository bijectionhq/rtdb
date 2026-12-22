//! The publication a checkpoint must carry is the last one through its cut.
//! Trim older references only while their successor also precedes the floor.

#![allow(unexpected_cfgs)]

#[cfg(not(verus_keep_ghost))]
use crate::collection::RegisteredRoot;
#[cfg(verus_keep_ghost)]
use crate::register::RegisteredRoot;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) type Publication = (u64, RegisteredRoot);

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn ordered(s: Seq<Publication>) -> bool {
    &&& forall|i: int| 0 <= i < s.len() ==> #[trigger] s[i].0 > s[i].1.0
    &&& forall|i: int, j: int| 0 <= i < j < s.len() ==> #[trigger] s[i].0 < #[trigger] s[j].0
}

pub(super) open spec fn partition(s: Seq<Publication>, cut: u64, n: int) -> bool {
    &&& 0 <= n <= s.len()
    &&& forall|i: int| 0 <= i < s.len() ==> (#[trigger] s[i].0 <= cut) == (i < n)
}

pub(super) open spec fn wins(s: Seq<Publication>, cut: u64, i: int) -> bool {
    &&& 0 <= i < s.len()
    &&& s[i].0 <= cut
    &&& i + 1 == s.len() || s[i + 1].0 > cut
}

pub(super) open spec fn observes(s: Seq<Publication>, cut: u64, p: Publication) -> bool {
    exists|i: int| wins(s, cut, i) && s[i] == p
}

pub(super) open spec fn same_from(a: Seq<Publication>, b: Seq<Publication>, first: u64) -> bool {
    forall|cut: u64, p: Publication| cut >= first ==>
        #[trigger] observes(a, cut, p) == #[trigger] observes(b, cut, p)
}

// The first branch makes a sequence of n > 0 records as short as
// floor(n / 2). The worst case is attained at the empty opening.
pub(super) open spec fn probes(n: nat) -> nat
    decreases n,
{
    if n == 0 { 0 } else { 1 + probes(n / 2) }
}

proof fn monotone(m: nat, n: nat)
    requires m <= n,
    ensures probes(m) <= probes(n),
    decreases n,
{
    if m > 0 { monotone(m / 2, n / 2); }
}

pub(super) open spec fn first_cut(floor: u64) -> u64 {
    if floor == 0 { 0 } else { (floor - 1) as u64 }
}

// Every entry after the first post-trim entry is newer than the opening.
pub(super) open spec fn reduced(s: Seq<Publication>, first: u64) -> bool {
    forall|i: int| 1 <= i < s.len() ==> #[trigger] s[i].0 > first
}

proof fn shifted(s: Seq<Publication>, first: u64, n: int, k: int)
    requires
        ordered(s),
        partition(s, first, n),
        k == if n > 0 { n - 1 } else { 0int },
    ensures
        ordered(s.skip(k)),
        reduced(s.skip(k), first),
        same_from(s, s.skip(k), first),
{
    let t = s.skip(k);
    assert forall|i: int| 0 <= i < t.len() implies #[trigger] t[i].0 > t[i].1.0 by {
        assert(t[i] == s[k + i]);
    }
    assert forall|i: int, j: int| 0 <= i < j < t.len() implies #[trigger] t[i].0 < #[trigger] t[j].0 by {
        assert(t[i] == s[k + i] && t[j] == s[k + j]);
    }
    assert forall|i: int| 1 <= i < t.len() implies #[trigger] t[i].0 > first by {
        assert(t[i] == s[k + i]);
    }
    assert forall|cut: u64, p: Publication| cut >= first implies
        #[trigger] observes(s, cut, p) == #[trigger] observes(t, cut, p) by {
        if observes(s, cut, p) {
            let i = choose|i: int| wins(s, cut, i) && s[i] == p;
            if i < k { assert(s[i + 1].0 <= first); }
            assert(t[i - k] == p);
            if i + 1 < s.len() { assert(t[i - k + 1] == s[i + 1]); }
            assert(wins(t, cut, i - k));
        } else if observes(t, cut, p) {
            let i = choose|i: int| wins(t, cut, i) && t[i] == p;
            assert(s[k + i] == p);
            if i + 1 < t.len() { assert(t[i + 1] == s[k + i + 1]); }
            assert(wins(s, cut, k + i));
        }
    }
}

// The opening distinguishes the predecessor. Each later publication
// distinguishes itself, even from a repeat naming the same catalog.
pub(super) proof fn witness(s: Seq<Publication>, first: u64, i: int)
    requires ordered(s), reduced(s, first), 0 <= i < s.len(),
    ensures
        observes(s, if s[i].0 > first { s[i].0 } else { first }, s[i]),
{
    let cut = if s[i].0 > first { s[i].0 } else { first };
    if i + 1 < s.len() { assert(s[i + 1].0 > cut); }
    assert(wins(s, cut, i));
}

proof fn rank(a: Seq<Publication>, b: Seq<Publication>, first: u64, i: int, j: int)
    requires
        ordered(a), ordered(b), reduced(a, first), same_from(a, b, first),
        0 <= i < a.len(), 0 <= j < b.len(), a[i] == b[j],
    ensures i <= j,
    decreases i,
{
    if i > 0 {
        witness(a, first, i - 1);
        let cut = if a[i - 1].0 > first { a[i - 1].0 } else { first };
        assert(observes(b, cut, a[i - 1]));
        let k = choose|k: int| wins(b, cut, k) && b[k] == a[i - 1];
        assert(k < j);
        rank(a, b, first, i - 1, k);
    }
}

proof fn same_position(a: Seq<Publication>, b: Seq<Publication>, first: u64, i: int)
    requires
        ordered(a), ordered(b), reduced(a, first), same_from(a, b, first),
        a.len() == b.len(), 0 <= i < a.len(),
        forall|k: int| 0 <= k < a.len() ==> b.contains(#[trigger] a[k]),
    ensures a[i] == b[i],
    decreases a.len() - i,
{
    assert(b.contains(a[i]));
    let j = choose|j: int| 0 <= j < b.len() && b[j] == a[i];
    rank(a, b, first, i, j);
    if i + 1 < a.len() {
        same_position(a, b, first, i + 1);
        assert(a[i].0 < a[i + 1].0);
        assert(b[j].0 < b[i + 1].0);
        if i + 1 < j { assert(b[i + 1].0 < b[j].0); }
        assert(j < i + 1);
    }
    assert(j == i);
}

// Every ordered publication list giving the same future checkpoint
// answers contains at least this many records, with equality only if equal.
pub(super) proof fn least(a: Seq<Publication>, b: Seq<Publication>, first: u64)
    requires ordered(a), ordered(b), reduced(a, first), same_from(a, b, first),
    ensures
        a.len() <= b.len(),
        a.len() == b.len() ==> a == b,
        forall|i: int| 0 <= i < a.len() ==> b.contains(#[trigger] a[i]),
{
    assert forall|i: int| 0 <= i < a.len() implies b.contains(#[trigger] a[i]) by {
        witness(a, first, i);
        let cut = if a[i].0 > first { a[i].0 } else { first };
        assert(observes(b, cut, a[i]));
        let j = choose|j: int| wins(b, cut, j) && b[j] == a[i];
        assert(b.contains(a[i]));
    }
    if a.len() > 0 {
        let i = a.len() - 1;
        assert(b.contains(a[i]));
        let j = choose|j: int| 0 <= j < b.len() && b[j] == a[i];
        rank(a, b, first, i, j);
    }
    if a.len() == b.len() {
        assert forall|i: int| 0 <= i < a.len() implies #[trigger] a[i] == #[trigger] b[i] by {
            same_position(a, b, first, i);
        }
        assert(a =~= b);
    }
}

pub(super) open spec fn tip(s: Seq<Publication>) -> Option<Publication> {
    if s.len() > 0 { Some(s.last()) } else { None }
}

pub(super) open spec fn fresh(s: Seq<Publication>, entry: Publication) -> bool {
    entry.1.0 < entry.0 && (s.len() == 0 || s.last().0 < entry.0)
}

pub(super) open spec fn admit(s: Seq<Publication>, entry: Publication) -> bool {
    tip(s) == Some(entry) || fresh(s, entry)
}

pub(super) open spec fn after(s: Seq<Publication>, entry: Publication) -> Seq<Publication> {
    if fresh(s, entry) { s.push(entry) } else { s }
}

pub(super) proof fn remains_ordered(s: Seq<Publication>, entry: Publication)
    requires ordered(s),
    ensures ordered(after(s, entry)),
{
    if fresh(s, entry) {
        let t = s.push(entry);
        assert forall|i: int| 0 <= i < t.len() implies #[trigger] t[i].0 > t[i].1.0 by {
            if i < s.len() { assert(t[i] == s[i]); }
        }
        assert forall|i: int, j: int| 0 <= i < j < t.len() implies #[trigger] t[i].0 < #[trigger] t[j].0 by {
            assert(t[i] == s[i]);
            if j < s.len() { assert(t[j] == s[j]); }
            else if i < s.len() - 1 { assert(s[i].0 < s.last().0); }
        }
    }
}

pub(super) open spec fn stored(entry: Option<Publication>, through: u64) -> bool {
    match entry {
        None => true,
        Some(p) => p.1.0 < p.0 <= through,
    }
}

proof fn read(s: Seq<Publication>, cut: u64, n: int)
    requires partition(s, cut, n),
    ensures forall|p: Publication| #[trigger] observes(s, cut, p) == (n > 0 && p == s[n - 1]),
{
    assert forall|p: Publication| #[trigger] observes(s, cut, p) == (n > 0 && p == s[n - 1]) by {
        if observes(s, cut, p) {
            let i = choose|i: int| wins(s, cut, i) && s[i] == p;
            assert(i == n - 1);
        } else if n > 0 && p == s[n - 1] {
            assert(wins(s, cut, n - 1));
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(entries@),
    ensures
        partition(entries@, cut, out as int),
        final(inspected)@ <= probes(entries@.len()),
        cut == 0 ==> final(inspected)@ == probes(entries@.len()),
))]
fn past(
    entries: &[Publication], cut: u64,
    #[cfg(verus_keep_ghost)] inspected: &mut Ghost<nat>,
) -> usize {
    let mut lo = 0;
    let mut hi = entries.len();
    #[cfg(verus_keep_ghost)]
    proof! { *inspected = Ghost(0nat); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ordered(entries@),
            lo <= hi <= entries@.len(),
            forall|i: int| 0 <= i < lo ==> #[trigger] entries@[i].0 <= cut,
            forall|i: int| hi <= i < entries@.len() ==> #[trigger] entries@[i].0 > cut,
            inspected@ + probes((hi - lo) as nat) <= probes(entries@.len()),
            cut == 0 ==> inspected@ + probes((hi - lo) as nat) == probes(entries@.len()),
        decreases hi - lo,
    ))]
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        #[cfg(verus_keep_ghost)]
        proof! {
            *inspected = Ghost(inspected@ + 1);
            monotone((hi - mid - 1) as nat, (mid - lo) as nat);
        }
        if entries[mid].0 <= cut { lo = mid + 1; }
        else { hi = mid; }
    }
    lo
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(entries@),
    ensures
        stored(out, cut),
        forall|p: Publication| #[trigger] observes(entries@, cut, p) == (out == Some(p)),
))]
pub(super) fn latest(entries: &[Publication], cut: u64) -> Option<Publication> {
    #[cfg(verus_keep_ghost)]
    let mut inspected = verus_exec_expr! { Ghost(0nat) };
    let end = past(entries, cut, #[cfg(verus_keep_ghost)] &mut inspected);
    #[cfg(verus_keep_ghost)]
    proof! { read(entries@, cut, end as int); }
    if end == 0 { None } else { Some(entries[end - 1]) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    requires ordered(old(entries)@),
    ensures
        ordered(final(entries)@),
        reduced(final(entries)@, first_cut(floor)),
        same_from(old(entries)@, final(entries)@, first_cut(floor)),
        final(entries)@.len() <= old(entries)@.len(),
))]
pub(super) fn trim(entries: &mut Vec<Publication>, floor: u64) {
    #[cfg(verus_keep_ghost)]
    let mut inspected = verus_exec_expr! { Ghost(0nat) };
    let first = floor.saturating_sub(1);
    let end = past(entries, first, #[cfg(verus_keep_ghost)] &mut inspected);
    // Keep the publication seen at the opening even if more arrived later.
    if end > 1 {
        entries.copy_within(end - 1.., 0);
        entries.truncate(entries.len() - (end - 1));
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let k = if end > 0 { end - 1 } else { 0int };
        assert(entries@ =~= old(entries)@.skip(k));
        shifted(old(entries)@, first, end as int, k);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tip(entries@) == Some(wanted)),
))]
pub(super) fn refers_to(entries: &[Publication], wanted: Publication) -> bool {
    if entries.is_empty() { return false; }
    let previous = entries[entries.len() - 1];
    let same = previous.0 == wanted.0 && previous.1.0 == wanted.1.0 && previous.1.1 == wanted.1.1;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(previous.1.1 =~= wanted.1.1); } }
    same
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(old(entries)@),
    ensures
        out == admit(old(entries)@, entry),
        final(entries)@ == after(old(entries)@, entry),
        ordered(final(entries)@),
))]
pub(super) fn record(entries: &mut Vec<Publication>, entry: Publication) -> bool {
    if refers_to(entries, entry) { return true; }
    if entry.0 <= entry.1.0 || (!entries.is_empty() && entry.0 <= entries[entries.len() - 1].0) {
        return false;
    }
    #[cfg(verus_keep_ghost)]
    proof! { remains_ordered(entries@, entry); }
    entries.push(entry);
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == stored(entry, through),
        out matches Some(history) ==> ordered(history@) && tip(history@) == entry && history@.len() <= 1,
))]
pub(super) fn resume(entry: Option<Publication>, through: u64) -> Option<Vec<Publication>> {
    let mut history = Vec::new();
    if let Some(p) = entry {
        if p.0 > through || !record(&mut history, p) { return None; }
    }
    Some(history)
}
