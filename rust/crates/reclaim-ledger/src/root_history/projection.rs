//! Freeze the newest visible basis and only the requested earlier ones.
//! The hot history already has one winner per physical position.

#![allow(unexpected_cfgs)]

use std::collections::BTreeSet;

use super::coverage::{self, RootCheckpoint, RootHistory};
use super::publication;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use crate::collection::CoveredRoot;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::register::CoveredRoot;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq},
    prelude::*,
    std_specs::{btree::*, cmp::OrdSpec, iter::IteratorSpec},
};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
use super::coverage::{holds, lookup, ordered};

impl RootHistory {
    pub closed spec fn can_checkpoint(self, required: &BTreeSet<u64>) -> bool {
        ordered(self.covered@) && publication::ordered(self.publications@) && btree_set_inv(required)
    }

    pub closed spec fn freezes(self, through: u64, required: &BTreeSet<u64>, image: RootCheckpoint) -> bool {
        &&& projects(self.covered@, through, required@, image.covered@)
        &&& publication::stored(image.publication, through)
        &&& forall|p: publication::Publication| #[trigger] publication::observes(self.publications@, through, p)
            == (image.publication == Some(p))
    }

    pub(super) proof fn checkpoint_input(&self, required: &BTreeSet<u64>)
        requires ordered(self.covered@), publication::ordered(self.publications@), btree_set_inv(required),
        ensures self.can_checkpoint(required),
    {}

    pub(super) proof fn checkpoint_result(&self, through: u64, required: &BTreeSet<u64>, image: &RootCheckpoint)
        requires self.freezes(through, required, *image),
        ensures
            projects(self.covered@, through, required@, image.covered@),
            publication::stored(image.publication, through),
            forall|p: publication::Publication| #[trigger] publication::observes(self.publications@, through, p)
                == (image.publication == Some(p)),
    {}
}

pub(super) open spec fn visible(s: Seq<CoveredRoot>, through: u64, at: u64) -> Option<CoveredRoot> {
    match lookup(s, at) {
        Some(record) => if record.frozen(through) { Some(record) } else { None },
        None => None,
    }
}

pub(super) open spec fn latest(s: Seq<CoveredRoot>, through: u64, at: u64) -> bool {
    &&& visible(s, through, at).is_some()
    &&& forall|p: u64| p > at ==> #[trigger] visible(s, through, p).is_none()
}

pub(super) proof fn unique_latest(s: Seq<CoveredRoot>, through: u64, at: u64, other: u64)
    requires latest(s, through, at),
    ensures latest(s, through, other) == (at == other),
{
    if other < at && latest(s, through, other) { assert(visible(s, through, at).is_none()); }
    if other > at { assert(visible(s, through, other).is_none()); }
}

pub(super) open spec fn projects(
    s: Seq<CoveredRoot>, through: u64, required: Set<u64>, t: Seq<CoveredRoot>,
) -> bool {
    &&& coverage::opens(t, through)
    &&& forall|at: u64| #[trigger] latest(t, through, at) == #[trigger] latest(s, through, at)
    &&& forall|at: u64| #[trigger] lookup(t, at) ==
        (if required.contains(at) || latest(s, through, at) {
            visible(s, through, at)
        } else { None })
}

// A competing ordered checkpoint may retain extra entries, provided it
// gives the same newest basis and the same answers to requested lookups.
pub(super) open spec fn answers(
    s: Seq<CoveredRoot>, through: u64, required: Set<u64>, t: Seq<CoveredRoot>,
) -> bool {
    &&& coverage::opens(t, through)
    &&& forall|at: u64| #[trigger] latest(t, through, at) == #[trigger] latest(s, through, at)
    &&& forall|at: u64| required.contains(at) || latest(s, through, at)
        ==> #[trigger] lookup(t, at) == visible(s, through, at)
}

pub(super) proof fn least(
    s: Seq<CoveredRoot>, through: u64, required: Set<u64>, t: Seq<CoveredRoot>, other: Seq<CoveredRoot>,
)
    requires projects(s, through, required, t), answers(s, through, required, other),
    ensures
        answers(s, through, required, t),
        t.len() <= other.len(), t.len() == other.len() ==> t == other,
        forall|i: int| 0 <= i < t.len() ==> other.contains(#[trigger] t[i]),
{
    assert forall|i: int| 0 <= i < t.len() implies other.contains(#[trigger] t[i]) by {
        let at = t[i].root.0;
        coverage::found(t, at, i);
        assert(required.contains(at) || latest(s, through, at));
        assert(lookup(other, at) == Some(t[i]));
        let j = choose|j: int| holds(other, at, j);
        assert(other[j] == t[i]);
    }
    super::search::inclusion(t, other, |r: CoveredRoot| r.root.0);
}

// Shrinking the requested set after a restart is equivalent to taking
// the smaller checkpoint directly, including any previous non-answer.
pub(super) proof fn narrow(
    s: Seq<CoveredRoot>, through: u64, required: Set<u64>, t: Seq<CoveredRoot>,
    keep: Set<u64>, restored: Seq<CoveredRoot>,
)
    requires
        projects(s, through, required, t), keep.subset_of(required),
        projects(t, through, keep, restored),
    ensures projects(s, through, keep, restored),
{
    assert forall|at: u64| #[trigger] latest(restored, through, at)
        == #[trigger] latest(s, through, at) by {
        assert(latest(t, through, at) == latest(s, through, at));
        assert(latest(t, through, at) == latest(restored, through, at));
    }
    assert forall|at: u64| #[trigger] lookup(restored, at) ==
        (if keep.contains(at) || latest(s, through, at) { visible(s, through, at) } else { None }) by {
        if keep.contains(at) || latest(s, through, at) {
            assert(lookup(t, at) == visible(s, through, at));
            if lookup(t, at).is_some() {
                let i = choose|i: int| holds(t, at, i);
                assert(t[i].frozen(through));
            }
        }
    }
}

// A sparse search crosses positions with no requests. A dense search
// crosses positions with no records. Each step decides exactly one key
// and skips an interval containing no answer.
spec fn before(
    s: Seq<CoveredRoot>, through: u64, required: Set<u64>, limit: u64, t: Seq<CoveredRoot>,
) -> bool {
    &&& coverage::opens(t, through)
    &&& forall|p: u64| #[trigger] lookup(t, p) ==
        (if p < limit && required.contains(p) { visible(s, through, p) } else { None })
}

proof fn append(
    s: Seq<CoveredRoot>, through: u64, required: Set<u64>, limit: u64, t: Seq<CoveredRoot>, record: CoveredRoot,
)
    requires before(s, through, required, limit, t), record.frozen(through), record.root.0 == limit,
    ensures coverage::opens(t.push(record), through), coverage::installs(t, t.push(record), record),
{
    assert forall|i: int| 0 <= i < t.len() implies #[trigger] t[i].root.0 < limit by {
        coverage::found(t, t[i].root.0, i);
    }
    coverage::inserted(t, t.len() as int, record);
    let next = t.push(record);
    assert(next =~= t.insert(t.len() as int, record));
    assert forall|i: int| 0 <= i < next.len() implies #[trigger] next[i].frozen(through) by {
        if i < t.len() { assert(next[i] == t[i]); }
    }
}

proof fn step(
    s: Seq<CoveredRoot>, through: u64, required: Set<u64>, limit: u64, next: u64,
    t: Seq<CoveredRoot>, result: Seq<CoveredRoot>,
)
    requires
        before(s, through, required, limit, t), limit < next,
        forall|p: u64| limit < p < next && #[trigger] required.contains(p) ==> lookup(s, p).is_none(),
        result == match visible(s, through, limit) {
            Some(record) => if required.contains(limit) { t.push(record) } else { t },
            None => t,
        },
    ensures before(s, through, required, next, result),
{
    if let Some(record) = visible(s, through, limit) {
        if required.contains(limit) {
            let i = choose|i: int| holds(s, limit, i);
            assert(record == s[i]);
            append(s, through, required, limit, t, record);
        }
    }
    assert forall|p: u64| #[trigger] lookup(result, p) ==
        (if p < next && required.contains(p) { visible(s, through, p) } else { None }) by {
        if limit < p < next && required.contains(p) { assert(lookup(s, p).is_none()); }
        if p != limit { assert(lookup(result, p) == lookup(t, p)); }
    }
}

pub(super) proof fn key_order()
    ensures
        obeys_cmp::<u64>(), obeys_cmp::<&u64>(), obeys_cmp_concrete_eq::<u64>(),
        key_obeys_cmp_spec::<u64>(),
{
    reveal(obeys_cmp);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_concrete_eq);
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires ordered(entries@),
    ensures
        out matches Some(i) ==> i < entries@.len() && latest(entries@, through, entries@[i as int].root.0),
        out.is_none() ==> forall|p: u64| #[trigger] visible(entries@, through, p).is_none(),
))]
fn newest(entries: &[CoveredRoot], through: u64) -> Option<usize> {
    let mut end = coverage::past(entries, through);
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            ordered(entries@), end <= entries@.len(),
            forall|i: int| 0 <= i < end ==> #[trigger] entries@[i].root.0 <= through,
            forall|i: int| end <= i < entries@.len() ==> !(#[trigger] entries@[i].frozen(through)),
        decreases end,
    ))]
    while end > 0 {
        end -= 1;
        if entries[end].coverage_visible_at(through) {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                let key = entries@[end as int].root.0;
                coverage::found(entries@, key, end as int);
                assert forall|p: u64| p > key implies #[trigger] visible(entries@, through, p).is_none() by {
                    if visible(entries@, through, p).is_some() {
                        let j = choose|i: int| holds(entries@, p, i);
                        assert(end < j);
                    }
                }
            }
            return Some(end);
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|p: u64| #[trigger] visible(entries@, through, p).is_none() by {
            if visible(entries@, through, p).is_some() {
                let j = choose|i: int| holds(entries@, p, i);
                assert(!entries@[j].frozen(through));
            }
        }
    }
    None
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        ordered(entries@), btree_set_inv(required), last < entries@.len(),
        entries@[last as int].root.0 <= through,
    ensures before(entries@, through, required@, entries@[last as int].root.0, out@),
))]
fn dense(entries: &[CoveredRoot], through: u64, required: &BTreeSet<u64>, last: usize) -> Vec<CoveredRoot> {
    let mut out: Vec<CoveredRoot> = Vec::new();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        key_order();
        assert forall|at: u64| at < entries@[0].root.0 implies #[trigger] lookup(entries@, at).is_none() by {
            if lookup(entries@, at).is_some() {
                let j = choose|i: int| holds(entries@, at, i);
                assert(j == 0 || entries@[0].root.0 < entries@[j].root.0);
            }
        }
        assert(before(entries@, through, required@, entries@[0].root.0, out@));
    }
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            ordered(entries@), i <= last < entries@.len(), entries@[last as int].root.0 <= through,
            btree_set_inv(required), obeys_cmp::<u64>(), obeys_cmp_concrete_eq::<u64>(),
            before(entries@, through, required@, entries@[i as int].root.0, out@),
        decreases last - i,
    ))]
    while i < last {
        let record = entries[i];
        let at = record.root.0;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        let prior = verus_exec_expr! { Ghost(out@) };
        if record.coverage_visible_at(through) {
            let wanted = required.contains(&at);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { lemma_btree_set_contains_ensures_if_obeys_cmp_concrete_eq(required, &at, wanted); }
            if wanted { out.push(record); }
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let next = entries@[i + 1].root.0;
            assert(at < next);
            assert(at < entries@[last as int].root.0);
            coverage::found(entries@, at, i as int);
            assert forall|p: u64| at < p < next && #[trigger] required@.contains(p)
                implies lookup(entries@, p).is_none() by {
                if lookup(entries@, p).is_some() {
                    let j = choose|j: int| holds(entries@, p, j);
                    assert(i < j);
                    assert(j < i + 1);
                }
            }
            step(entries@, through, required@, at, next, prior@, out@);
        }
        i += 1;
    }
    out
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
spec fn cursor(keys: Seq<u64>, n: int, limit: u64) -> u64 {
    if n < keys.len() && keys[n] < limit { keys[n] } else { limit }
}

proof fn requests<'a>(remaining: Seq<&'a u64>)
    requires increasing_seq(remaining),
    ensures super::search::ordered(remaining.unref(), |k: u64| k),
{
    key_order();
    axiom_increasing_seq_meaning(remaining);
    let keys = remaining.unref();
    assert forall|i: int, j: int| 0 <= i < j < keys.len() implies #[trigger] keys[i] < #[trigger] keys[j] by {
        assert(i < j < remaining.len());
        assert(<&u64 as OrdSpec>::cmp_spec(&remaining[i], &remaining[j]) is Less);
    }
}

proof fn request_gap(keys: Seq<u64>, n: int, limit: u64, p: u64)
    requires
        super::search::ordered(keys, |k: u64| k),
        0 <= n <= keys.len(), n == 0 || keys[n - 1] < p,
        p < cursor(keys, n, limit),
    ensures !keys.to_set().contains(p),
{
    if keys.to_set().contains(p) {
        let j = choose|i: int| 0 <= i < keys.len() && keys[i] == p;
        if j < n {
            if j < n - 1 { assert(keys[j] < keys[n - 1]); }
        } else if n < j { assert(keys[n] < keys[j]); }
    }
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires ordered(entries@), btree_set_inv(required), limit <= through,
    ensures before(entries@, through, required@, limit, out@),
))]
fn sparse(entries: &[CoveredRoot], through: u64, required: &BTreeSet<u64>, limit: u64) -> Vec<CoveredRoot> {
    let mut out: Vec<CoveredRoot> = Vec::new();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { key_order(); }
    let mut iter = required.iter();
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    let keys = verus_exec_expr! { Ghost(into_iter_btree_keys(iter)) };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    let mut n = verus_exec_expr! { Ghost(0int) };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        requests(IteratorSpec::remaining(&iter));
        assert(keys@.to_set() == required@);
        assert forall|p: u64| p < cursor(keys@, 0, limit) implies !#[trigger] required@.contains(p) by {
            request_gap(keys@, 0, limit, p);
        }
        assert(before(entries@, through, required@, cursor(keys@, 0, limit), out@));
        assert(keys@ =~= keys@.skip(0));
    }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            ordered(entries@), limit <= through, keys@.to_set() == required@,
            super::search::ordered(keys@, |k: u64| k),
            0 <= n@ <= keys@.len(),
            IteratorSpec::remaining(&iter).unref() == keys@.skip(n@),
            before(entries@, through, required@, cursor(keys@, n@, limit), out@),
        decreases keys@.len() - n@,
    ))]
    loop {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        let prior = verus_exec_expr! { Ghost(out@) };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        let previous = verus_exec_expr! { Ghost(iter) };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(IteratorSpec::remaining(&iter).unref().len() == IteratorSpec::remaining(&iter).len());
            assert(keys@.skip(n@).len() == keys@.len() - n@);
            assert(IteratorSpec::remaining(&iter).len() == keys@.len() - n@);
        }
        let Some(&at) = iter.next() else {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert(IteratorSpec::remaining(&previous@).len() == 0);
                assert(n@ == keys@.len());
            }
            return out;
        };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let old = IteratorSpec::remaining(&previous@);
            assert(old.len() > 0);
            assert(n@ < keys@.len());
            assert(at == *old[0]);
            assert(old.unref()[0] == at);
            assert(at == keys@[n@]);
            assert(required@.contains(at));
            assert(IteratorSpec::remaining(&iter).unref() =~= keys@.skip(n@ + 1)) by {
                assert(IteratorSpec::remaining(&iter) == old.drop_first());
                assert forall|i: int| 0 <= i < old.len() - 1 implies
                    #[trigger] IteratorSpec::remaining(&iter).unref()[i] == keys@.skip(n@ + 1)[i] by {
                    assert(IteratorSpec::remaining(&iter)[i] == old[i + 1]);
                    assert(old.unref()[i + 1] == keys@[n@ + i + 1]);
                }
            }
        }
        if at >= limit { return out; }
        match coverage::find(entries, at) {
            Ok(i) => {
                let record = entries[i];
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { coverage::found(entries@, at, i as int); }
                if record.coverage_visible_at(through) { out.push(record); }
            }
            Err(_) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { assert forall|i: int| !holds(entries@, at, i) by {} }
            }
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let next = cursor(keys@, n@ + 1, limit);
            if n@ + 1 < keys@.len() { assert(at < keys@[n@ + 1]); }
            assert forall|p: u64| at < p < next && #[trigger] required@.contains(p)
                implies lookup(entries@, p).is_none() by {
                request_gap(keys@, n@ + 1, limit, p);
            }
            step(entries@, through, required@, at, next, prior@, out@);
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        {
            n = verus_exec_expr! { Ghost(n@ + 1) };
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl RootHistory {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires self.can_checkpoint(required),
        ensures self.freezes(through, required, out),
    ))]
    pub fn checkpoint(&self, through: u64, required: &BTreeSet<u64>) -> RootCheckpoint {
        let covered = self.projection(through, required);
        let publication = publication::latest(&self.publications, through);
        RootCheckpoint { covered, publication }
    }

    /// A later control can cover an older cut. Find the newest eligible
    /// basis first. Visit each earlier request or each earlier history
    /// entry, whichever list is shorter.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires ordered(self.covered@), btree_set_inv(required),
        ensures projects(self.covered@, through, required@, out@),
    ))]
    pub(crate) fn projection(&self, through: u64, required: &BTreeSet<u64>) -> Vec<CoveredRoot> {
        let entries = &self.covered;
        let Some(last) = newest(entries, through) else {
            let empty = Vec::new();
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|at: u64| #[trigger] latest(empty@, through, at) ==
                    #[trigger] latest(entries@, through, at) by {
                    assert(visible(entries@, through, at).is_none());
                }
                assert forall|at: u64| #[trigger] lookup(empty@, at) ==
                    (if required@.contains(at) || latest(entries@, through, at) {
                        visible(entries@, through, at)
                    } else { None }) by {
                    assert(visible(entries@, through, at).is_none());
                }
            }
            return empty;
        };
        let record = entries[last];
        let limit = record.root.0;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { coverage::found(entries@, limit, last as int); }
        let mut out = if required.len() < last {
            sparse(entries, through, required, limit)
        } else {
            dense(entries, through, required, last)
        };
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { append(entries@, through, required@, limit, out@, record); }
        out.push(record);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|at: u64| #[trigger] lookup(out@, at) ==
                (if required@.contains(at) || latest(entries@, through, at) {
                    visible(entries@, through, at)
                } else { None }) by {
                unique_latest(entries@, through, limit, at);
                if at > limit { assert(visible(entries@, through, at).is_none()); }
            }
            assert(lookup(out@, limit) == Some(record));
            assert forall|at: u64| at > limit implies #[trigger] visible(out@, through, at).is_none() by {
                assert(lookup(out@, at).is_none());
            }
            assert(latest(out@, through, limit));
            assert forall|at: u64| #[trigger] latest(out@, through, at) ==
                #[trigger] latest(entries@, through, at) by {
                unique_latest(entries@, through, limit, at);
                unique_latest(out@, through, limit, at);
            }
        }
        out
    }
}
