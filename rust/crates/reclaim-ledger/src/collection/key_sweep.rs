//! Which segment keys wait for the confirmation that they are gone, and when a listing proves that an ended log has none left.
//! Verus area `key_sweep`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What follows one page of the listing of an ended log's keys.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: segment_drop_journal
pub(super) enum Swept {
    /// A key of this page is not settled, so the same page is read again.
    Wait,
    Next { saw_work: bool },
    /// A key that no listing shows waits for its confirmation. The sweep begins again.
    Again,
    /// The whole log is one page that had work. It is listed once more now.
    Verify,
    /// A page of this sweep had work, so another sweep has to find none.
    Restart,
    /// No page of this sweep, from the first key to the last, had a key.
    Clean,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) type Names<K> = spec_fn(K) -> u128;

pub(super) open spec fn projects<K, F: Fn(K) -> u128>(id: F, view: Names<K>) -> bool {
    &&& forall|k: K| #[trigger] call_requires(id, (k,))
    &&& forall|k: K, out: u128| #[trigger] call_ensures(id, (k,), out) ==> out == view(k)
}

pub(super) open spec fn total<K, F: Fn(K) -> u128>(id: F) -> bool {
    &&& forall|k: K| #[trigger] call_requires(id, (k,))
    &&& forall|k: K, a: u128, b: u128| #[trigger] call_ensures(id, (k,), a) && #[trigger] call_ensures(id, (k,), b) ==> a == b
}

pub(super) open spec fn result_of<K, F: Fn(K) -> u128>(id: F) -> Names<K> {
    |k: K| choose|out: u128| call_ensures(id, (k,), out)
}

proof fn total_projects<K, F: Fn(K) -> u128>(id: F)
    requires total(id),
    ensures projects(id, result_of(id)),
{
    assert forall|k: K, out: u128| #[trigger] call_ensures(id, (k,), out) implies out == result_of(id)(k) by {
        assert(exists|y: u128| call_ensures(id, (k,), y));
        let c = choose|y: u128| call_ensures(id, (k,), y);
        assert(call_ensures(id, (k,), c));
        assert(result_of(id)(k) == c);
    }
}

pub(super) open spec fn lists<K>(rows: Seq<K>, view: Names<K>, segment: u128) -> bool {
    exists|i: int| 0 <= i < rows.len() && view(#[trigger] rows[i]) == segment
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires projects(id, view@),
    ensures out <==> lists(rows@, view@, segment),
))]
fn listed<K: Copy, F: Fn(K) -> u128>(rows: &[K], segment: u128, id: F, #[cfg(verus_keep_ghost)] view: Ghost<Names<K>>) -> bool {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rows@.len(), projects(id, view@),
            forall|i: int| 0 <= i < at ==> (view@)(#[trigger] rows@[i]) != segment,
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        if id(rows[at]) == segment { return true; }
        at += 1;
    }
    false
}

/// Whether a sweep below `barrier` may destroy the key of a segment that the journal records from `base` through `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> base < barrier && end < barrier && end <= limit))]
pub(super) fn below(base: u64, end: u64, barrier: u64, limit: u64) -> bool {
    base < barrier && end < barrier && end <= limit
}

/// Adds `one` to the keys that wait. A key that waits already keeps its place. `false` where more than `most` would wait,
/// and nothing is stored then.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total(id),
    ensures
        out <==> final(rows)@.len() <= most,
        lists(final(rows)@, result_of(id), result_of(id)(one)),
        final(rows)@ == (if lists(old(rows)@, result_of(id), result_of(id)(one)) { old(rows)@ } else { old(rows)@.push(one) }),
))]
pub(super) fn add<K: Copy, F: Fn(K) -> u128 + Copy>(
    rows: &mut Vec<K>, one: K, most: usize, id: F,
) -> bool {
    #[cfg(verus_keep_ghost)]
    let view: Ghost<Names<K>> = verus_exec_expr! { Ghost(result_of(id)) };
    #[cfg(verus_keep_ghost)]
    proof! { total_projects(id); }
    if !listed(rows.as_slice(), id(one), id, #[cfg(verus_keep_ghost)] view) {
        rows.push(one);
        #[cfg(verus_keep_ghost)]
        proof! { assert(rows@[rows@.len() - 1] == one); }
    }
    rows.len() <= most
}

/// `rows` with the keys of `served` last, where they are its first ones still. No key is lost and none is added.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total(id),
    ensures
        out@ == rows@ || (served@.len() <= rows@.len()
            && out@ == rows@.skip(served@.len() as int) + rows@.take(served@.len() as int)
            && forall|i: int| 0 <= i < served@.len() ==> result_of(id)(#[trigger] rows@[i]) == result_of(id)(served@[i])),
))]
pub(super) fn rotated<K: Copy, F: Fn(K) -> u128>(
    rows: &[K], served: &[K], id: F,
) -> Vec<K> {
    #[cfg(verus_keep_ghost)]
    let view: Ghost<Names<K>> = verus_exec_expr! { Ghost(result_of(id)) };
    #[cfg(verus_keep_ghost)]
    proof! { total_projects(id); }
    let mut first = served.len() <= rows.len();
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= served@.len(), projects(id, view@), first ==> served@.len() <= rows@.len(),
            first ==> forall|i: int| 0 <= i < at ==> (view@)(#[trigger] rows@[i]) == (view@)(served@[i]),
        decreases served@.len() - at,
    ))]
    while at < served.len() {
        if first && id(rows[at]) != id(served[at]) { first = false; }
        at += 1;
    }
    let from = if first { served.len() } else { 0 };
    let mut out: Vec<K> = Vec::new();
    let mut next: usize = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant from <= next <= rows@.len(), out@ =~= rows@.subrange(from as int, next as int),
        decreases rows@.len() - next,
    ))]
    while next < rows.len() {
        out.push(rows[next]);
        next += 1;
    }
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= from <= rows@.len(), out@ =~= rows@.skip(from as int) + rows@.take(next as int),
        decreases from - next,
    ))]
    while next < from {
        out.push(rows[next]);
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { if from == 0 { assert(out@ =~= rows@); } }
    out
}

/// The keys of `rows` that `gone` does not name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total(id),
    ensures forall|segment: u128| #[trigger] lists(out@, result_of(id), segment)
        <==> lists(rows@, result_of(id), segment) && !lists(gone@, result_of(id), segment),
))]
pub(super) fn unconfirmed<K: Copy, F: Fn(K) -> u128 + Copy>(
    rows: &[K], gone: &[K], id: F,
) -> Vec<K> {
    #[cfg(verus_keep_ghost)]
    let view: Ghost<Names<K>> = verus_exec_expr! { Ghost(result_of(id)) };
    #[cfg(verus_keep_ghost)]
    proof! { total_projects(id); }
    let mut out: Vec<K> = Vec::new();
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rows@.len(), projects(id, view@),
            forall|i: int| 0 <= i < at && !lists(gone@, view@, (view@)(#[trigger] rows@[i])) ==> lists(out@, view@, (view@)(rows@[i])),
            forall|j: int| 0 <= j < out@.len() ==> lists(rows@, view@, (view@)(#[trigger] out@[j]))
                && !lists(gone@, view@, (view@)(out@[j])),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let row = rows[at];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        if !listed(gone, id(row), id, #[cfg(verus_keep_ghost)] view) {
            out.push(row);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(out@[before.len() as int] == row);
                assert(rows@[at as int] == row);
                assert forall|x: u128| lists(before, view@, x) implies #[trigger] lists(out@, view@, x) by {
                    let j = choose|j: int| 0 <= j < before.len() && (view@)(#[trigger] before[j]) == x;
                    assert(out@[j] == before[j]);
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|x: u128| #[trigger] lists(out@, view@, x) == (lists(rows@, view@, x) && !lists(gone@, view@, x)) by {
            if lists(out@, view@, x) {
                let j = choose|j: int| 0 <= j < out@.len() && (view@)(#[trigger] out@[j]) == x;
                assert((view@)(out@[j]) == x);
            }
            if lists(rows@, view@, x) && !lists(gone@, view@, x) {
                let i = choose|i: int| 0 <= i < rows@.len() && (view@)(#[trigger] rows@[i]) == x;
                assert((view@)(rows@[i]) == x);
            }
        }
    }
    out
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: segment_drop_journal = RTDB.Reclaim.SegmentDropJournal.sweep
pub(super) open spec fn after_page_spec(
    complete: bool, more: bool, waiting: Option<bool>, prior: bool, work: bool, first: bool,
) -> Swept {
    if !complete { Swept::Wait }
    else if more { Swept::Next { saw_work: prior || work } }
    else if waiting != Some(false) { Swept::Again }
    else if !prior && !work { Swept::Clean }
    else if first { Swept::Verify }
    else { Swept::Restart }
}
}

/// A pending key requires another listing even with a whole-log receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!recorded || !empty)))]
// lean-link: segment_drop_journal = RTDB.Reclaim.SegmentDropJournal.needsSweep
pub(super) fn needs_sweep(recorded: bool, empty: bool) -> bool {
    !(recorded && empty)
}

/// Read the lease row only after reconciliation reaches the end of the listing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (complete && !more)))]
// lean-link: segment_drop_journal = RTDB.Reclaim.SegmentDropJournal.finalPage
pub(super) fn check_leases(complete: bool, more: bool) -> bool {
    !more && complete
}

/// Only an observed empty lease row permits a verdict. Every continuation carries
/// the work of the entire prefix, even when this page found none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == after_page_spec(complete, more, waiting, prior, work, first),
        out is Wait <==> !complete,
        out is Next <==> complete && more,
        out matches Swept::Next { saw_work } ==> saw_work == (prior || work),
        out is Clean <==> complete && !more && waiting == Some(false) && !prior && !work,
        out is Verify <==> complete && !more && waiting == Some(false) && (prior || work) && first,
        out is Restart <==> complete && !more && waiting == Some(false) && (prior || work) && !first,
        out is Again <==> complete && !more && waiting != Some(false),
))]
pub(super) fn after_page(complete: bool, more: bool, waiting: Option<bool>, prior: bool, work: bool, first: bool) -> Swept {
    if !complete { return Swept::Wait; }
    let saw_work = prior || work;
    if more { return Swept::Next { saw_work }; }
    if !matches!(waiting, Some(false)) { return Swept::Again; }
    if !saw_work { return Swept::Clean; }
    if first { Swept::Verify } else { Swept::Restart }
}

/// Whether the one page of a log that was listed again shows that it has no key left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (complete && !more && !saw_work)))]
// lean-link: segment_drop_journal = RTDB.Reclaim.SegmentDropJournal.confirmation
pub(super) fn clean(complete: bool, more: bool, saw_work: bool) -> bool { complete && !more && !saw_work }
