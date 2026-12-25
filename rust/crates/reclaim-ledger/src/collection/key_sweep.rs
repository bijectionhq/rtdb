//! Which segment keys wait for the confirmation that they are gone, and when a listing proves that an ended log has none left.
//! Verus area `key_sweep`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What follows one page of the listing of an ended log's keys.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Swept {
    /// A key of this page is not settled, so the same page is read again.
    Wait,
    Next,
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
    requires projects(id, view@),
    ensures
        out <==> final(rows)@.len() <= most,
        lists(final(rows)@, view@, (view@)(one)),
        final(rows)@ == (if lists(old(rows)@, view@, (view@)(one)) { old(rows)@ } else { old(rows)@.push(one) }),
))]
pub(super) fn add<K: Copy, F: Fn(K) -> u128 + Copy>(
    rows: &mut Vec<K>, one: K, most: usize, id: F, #[cfg(verus_keep_ghost)] view: Ghost<Names<K>>,
) -> bool {
    if !listed(rows.as_slice(), id(one), id, #[cfg(verus_keep_ghost)] view) {
        rows.push(one);
        #[cfg(verus_keep_ghost)]
        proof! { assert(rows@[rows@.len() - 1] == one); }
    }
    rows.len() <= most
}

/// `rows` with the keys of `served` last, where they are its first ones still. No key is lost and none is added.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires projects(id, view@),
    ensures
        out@ == rows@ || (served@.len() <= rows@.len()
            && out@ == rows@.skip(served@.len() as int) + rows@.take(served@.len() as int)
            && forall|i: int| 0 <= i < served@.len() ==> (view@)(#[trigger] rows@[i]) == (view@)(served@[i])),
))]
pub(super) fn rotated<K: Copy, F: Fn(K) -> u128>(
    rows: &[K], served: &[K], id: F, #[cfg(verus_keep_ghost)] view: Ghost<Names<K>>,
) -> Vec<K> {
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
    requires projects(id, view@),
    ensures forall|segment: u128| #[trigger] lists(out@, view@, segment)
        <==> lists(rows@, view@, segment) && !lists(gone@, view@, segment),
))]
pub(super) fn unconfirmed<K: Copy, F: Fn(K) -> u128 + Copy>(
    rows: &[K], gone: &[K], id: F, #[cfg(verus_keep_ghost)] view: Ghost<Names<K>>,
) -> Vec<K> {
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

/// `saw_work` counts every page of this sweep, and `first` says that this page is the whole of it. `waiting` says that a key
/// waits for its confirmation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Wait <==> !complete,
        out is Next <==> complete && more,
        out is Clean <==> complete && !more && !waiting && !saw_work,
        out is Verify ==> !waiting && first,
        out is Again <==> complete && !more && waiting,
))]
pub(super) fn after_page(complete: bool, more: bool, waiting: bool, saw_work: bool, first: bool) -> Swept {
    if !complete { return Swept::Wait; }
    if more { return Swept::Next; }
    if waiting { return Swept::Again; }
    if !saw_work { return Swept::Clean; }
    if first { Swept::Verify } else { Swept::Restart }
}

/// Whether the one page of a log that was listed again shows that it has no key left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> complete && !more && !saw_work))]
pub(super) fn clean(complete: bool, more: bool, saw_work: bool) -> bool { complete && !more && !saw_work }
