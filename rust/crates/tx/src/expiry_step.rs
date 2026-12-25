//! How a record moves the expiry deadlines of one row.
//!
//! The deadline index holds an end while a version that stands has it, and names the row's key there. So a record that writes a
//! version, supersedes one or erases one moves the index in the same step. An erased version leaves its row unchanged in
//! every table, and its end goes all the same.
//!
//! The author derives this for its own append, and no record carries it. The Verus area is `expiry_step`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A version of the row, by the numbers under which an erase names it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(crate) struct VersionName {
    pub time: i64,
    pub version: u64,
    pub ordinal: u64,
}

/// A version that stands, and its end. A version without an end has no deadline and is not listed.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(crate) struct Ending {
    pub name: VersionName,
    pub at: i64,
}

/// An end that the index takes up (`armed`) or gives up.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(crate) struct EndChange {
    pub at: i64,
    pub armed: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the record erases the version `name`.
pub(crate) open spec fn named(erased: Seq<VersionName>, name: VersionName) -> bool {
    exists|i: int| 0 <= i < erased.len() && #[trigger] erased[i] == name
}

/// Whether one of the first `n` versions of `held` ends at `at`.
pub(crate) open spec fn stood_to(held: Seq<Ending>, n: int, at: i64) -> bool {
    exists|i: int| 0 <= i < n && (#[trigger] held[i]).at == at
}

/// Whether one of the first `n` versions of `held` ends at `at` and is not erased.
pub(crate) open spec fn left_to(held: Seq<Ending>, n: int, erased: Seq<VersionName>, at: i64) -> bool {
    exists|i: int| 0 <= i < n && (#[trigger] held[i]).at == at && !named(erased, held[i].name)
}

pub(crate) open spec fn stood(held: Seq<Ending>, at: i64) -> bool { stood_to(held, held.len() as int, at) }

pub(crate) open spec fn left(held: Seq<Ending>, erased: Seq<VersionName>, at: i64) -> bool {
    left_to(held, held.len() as int, erased, at)
}

/// Whether `changes` has this one.
pub(crate) open spec fn told(changes: Seq<EndChange>, at: i64, armed: bool) -> bool {
    exists|i: int| 0 <= i < changes.len() && #[trigger] changes[i] == (EndChange { at, armed })
}

proof fn one_more_told(changes: Seq<EndChange>, change: EndChange)
    ensures forall|at: i64, armed: bool| #[trigger] told(changes.push(change), at, armed)
        <==> (told(changes, at, armed) || change == (EndChange { at, armed })),
{
    let next = changes.push(change);
    assert forall|at: i64, armed: bool| #[trigger] told(next, at, armed)
        <==> (told(changes, at, armed) || change == (EndChange { at, armed })) by
    {
        if told(next, at, armed) {
            let i = choose|i: int| 0 <= i < next.len() && #[trigger] next[i] == (EndChange { at, armed });
            if i < changes.len() { assert(changes[i] == next[i]); }
        }
        if told(changes, at, armed) {
            let i = choose|i: int| 0 <= i < changes.len() && #[trigger] changes[i] == (EndChange { at, armed });
            assert(next[i] == changes[i]);
        }
        assert(next[changes.len() as int] == change);
    }
}

proof fn one_more_stood(held: Seq<Ending>, n: int)
    requires 0 <= n < held.len(),
    ensures forall|at: i64| #[trigger] stood_to(held, n + 1, at) <==> (stood_to(held, n, at) || held[n].at == at),
{
    assert forall|at: i64| #[trigger] stood_to(held, n + 1, at) <==> (stood_to(held, n, at) || held[n].at == at) by {
        if stood_to(held, n + 1, at) {
            let i = choose|i: int| 0 <= i < n + 1 && (#[trigger] held[i]).at == at;
            if i < n { assert(stood_to(held, n, at)); }
        }
        if stood_to(held, n, at) {
            let i = choose|i: int| 0 <= i < n && (#[trigger] held[i]).at == at;
            assert(0 <= i < n + 1 && held[i].at == at);
        }
    }
}

proof fn one_more_left(held: Seq<Ending>, n: int, erased: Seq<VersionName>)
    requires 0 <= n < held.len(),
    ensures forall|at: i64| #[trigger] left_to(held, n + 1, erased, at)
        <==> (left_to(held, n, erased, at) || (held[n].at == at && !named(erased, held[n].name))),
{
    assert forall|at: i64| #[trigger] left_to(held, n + 1, erased, at)
        <==> (left_to(held, n, erased, at) || (held[n].at == at && !named(erased, held[n].name))) by
    {
        if left_to(held, n + 1, erased, at) {
            let i = choose|i: int| 0 <= i < n + 1 && (#[trigger] held[i]).at == at && !named(erased, held[i].name);
            if i < n { assert(left_to(held, n, erased, at)); }
        }
        if left_to(held, n, erased, at) {
            let i = choose|i: int| 0 <= i < n && (#[trigger] held[i]).at == at && !named(erased, held[i].name);
            assert(0 <= i < n + 1 && held[i].at == at && !named(erased, held[i].name));
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == named(erased@, name)))]
fn is_named(erased: &[VersionName], name: VersionName) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= erased@.len(), forall|j: int| 0 <= j < i ==> #[trigger] erased@[j] != name,
        decreases erased@.len() - i,
    ))]
    while i < erased.len() {
        let of = erased[i];
        if of.time == name.time && of.version == name.version && of.ordinal == name.ordinal {
            #[cfg(verus_keep_ghost)]
            proof! { assert(erased@[i as int] == name); }
            return true;
        }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stood(held@, at)))]
fn has_stood(held: &[Ending], at: i64) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= held@.len(), !stood_to(held@, i as int, at),
        decreases held@.len() - i,
    ))]
    while i < held.len() {
        #[cfg(verus_keep_ghost)]
        proof! { one_more_stood(held@, i as int); }
        if held[i].at == at {
            #[cfg(verus_keep_ghost)]
            proof! { assert(held@[i as int].at == at); }
            return true;
        }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == left(held@, erased@, at)))]
fn is_left(held: &[Ending], erased: &[VersionName], at: i64) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= held@.len(), !left_to(held@, i as int, erased@, at),
        decreases held@.len() - i,
    ))]
    while i < held.len() {
        #[cfg(verus_keep_ghost)]
        proof! { one_more_left(held@, i as int, erased@); }
        if held[i].at == at && !is_named(erased, held[i].name) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(held@[i as int].at == at && !named(erased@, held@[i as int].name)); }
            return true;
        }
        i += 1;
    }
    false
}

/// The changes that a record makes to the ends that the index holds of one row. `before` stood at the record's basis, `after`
/// stands once the record's own rows are applied, and `erased` are the versions that the record erases.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|at: i64| #[trigger] told(out@, at, true) <==> (left(after@, erased@, at) && !stood(before@, at)),
    forall|at: i64| #[trigger] told(out@, at, false) <==> (stood(before@, at) && !left(after@, erased@, at)),
))]
pub(crate) fn end_changes(before: &[Ending], after: &[Ending], erased: &[VersionName]) -> Vec<EndChange> {
    let mut out: Vec<EndChange> = Vec::new();
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= before@.len(),
            forall|at: i64| !(#[trigger] told(out@, at, true)),
            forall|at: i64| #[trigger] told(out@, at, false) <==> (stood_to(before@, i as int, at) && !left(after@, erased@, at)),
        decreases before@.len() - i,
    ))]
    while i < before.len() {
        let at = before[i].at;
        #[cfg(verus_keep_ghost)]
        proof! { one_more_stood(before@, i as int); }
        if !is_left(after, erased, at) {
            #[cfg(verus_keep_ghost)]
            proof! { one_more_told(out@, EndChange { at, armed: false }); }
            out.push(EndChange { at, armed: false });
        }
        i += 1;
    }
    let mut j = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            j <= after@.len(),
            forall|at: i64| #[trigger] told(out@, at, true) <==> (left_to(after@, j as int, erased@, at) && !stood(before@, at)),
            forall|at: i64| #[trigger] told(out@, at, false) <==> (stood(before@, at) && !left(after@, erased@, at)),
        decreases after@.len() - j,
    ))]
    while j < after.len() {
        let at = after[j].at;
        #[cfg(verus_keep_ghost)]
        proof! { one_more_left(after@, j as int, erased@); }
        if !is_named(erased, after[j].name) && !has_stood(before, at) {
            #[cfg(verus_keep_ghost)]
            proof! { one_more_told(out@, EndChange { at, armed: true }); }
            out.push(EndChange { at, armed: true });
        }
        j += 1;
    }
    out
}
