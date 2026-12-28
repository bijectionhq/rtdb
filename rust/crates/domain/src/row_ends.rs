//! Which ends of a row go when versions of it are written, superseded or erased.
//!
//! Two indexes name the key of a row beside an end. The deadline index holds an end while a version that stands has it, and
//! [`end_changes`] moves it in the same step as the row. The author derives this for its own append, and no record carries it.
//! The `expires` table has an entry for each end that a version ever had. An erase takes the entries that only erased versions
//! had, and its record names them ([`ends_taken`]). A rebuild of the deadline index reads the entries, and takes up those that a
//! version still has ([`takes_up`]).
//!
//! The Verus area is `expiry_step`.
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A version of the row, by the numbers under which an erase names it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub struct VersionName {
    pub time: i64,
    pub version: u64,
    pub ordinal: u64,
}

/// A version that stands, and its end. A version without an end has no deadline and is not listed.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub struct Ending {
    pub name: VersionName,
    pub at: i64,
}

/// An end that the index takes up (`armed`) or gives up.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub struct EndChange {
    pub at: i64,
    pub armed: bool,
}

/// The end of a version that a read shows.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum ShownEnd {
    Never,
    At(i64),
    /// The version stands, and its end can not be read.
    Unread,
}

#[cfg(verus_keep_ghost)]
verus! {
/// Whether a version of `shown` can end at `at`.
pub open spec fn may_end(shown: Seq<ShownEnd>, at: i64) -> bool {
    exists|i: int| 0 <= i < shown.len() && (#[trigger] shown[i] == ShownEnd::At(at) || shown[i] is Unread)
}

/// Whether the record erases the version `name`.
pub open spec fn named(erased: Seq<VersionName>, name: VersionName) -> bool {
    exists|i: int| 0 <= i < erased.len() && #[trigger] erased[i] == name
}

/// Whether one of the first `n` versions of `held` ends at `at`.
pub open spec fn stood_to(held: Seq<Ending>, n: int, at: i64) -> bool {
    exists|i: int| 0 <= i < n && (#[trigger] held[i]).at == at
}

/// Whether one of the first `n` versions of `held` ends at `at` and is not erased.
pub open spec fn left_to(held: Seq<Ending>, n: int, erased: Seq<VersionName>, at: i64) -> bool {
    exists|i: int| 0 <= i < n && (#[trigger] held[i]).at == at && !named(erased, held[i].name)
}

pub open spec fn stood(held: Seq<Ending>, at: i64) -> bool { stood_to(held, held.len() as int, at) }

pub open spec fn left(held: Seq<Ending>, erased: Seq<VersionName>, at: i64) -> bool {
    left_to(held, held.len() as int, erased, at)
}

/// Whether one of the first `n` ends is `at`.
pub open spec fn listed_to(ends: Seq<i64>, n: int, at: i64) -> bool {
    exists|i: int| 0 <= i < n && #[trigger] ends[i] == at
}

pub open spec fn listed(ends: Seq<i64>, at: i64) -> bool { listed_to(ends, ends.len() as int, at) }

/// Whether `changes` has this one.
pub open spec fn told(changes: Seq<EndChange>, at: i64, armed: bool) -> bool {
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

proof fn one_more_listed(ends: Seq<i64>, end: i64)
    ensures forall|at: i64| #[trigger] listed(ends.push(end), at) <==> (listed(ends, at) || end == at),
{
    let next = ends.push(end);
    assert forall|at: i64| #[trigger] listed(next, at) <==> (listed(ends, at) || end == at) by {
        if listed(next, at) {
            let i = choose|i: int| 0 <= i < next.len() && #[trigger] next[i] == at;
            if i < ends.len() { assert(ends[i] == at); }
        }
        if listed(ends, at) {
            let i = choose|i: int| 0 <= i < ends.len() && #[trigger] ends[i] == at;
            assert(next[i] == at);
        }
        assert(next[ends.len() as int] == end);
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
pub fn end_changes(before: &[Ending], after: &[Ending], erased: &[VersionName]) -> Vec<EndChange> {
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == listed(ends@, at)))]
fn is_listed(ends: &[i64], at: i64) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= ends@.len(), !listed_to(ends@, i as int, at),
        decreases ends@.len() - i,
    ))]
    while i < ends.len() {
        if ends[i] == at {
            #[cfg(verus_keep_ghost)]
            proof! { assert(ends@[i as int] == at); }
            return true;
        }
        i += 1;
    }
    false
}

/// Whether a rebuild of the deadline index takes up the entry at `at` of a row, by the versions that a read shows of the row
/// under its masks. An entry alone does not say that the row still has a version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == may_end(shown@, at)))]
pub fn takes_up(shown: &[ShownEnd], at: i64) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= shown@.len(), forall|j: int| 0 <= j < i ==> #[trigger] shown@[j] != ShownEnd::At(at) && !(shown@[j] is Unread),
        decreases shown@.len() - i,
    ))]
    while i < shown.len() {
        let ends = match shown[i] {
            ShownEnd::Never => false,
            ShownEnd::At(end) => end == at,
            ShownEnd::Unread => true,
        };
        if ends {
            #[cfg(verus_keep_ghost)]
            proof! { assert(shown@[i as int] == ShownEnd::At(at) || shown@[i as int] is Unread); }
            return true;
        }
        i += 1;
    }
    false
}

/// The ends whose entries go when `erased` go: those of the versions `held` that no version left has. `kept` are ends of other
/// versions of the row, which stay whatever `held` says.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|at: i64| #[trigger] listed(out@, at) <==> (stood(held@, at) && !left(held@, erased@, at) && !listed(kept@, at)),
))]
pub fn ends_taken(held: &[Ending], kept: &[i64], erased: &[VersionName]) -> Vec<i64> {
    let mut out: Vec<i64> = Vec::new();
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= held@.len(),
            forall|at: i64| #[trigger] listed(out@, at)
                <==> (stood_to(held@, i as int, at) && !left(held@, erased@, at) && !listed(kept@, at)),
        decreases held@.len() - i,
    ))]
    while i < held.len() {
        let at = held[i].at;
        #[cfg(verus_keep_ghost)]
        proof! { one_more_stood(held@, i as int); }
        if !is_left(held, erased, at) && !is_listed(kept, at) {
            #[cfg(verus_keep_ghost)]
            proof! { one_more_listed(out@, at); }
            out.push(at);
        }
        i += 1;
    }
    out
}
