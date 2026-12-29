//! Which rows of a block are gone, for whom and since when.
//!
//! Beside a block stand a base mask, which hides its rows from every reader, and [`Deltas`], each of which hides its rows
//! from its version on. The functions here decide which masks are joined, taken away or counted. How a mask holds its rows is
//! the caller's: each asks for the join, the difference and the count of two masks as closures, and says of any one row what
//! comes of it. The sentence of a join is that of the erase masks in fold-core (`erasure/join_step.rs`): the joined mask
//! hides what either hid, and nothing else.
//! The order of the operations is specified independently of these row laws.
//! A row law applies to every predicate that the corresponding bitmap operations respect.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;

use super::retraction_cut::Deltas;
#[cfg(verus_keep_ghost)]
use {
    super::retraction_cut::{Names, hidden, hidden_by, hides, masked, merges, naming, reads_names, recorded, seen_prefix, stamps},
    vstd::prelude::*,
};

/// Which of the masks of a block names a row that the block does not have.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Beyond {
    Base,
    Delta,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a read at `cut` finds the row hidden, by the base or by a delta that it sees. `names` says whether a mask holds it.
pub(super) open spec fn gone<T>(base: T, deltas: Seq<(Version, T)>, names: spec_fn(T) -> bool, cut: u64) -> bool {
    masked(names(base), stamps(deltas), naming(deltas, names), cut)
}

/// Membership after the callback has consumed exactly the first `count` deltas.
// lean-link: series_slot = RTDB.Erase.SeriesInstant.Slot.openAt
pub open spec fn prefix_masked(base: bool, names: Seq<bool>, count: int) -> bool {
    base || (exists|k: int| 0 <= k && k < count && #[trigger] names[k])
}

/// Whether one of the first `count` deltas names the row.
spec fn among<T>(deltas: Seq<(Version, T)>, names: spec_fn(T) -> bool, count: int) -> bool {
    exists|i: int| 0 <= i < count && names((#[trigger] deltas[i]).1)
}

proof fn gone_is_hidden<T>(base: T, deltas: Seq<(Version, T)>, names: spec_fn(T) -> bool, cut: u64)
    ensures gone(base, deltas, names, cut) == (names(base) || hidden(deltas, names, cut)),
{}

proof fn one_more_among<T>(deltas: Seq<(Version, T)>, names: spec_fn(T) -> bool, count: int)
    requires 0 <= count < deltas.len(),
    ensures among(deltas, names, count + 1) == (among(deltas, names, count) || names(deltas[count].1)),
{
    if among(deltas, names, count) {
        let i = choose|i: int| 0 <= i < count && names((#[trigger] deltas[i]).1);
        assert(0 <= i < count + 1 && names(deltas[i].1));
    }
    if among(deltas, names, count + 1) {
        let i = choose|i: int| 0 <= i < count + 1 && names((#[trigger] deltas[i]).1);
        if i < count { assert(names(deltas[i].1)); }
    }
}

/// One result of applying `op` to exactly the first `count` deltas, in order.
/// This relation needs no interpretation of the masks, or even a deterministic operation.
#[verifier::opaque]
pub(super) open spec fn applied<T, F: Fn(T, &T) -> T>(
    op: F, first: T, deltas: Seq<(Version, T)>, count: int, out: T,
) -> bool
    decreases count,
{
    if count <= 0 {
        count == 0 && out == first
    } else {
        count <= deltas.len() && exists|prev: T|
            #[trigger] call_ensures(op, (prev, &deltas[count - 1].1), out)
            && applied(op, first, deltas, count - 1, prev)
    }
}

proof fn one_more_step<T, F: Fn(T, &T) -> T>(
    op: F, first: T, deltas: Seq<(Version, T)>, count: int, prev: T, out: T,
)
    requires
        0 <= count < deltas.len(), applied(op, first, deltas, count, prev),
        call_ensures(op, (prev, &deltas[count].1), out),
    ensures applied(op, first, deltas, count + 1, out),
{
    reveal(applied);
    assert(call_ensures(op, (prev, &deltas[(count + 1) - 1].1), out)
        && applied(op, first, deltas, (count + 1) - 1, prev));
    assert(exists|held: T| #[trigger] call_ensures(op, (held, &deltas[(count + 1) - 1].1), out)
        && applied(op, first, deltas, (count + 1) - 1, held));
}

pub(super) open spec fn joins<T, J: Fn(T, &T) -> T>(join: J, names: Names<T>) -> bool {
    forall|held: T, more: &T, joined: T| #[trigger] call_ensures(join, (held, more), joined)
        ==> names(joined) == (names(held) || names(*more))
}

proof fn joined_rows<T, J: Fn(T, &T) -> T>(
    join: J, first: T, deltas: Seq<(Version, T)>, count: int, out: T, names: Names<T>,
)
    requires 0 <= count <= deltas.len(), applied(join, first, deltas, count, out), joins(join, names),
    ensures
        names(out) == (names(first) || among(deltas, names, count)),
        names(out) == prefix_masked(names(first), naming(deltas, names), count),
    decreases count,
{
    reveal(applied);
    if count > 0 {
        let prev = choose|prev: T| #[trigger] call_ensures(join, (prev, &deltas[count - 1].1), out)
            && applied(join, first, deltas, count - 1, prev);
        joined_rows(join, first, deltas, count - 1, prev, names);
        one_more_among(deltas, names, count - 1);
    }
    if among(deltas, names, count) {
        let k = choose|k: int| 0 <= k < count && names((#[trigger] deltas[k]).1);
        assert(naming(deltas, names)[k]);
    }
    if !names(first) && prefix_masked(false, naming(deltas, names), count) {
        let k = choose|k: int| 0 <= k && k < count && #[trigger] naming(deltas, names)[k];
        assert(names(deltas[k].1));
    }
}

pub(super) open spec fn subtracts<T, L: Fn(T, &T) -> T>(less: L, names: Names<T>) -> bool {
    forall|held: T, taken: &T, left: T| #[trigger] call_ensures(less, (held, taken), left)
        ==> names(left) == (names(held) && !names(*taken))
}

proof fn remaining_rows<T, L: Fn(T, &T) -> T>(
    less: L, first: T, deltas: Seq<(Version, T)>, count: int, out: T, names: Names<T>,
)
    requires 0 <= count <= deltas.len(), applied(less, first, deltas, count, out), subtracts(less, names),
    ensures names(out) == (names(first) && !among(deltas, names, count)),
    decreases count,
{
    reveal(applied);
    if count > 0 {
        let prev = choose|prev: T| #[trigger] call_ensures(less, (prev, &deltas[count - 1].1), out)
            && applied(less, first, deltas, count - 1, prev);
        remaining_rows(less, first, deltas, count - 1, prev, names);
        one_more_among(deltas, names, count - 1);
    }
}

/// Subtract the base first, then all and only the visible deltas in version order.
pub(super) open spec fn remaining<T, L: Fn(T, &T) -> T>(
    less: L, more: T, base: T, deltas: Seq<(Version, T)>, cut: u64, out: T,
) -> bool {
    exists|first: T, count: int| call_ensures(less, (more, &base), first)
        && seen_prefix(stamps(deltas), cut, count) && #[trigger] applied(less, first, deltas, count, out)
}

pub(super) open spec fn tracks_row<T, L: Fn(T, &T) -> T, J: FnOnce(T, T) -> T, C: Fn(&T) -> usize>(
    less: L, join: J, count: C, names: Names<T>,
) -> bool {
    &&& subtracts(less, names)
    &&& merges(join, names)
    &&& forall|mask: &T, rows: usize| #[trigger] call_ensures(count, (mask,), rows) && rows == 0 ==> !names(*mask)
}

/// What a read sees of the deltas is the prefix that it takes.
proof fn the_seen_hide<T>(deltas: Seq<(Version, T)>, names: spec_fn(T) -> bool, cut: u64, seen: int)
    requires seen_prefix(stamps(deltas), cut, seen),
    ensures hidden(deltas, names, cut) == among(deltas, names, seen),
{
    if among(deltas, names, seen) {
        let i = choose|i: int| 0 <= i < seen && names((#[trigger] deltas[i]).1);
        assert(stamps(deltas)[i] <= cut);
        hides(deltas, names, cut, i);
    }
    if hidden(deltas, names, cut) {
        let i = hidden_by(deltas, names, cut);
        if seen <= i { assert(cut < stamps(deltas)[i]); }
        assert(names(deltas[i].1));
    }
}

/// A row that is gone for one reader is gone for every later one.
pub(super) proof fn what_is_gone_stays_gone<T>(
    base: T, deltas: Seq<(Version, T)>, names: spec_fn(T) -> bool, early: u64, late: u64,
)
    requires early <= late, gone(base, deltas, names, early),
    ensures gone(base, deltas, names, late),
{
    if !names(base) {
        gone_is_hidden(base, deltas, names, early);
        let i = hidden_by(deltas, names, early);
        hides(deltas, names, late, i);
    }
}

/// A reader finds a row gone that is retracted at or before its opening, and one that only later masks name it keeps.
pub(super) proof fn a_reader_misses_what_was_retracted_by_its_opening<T>(
    base: T, deltas: Seq<(Version, T)>, names: spec_fn(T) -> bool, opening: u64,
)
    ensures
        forall|i: int| 0 <= i < deltas.len() && names((#[trigger] deltas[i]).1) && deltas[i].0.0 <= opening
            ==> gone(base, deltas, names, opening),
        !names(base) && (forall|i: int| 0 <= i < deltas.len() && names((#[trigger] deltas[i]).1) ==> opening < deltas[i].0.0)
            ==> !gone(base, deltas, names, opening),
{
    gone_is_hidden(base, deltas, names, opening);
    assert forall|i: int| 0 <= i < deltas.len() && names((#[trigger] deltas[i]).1) && deltas[i].0.0 <= opening
        implies gone(base, deltas, names, opening) by {
        hides(deltas, names, opening, i);
    }
    if hidden(deltas, names, opening) {
        let i = hidden_by(deltas, names, opening);
        assert(names(deltas[i].1) && deltas[i].0.0 <= opening);
    }
}

}

/// The rows that are gone for a read at `cut`: `base` joined with each delta that the read sees.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        deltas.well(),
        forall|held: T, more: &T| #[trigger] call_requires(join, (held, more)),
    ensures
        exists|count: int| seen_prefix(stamps(deltas.list()), cut.0, count)
            && #[trigger] applied(join, base, deltas.list(), count, out)
            && (forall|names: Names<T>| #[trigger] joins(join, names) ==>
                names(out) == prefix_masked(names(base), naming(deltas.list(), names), count)),
        forall|names: Names<T>| #[trigger] joins(join, names) ==>
            names(out) == gone(base, deltas.list(), names, cut.0),
))]
pub(super) fn gathered<T, J: Fn(T, &T) -> T>(base: T, deltas: &Deltas<T>, cut: Version, join: J) -> T {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost list = deltas.list(); let ghost first = base; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(applied(join, first, list, 0, first)) by { reveal(applied); } }
    let seen = deltas.seen(cut);
    let mut out = base;
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= seen@.len() <= list.len(), seen@ == list.subrange(0, seen@.len() as int),
            seen_prefix(stamps(list), cut.0, seen@.len() as int),
            forall|held: T, more: &T| #[trigger] call_requires(join, (held, more)),
            applied(join, first, list, at as int, out),
        decreases seen@.len() - at,
    ))]
    while at < seen.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost prev = out; }
        out = join(out, &seen[at].1);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(seen@[at as int] == list[at as int]);
            one_more_step(join, first, list, at as int, prev, out);
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|names: Names<T>| #[trigger] joins(join, names) implies
            names(out) == gone(first, list, names, cut.0)
            && names(out) == prefix_masked(names(first), naming(list, names), at as int) by {
            joined_rows(join, first, list, at as int, out, names);
            the_seen_hide(list, names, cut.0, at as int);
            gone_is_hidden(first, list, names, cut.0);
        }
    }
    out
}

/// The rows of `more` that a read at `cut` still sees: those that neither `base` nor a delta that it sees has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        deltas.well(),
        forall|held: T, taken: &T| #[trigger] call_requires(less, (held, taken)),
    ensures
        remaining(less, more, *base, deltas.list(), cut.0, out),
        forall|names: Names<T>| #[trigger] subtracts(less, names) ==>
            names(out) == (names(more) && !gone(*base, deltas.list(), names, cut.0)),
))]
fn still_seen<T, L: Fn(T, &T) -> T>(base: &T, deltas: &Deltas<T>, cut: Version, more: T, less: L) -> T {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost list = deltas.list(); let ghost whole = more; }
    let seen = deltas.seen(cut);
    let mut out = less(more, base);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost first = out; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(applied(less, first, list, 0, first)) by { reveal(applied); } }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= seen@.len() <= list.len(), seen@ == list.subrange(0, seen@.len() as int),
            seen_prefix(stamps(list), cut.0, seen@.len() as int),
            call_ensures(less, (whole, base), first),
            forall|held: T, taken: &T| #[trigger] call_requires(less, (held, taken)),
            applied(less, first, list, at as int, out),
        decreases seen@.len() - at,
    ))]
    while at < seen.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost prev = out; }
        out = less(out, &seen[at].1);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(seen@[at as int] == list[at as int]);
            one_more_step(less, first, list, at as int, prev, out);
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|names: Names<T>| #[trigger] subtracts(less, names) implies
            names(out) == (names(whole) && !gone(*base, list, names, cut.0)) by {
            remaining_rows(less, first, list, at as int, out, names);
            the_seen_hide(list, names, cut.0, at as int);
            gone_is_hidden(*base, list, names, cut.0);
        }
    }
    out
}

/// Records that the rows of `more` are gone from `committed_at` on, and answers how many of them a read there still saw. No
/// earlier read loses a row, and every row that was gone stays so. Where none is new, nothing is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(added =>
    requires
        old(deltas).well(),
        forall|held: T, taken: &T| #[trigger] call_requires(less, (held, taken)),
        forall|held: T, new: T| #[trigger] call_requires(join, (held, new)),
        forall|mask: &T| #[trigger] call_requires(count, (mask,)),
    ensures
        final(deltas).well(),
        added == 0 ==> final(deltas).list() == old(deltas).list(),
        exists|kept: T| #[trigger] remaining(less, more, *base, old(deltas).list(), committed_at.0, kept)
            && call_ensures(count, (&kept,), added)
            && (added > 0 ==> recorded(old(deltas).list(), final(deltas).list(), committed_at, kept, join)),
        forall|names: Names<T>, cut: u64| tracks_row(less, join, count, names) ==>
            #[trigger] gone(*base, final(deltas).list(), names, cut)
            == (gone(*base, old(deltas).list(), names, cut) || (names(more) && committed_at.0 <= cut)),
))]
pub(super) fn record<T, L: Fn(T, &T) -> T, J: FnOnce(T, T) -> T, C: Fn(&T) -> usize>(
    base: &T, deltas: &mut Deltas<T>, committed_at: Version, more: T, less: L, join: J, count: C,
) -> usize {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = deltas.list(); let ghost whole = more; }
    let new = still_seen(base, &*deltas, committed_at, more, less);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost kept = new; }
    let added = count(&new);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|names: Names<T>, cut: u64| subtracts(less, names) && committed_at.0 <= cut && names(whole) && !names(kept)
            implies #[trigger] gone(*base, before, names, cut) by {
            what_is_gone_stays_gone(*base, before, names, committed_at.0, cut);
        }
        if added == 0 {
            assert forall|names: Names<T>, cut: u64| tracks_row(less, join, count, names) && names(whole) && committed_at.0 <= cut
                implies #[trigger] gone(*base, before, names, cut) by {
                assert(call_ensures(count, (&kept,), added));
                assert(!names(kept));
            }
        }
    }
    if added == 0 { return 0; }
    deltas.record(committed_at, new, join);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|names: Names<T>, cut: u64| tracks_row(less, join, count, names) implies
            #[trigger] gone(*base, deltas.list(), names, cut)
            == (gone(*base, before, names, cut) || (names(whole) && committed_at.0 <= cut)) by {
            assert(subtracts(less, names));
            assert(merges(join, names));
            assert(names(kept) == (names(whole) && !gone(*base, before, names, committed_at.0)));
            gone_is_hidden(*base, deltas.list(), names, cut);
            gone_is_hidden(*base, before, names, cut);
            assert(hidden(deltas.list(), names, cut)
                == (hidden(before, names, cut) || (names(kept) && committed_at.0 <= cut)));
        }
    }
    added
}

/// The base with every delta up to `floor` folded into it, which leaves the deltas. No read from the floor on changes, and
/// no read at all finds a row again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        old(deltas).well(),
        forall|held: T, more: &T| #[trigger] call_requires(join, (held, more)),
    ensures
        final(deltas).well(),
        exists|count: int| seen_prefix(stamps(old(deltas).list()), floor.0, count)
            && final(deltas).list() == old(deltas).list().subrange(count, old(deltas).list().len() as int)
            && #[trigger] applied(join, base, old(deltas).list(), count, out),
        forall|names: Names<T>, cut: u64| joins(join, names) && gone(base, old(deltas).list(), names, cut)
            ==> #[trigger] gone(out, final(deltas).list(), names, cut),
        forall|names: Names<T>, cut: u64| joins(join, names) && floor.0 <= cut ==>
            #[trigger] gone(out, final(deltas).list(), names, cut) == gone(base, old(deltas).list(), names, cut),
))]
pub(super) fn folded<T, J: Fn(T, &T) -> T>(base: T, deltas: &mut Deltas<T>, floor: Version, join: J) -> T {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = deltas.list(); let ghost first = base; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(applied(join, first, before, 0, first)) by { reveal(applied); } }
    let taken = deltas.take_through(floor);
    let mut out = base;
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= taken@.len() <= before.len(), taken@ == before.subrange(0, taken@.len() as int),
            seen_prefix(stamps(before), floor.0, taken@.len() as int),
            deltas.well(), deltas.list() == before.subrange(taken@.len() as int, before.len() as int),
            forall|held: T, more: &T| #[trigger] call_requires(join, (held, more)),
            applied(join, first, before, at as int, out),
        decreases taken@.len() - at,
    ))]
    while at < taken.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost prev = out; }
        out = join(out, &taken[at].1);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(taken@[at as int] == before[at as int]);
            one_more_step(join, first, before, at as int, prev, out);
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let count = at as int;
        let after = deltas.list();
        assert forall|names: Names<T>, cut: u64| joins(join, names) && gone(first, before, names, cut)
            implies #[trigger] gone(out, after, names, cut) by {
            joined_rows(join, first, before, count, out, names);
            gone_is_hidden(first, before, names, cut);
            gone_is_hidden(out, after, names, cut);
            if hidden(before, names, cut) {
                let i = hidden_by(before, names, cut);
                if i < count {
                    assert(names(before[i].1));
                } else {
                    assert(after[i - count] == before[i]);
                    hides(after, names, cut, i - count);
                }
            }
        }
        assert forall|names: Names<T>, cut: u64| joins(join, names) && floor.0 <= cut implies
            #[trigger] gone(out, after, names, cut) == gone(first, before, names, cut) by {
            joined_rows(join, first, before, count, out, names);
            gone_is_hidden(first, before, names, cut);
            gone_is_hidden(out, after, names, cut);
            if among(before, names, count) {
                let i = choose|i: int| 0 <= i < count && names((#[trigger] before[i]).1);
                assert(stamps(before)[i] <= floor.0);
                hides(before, names, cut, i);
            }
            if hidden(after, names, cut) {
                let i = hidden_by(after, names, cut);
                assert(before[i + count] == after[i]);
                hides(before, names, cut, i + count);
            }
        }
    }
    out
}

/// The first failing check decides the rejection. Even a checker with no row model must have
/// accepted the base and every earlier delta before a delta can be blamed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|mask: &T| #[trigger] call_requires(fits, (mask,)),
    ensures
        call_ensures(fits, (base,), out != Err(Beyond::Base)),
        out is Ok ==> forall|i: int| 0 <= i < deltas@.len()
            ==> #[trigger] call_ensures(fits, (&deltas@[i].1,), true),
        out == Err(Beyond::Delta) ==> exists|i: int| 0 <= i < deltas@.len()
            && #[trigger] call_ensures(fits, (&deltas@[i].1,), false)
            && (forall|j: int| 0 <= j < i ==> #[trigger] call_ensures(fits, (&deltas@[j].1,), true)),
        forall|names: Names<T>| #[trigger] reads_names(fits, names) ==> {
            &&& out is Ok <==> names(*base) && forall|i: int| 0 <= i < deltas@.len() ==> names((#[trigger] deltas@[i]).1)
            &&& out == Err(Beyond::Base) <==> !names(*base)
            &&& out == Err(Beyond::Delta) <==> names(*base)
                && exists|i: int| 0 <= i < deltas@.len() && !names((#[trigger] deltas@[i]).1)
        },
))]
pub(super) fn each_fits<T, F: Fn(&T) -> bool>(base: &T, deltas: &[(Version, T)], fits: F) -> Result<(), Beyond> {
    if !fits(base) { return Err(Beyond::Base); }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= deltas@.len(), call_ensures(fits, (base,), true),
            forall|mask: &T| #[trigger] call_requires(fits, (mask,)),
            forall|i: int| 0 <= i < at ==> #[trigger] call_ensures(fits, (&deltas@[i].1,), true),
        decreases deltas@.len() - at,
    ))]
    while at < deltas.len() {
        if !fits(&deltas[at].1) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(call_ensures(fits, (&deltas@[at as int].1,), false));
                assert forall|names: Names<T>| #[trigger] reads_names(fits, names) implies
                    !names(deltas@[at as int].1) by {}
            }
            return Err(Beyond::Delta);
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|names: Names<T>| #[trigger] reads_names(fits, names) implies
            forall|i: int| 0 <= i < deltas@.len() ==> names((#[trigger] deltas@[i]).1) by {
            assert forall|i: int| 0 <= i < deltas@.len() implies names((#[trigger] deltas@[i]).1) by {
                assert(call_ensures(fits, (&deltas@[i].1,), true));
            }
        }
    }
    Ok(())
}

/// Whether a mask whose last row is `last` names only rows of a block of `len`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match last { Some(row) => row < len, None => true }))]
pub(super) fn within(last: Option<u32>, len: usize) -> bool {
    match last { Some(row) => (row as usize) < len, None => true }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn put(base: u8, deltas: &mut Deltas<u8>, at: u64, rows: u8) -> usize {
        record(&base, deltas, Version(at), rows, |held, gone| held & !gone, |held, new| held | new, |mask| mask.count_ones() as usize)
    }

    fn at(base: u8, deltas: &Deltas<u8>, cut: u64) -> u8 { gathered(base, deltas, Version(cut), |held, more| held | more) }

    #[test]
    fn a_row_is_gone_from_its_first_retraction_on_and_for_no_earlier_reader() {
        let mut deltas = Deltas::new();
        assert_eq!(put(0b1, &mut deltas, 5, 0b011), 1);
        assert_eq!(put(0b1, &mut deltas, 7, 0b011), 0);
        assert_eq!(put(0b1, &mut deltas, 3, 0b110), 2, "an older retraction hides the row for the readers between");
        assert_eq!(put(0b1, &mut deltas, 5, 0b1000), 1);
        assert_eq!([2, 3, 4, 5, 9].map(|cut| at(0b1, &deltas, cut)), [0b1, 0b111, 0b111, 0b1111, 0b1111]);
        for cut in 2..=6 {
            let mask = at(0b1, &deltas, cut);
            for bit in [1u8, 2, 4, 8, 16] {
                let point = super::super::retraction_cut::masked_at(0b1 & bit != 0, deltas.all(), Version(cut), |rows| *rows & bit != 0);
                assert_eq!(point, mask & bit != 0);
            }
        }

        let before = deltas.clone();
        let base = folded(0b1, &mut deltas, Version(4), |held, more| held | more);
        assert_eq!((base, deltas.all().len()), (0b111, 1));
        for cut in 4..9 { assert_eq!(at(base, &deltas, cut), at(0b1, &before, cut)); }
    }

    #[test]
    fn the_mask_that_names_a_row_too_many_is_told() {
        let fits = |deltas: &[(Version, u8)]| each_fits(&1, deltas, |last| *last < 4);
        assert_eq!(fits(&[(Version(1), 3)]), Ok(()));
        assert_eq!(fits(&[(Version(1), 3), (Version(2), 4)]), Err(Beyond::Delta));
        assert_eq!(each_fits(&4, &[(Version(1), 4)], |last| *last < 4), Err(Beyond::Base));
        assert!(within(None, 0) && within(Some(4), 5) && !within(Some(5), 5));
    }
}
