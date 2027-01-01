//! What each signed entry adds to a read of an index, and which versions stand by it.
//!
//! A read by valid time weighs an entry by how much of its slice lies in the window. The assertions of a version name its
//! slices and the retractions name the parts that ended, so the signed widths add up to the number of instants at which
//! the version still stands: the version is an answer where the sum is above zero. A block of entries is passed over only
//! where none of them can weigh anything, and compaction drops a pair only where no cut that is still read tells it from
//! nothing. The Verus area is `section_selection`.

#![allow(unexpected_cfgs)]

use super::blocks::{self, Reach};
#[cfg(verus_keep_ghost)]
use super::blocks::shown;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A half-open window of one clock.
#[derive(Clone, Copy)]
pub(super) struct Window {
    pub from: i64,
    pub to: i64,
}

/// The valid time that an entry names, and the instant at which its row expires.
#[derive(Clone, Copy)]
pub(super) struct Slice {
    pub from: i64,
    pub to: i64,
    pub expiry: i64,
}

/// What a read asks of one entry: its position, when its version began, when the entry was written, and its slice.
#[derive(Clone, Copy)]
pub(super) struct Edit {
    pub at: u64,
    pub system_from: i64,
    pub time: i64,
    pub slice: Option<Slice>,
}

/// The same selection supplies the necessary block conditions and exact leaf weight.
#[derive(Clone, Copy)]
pub(super) enum Selection {
    All,
    Writes { after: u64 },
    Valid { window: Window, now: i64 },
    Bitemporal { window: Window, now: i64, system: Window },
}

/// The signed sum of one version so far, and an entry that asserts it.
pub(super) struct Net<T> {
    sum: i128,
    assertion: Option<T>,
}

/// The sign and the system time of an entry.
#[derive(Clone, Copy)]
pub(super) struct Mark {
    pub asserts: bool,
    pub time: i64,
}

/// What compaction does with two entries of one version.
pub(super) enum Pair {
    /// The version was asserted or retracted twice.
    Twice,
    Dropped,
    Kept,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The first instant of the system window at which a version exists.
pub(super) open spec fn first_seen(system_from: int, system: Window) -> int {
    if system_from > system.from { system_from } else { system.from as int }
}

/// How much of a slice a window shows.
pub(super) open spec fn width(slice: Option<Slice>, window: Window, now: int) -> int {
    match slice {
        Some(slice) => shown(slice.from as int, slice.to as int, window.from as int, window.to as int, now, slice.expiry as int),
        None => 0,
    }
}

/// What an entry adds to a read at the cut, before its sign.
pub(super) open spec fn adds(selection: Selection, cut: u64, edit: Edit) -> int {
    if edit.at > cut {
        0
    } else {
        match selection {
            Selection::All => 1,
            Selection::Writes { after } => if edit.at > after { 1 } else { 0 },
            Selection::Valid { window, now } => width(edit.slice, window, now as int),
            Selection::Bitemporal { window, now, system } => {
                let first = first_seen(edit.system_from as int, system);
                if first < system.to && edit.time <= first { width(edit.slice, window, now as int) } else { 0 }
            },
        }
    }
}

/// The bounds of a block hold the position and the slice of an entry.
pub(super) open spec fn bounds(reach: Reach, edit: Edit) -> bool {
    &&& reach.holds(edit.at)
    &&& match edit.slice {
        Some(slice) => reach.holds_slice(
            if edit.system_from > edit.time { edit.system_from } else { edit.time }, slice.from, slice.to, slice.expiry),
        None => true,
    }
}

/// What the parts of a version add up to: how much each one adds, whether it asserts, and the entry.
#[verifier::opaque]
pub(super) open spec fn total<T>(parts: Seq<(int, bool, T)>) -> int
    decreases parts.len(),
{
    if parts.len() == 0 {
        0
    } else {
        let last = parts.last();
        total(parts.drop_last()) + if last.1 { last.0 } else { -last.0 }
    }
}

/// The part asserts its version inside the read.
pub(super) open spec fn vouches<T>(part: (int, bool, T)) -> bool { part.1 && part.0 > 0 }

/// `net` is what stands after `parts`.
pub(super) closed spec fn folds<T>(net: Net<T>, parts: Seq<(int, bool, T)>) -> bool {
    &&& net.sum == total(parts)
    &&& match net.assertion {
        Some(entry) => exists|i: int| 0 <= i < parts.len() && vouches(#[trigger] parts[i]) && parts[i].2 == entry,
        None => forall|i: int| 0 <= i < parts.len() ==> !vouches(#[trigger] parts[i]),
    }
}

/// Another entry can be added to the sum. No read has the 2^62 entries that would leave these bounds (`a_sum_has_room`).
pub(super) closed spec fn has_room<T>(net: Net<T>) -> bool {
    -85070591730234615865843651857942052864 <= net.sum <= 85070591730234615865843651857942052864
}

pub(super) proof fn a_sum_has_room<T>(net: Net<T>, parts: Seq<(int, bool, T)>)
    requires
        folds(net, parts),
        parts.len() <= 0x4000_0000_0000_0000,
        forall|i: int| 0 <= i < parts.len() ==> 0 <= (#[trigger] parts[i]).0 <= u64::MAX,
    ensures has_room(net),
{
    a_sum_is_small(parts);
}

proof fn a_sum_is_small<T>(parts: Seq<(int, bool, T)>)
    requires forall|i: int| 0 <= i < parts.len() ==> 0 <= (#[trigger] parts[i]).0 <= u64::MAX,
    ensures -(parts.len() * 0x1_0000_0000_0000_0000) <= total(parts) <= parts.len() * 0x1_0000_0000_0000_0000,
    decreases parts.len(),
{
    reveal(total);
    if parts.len() > 0 {
        let rest = parts.drop_last();
        assert forall|i: int| 0 <= i < rest.len() implies 0 <= (#[trigger] rest[i]).0 <= u64::MAX by {
            assert(rest[i] == parts[i]);
        }
        a_sum_is_small(rest);
        assert(parts.last() == parts[parts.len() - 1]);
    }
}

/// Without an assertion nothing is above zero.
proof fn retractions_add_nothing<T>(parts: Seq<(int, bool, T)>)
    requires
        forall|i: int| 0 <= i < parts.len() ==> (#[trigger] parts[i]).0 >= 0,
        forall|i: int| 0 <= i < parts.len() ==> !vouches(#[trigger] parts[i]),
    ensures total(parts) <= 0,
    decreases parts.len(),
{
    reveal(total);
    if parts.len() > 0 {
        let rest = parts.drop_last();
        assert forall|i: int| 0 <= i < rest.len() implies (#[trigger] rest[i]).0 >= 0 && !vouches(rest[i]) by {
            assert(rest[i] == parts[i]);
        }
        retractions_add_nothing(rest);
        assert(parts.last() == parts[parts.len() - 1]);
        assert(!vouches(parts[parts.len() - 1]));
    }
}

/// What an entry adds to a count at a system time.
pub(super) open spec fn written(mark: Mark, time: int) -> int {
    if mark.time <= time { if mark.asserts { 1 } else { -1 } } else { 0 }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Selection {
    /// Whether the slice of an entry matters. Where it does not, the reader need not decode it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures !out ==> forall|cut: u64, edit: Edit, slice: Option<Slice>|
            #[trigger] adds(self, cut, Edit { slice, ..edit }) == adds(self, cut, edit),
    ))]
    pub(super) fn reads_slices(self) -> bool {
        match self {
            Self::All | Self::Writes { .. } => false,
            Self::Valid { .. } | Self::Bitemporal { .. } => true,
        }
    }

    /// What an entry adds to a read at the cut, before its sign. Zero says that the read does not see the entry.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == adds(self, cut, edit), 0 <= out <= u64::MAX,
    ))]
    pub(super) fn weight(self, cut: u64, edit: Edit) -> i128 {
        if edit.at > cut { return 0; }
        match self {
            Self::All => 1,
            Self::Writes { after } => if edit.at > after { 1 } else { 0 },
            Self::Valid { window, now } => shown_width(edit.slice, window, now),
            Self::Bitemporal { window, now, system } => {
                let first = if edit.system_from > system.from { edit.system_from } else { system.from };
                if first < system.to && edit.time <= first { shown_width(edit.slice, window, now) } else { 0 }
            }
        }
    }

    /// Whether an entry inside these bounds can add anything. A block for which this says no holds nothing of the answer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|edit: Edit| bounds(*reach, edit) && #[trigger] adds(self, cut, edit) > 0 ==> out,
    ))]
    pub(super) fn may_meet(self, cut: u64, reach: &Reach) -> bool {
        reach.first_at <= cut && match self {
            Self::All => true,
            Self::Writes { after } => after < reach.last_at,
            Self::Valid { window, now } =>
                blocks::live_width(reach.from, reach.to, window.from, window.to, now, reach.last_expiry) > 0,
            Self::Bitemporal { window, now, system } =>
                reach.first_system < system.to
                    && blocks::live_width(reach.from, reach.to, window.from, window.to, now, reach.last_expiry) > 0,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == width(slice, window, now as int), 0 <= out <= u64::MAX,
))]
fn shown_width(slice: Option<Slice>, window: Window, now: i64) -> i128 {
    match slice {
        Some(slice) => blocks::live_width(slice.from, slice.to, window.from, window.to, now, slice.expiry),
        None => 0,
    }
}

/// The bounds of a block, with another entry in it. A signed piece requires both its version and this edit by the instant
/// that a read samples.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bounds(out, edit),
        forall|other: Edit| bounds(reach, other) ==> #[trigger] bounds(out, other),
))]
pub(super) fn taking(reach: Reach, edit: Edit) -> Reach {
    let reach = reach.with(edit.at);
    match edit.slice {
        Some(slice) => reach.with_slice(
            if edit.system_from > edit.time { edit.system_from } else { edit.time }, slice.from, slice.to, slice.expiry),
        None => reach,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Net<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures folds(out, Seq::<(int, bool, T)>::empty()), has_room(out),
    ))]
    pub(super) fn nothing() -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(total); }
        Self { sum: 0, assertion: None }
    }

    /// Takes the next entry of the version, which adds `amount` before its sign.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires 0 <= amount <= u64::MAX, has_room(self),
        ensures forall|parts: Seq<(int, bool, T)>| #[trigger] folds(self, parts)
            ==> folds(out, parts.push((amount as int, asserts, entry))),
    ))]
    pub(super) fn with(self, amount: i128, asserts: bool, entry: T) -> Self {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = self; let ghost last = (amount as int, asserts, entry); }
        let Self { sum, assertion } = self;
        let out = if !asserts {
            Self { sum: sum - amount, assertion }
        } else if amount > 0 {
            Self { sum: sum + amount, assertion: Some(entry) }
        } else {
            Self { sum, assertion }
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|parts: Seq<(int, bool, T)>| #[trigger] folds(before, parts) implies folds(out, parts.push(last)) by {
                reveal(total);
                let all = parts.push(last);
                assert(all.drop_last() =~= parts);
                assert(all.last() == last);
                assert(all[parts.len() as int] == last);
                assert forall|i: int| 0 <= i < parts.len() implies #[trigger] all[i] == parts[i] by {}
                if out.assertion is Some && !(asserts && amount > 0) {
                    let i = choose|i: int| 0 <= i < parts.len() && vouches(#[trigger] parts[i])
                        && parts[i].2 == out.assertion->0;
                    assert(vouches(all[i]) && all[i].2 == out.assertion->0);
                }
            }
        }
        out
    }

    /// An entry that asserts the version, where the version stands.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|parts: Seq<(int, bool, T)>| #[trigger] folds(self, parts)
            && (forall|i: int| 0 <= i < parts.len() ==> (#[trigger] parts[i]).0 >= 0) ==> {
                &&& out is Some <==> total(parts) > 0
                &&& out is Some ==> exists|i: int| 0 <= i < parts.len() && vouches(#[trigger] parts[i]) && parts[i].2 == out->0
            },
    ))]
    pub(super) fn standing(self) -> Option<T> {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|parts: Seq<(int, bool, T)>| #[trigger] folds(self, parts)
                && (forall|i: int| 0 <= i < parts.len() ==> (#[trigger] parts[i]).0 >= 0)
                && total(parts) > 0 implies self.assertion is Some by {
                if self.assertion is None { retractions_add_nothing(parts); }
            }
        }
        if self.sum > 0 { self.assertion } else { None }
    }
}

/// What compaction does with two entries of one version that follow each other, where `more` says that a third follows. No
/// reader takes a cut below the horizon, so a pair that was written by then adds nothing to any answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Twice <==> first.asserts == second.asserts || more,
        out is Dropped ==> forall|time: int| horizon <= time ==> #[trigger] written(first, time) + written(second, time) == 0,
        !(out is Twice) && first.time <= horizon && second.time <= horizon ==> out is Dropped,
))]
pub(super) fn pair(first: Mark, second: Mark, more: bool, horizon: i64) -> Pair {
    if first.asserts == second.asserts || more { return Pair::Twice; }
    if first.time > horizon || second.time > horizon { Pair::Kept } else { Pair::Dropped }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        input is None ==> out is All,
        input matches Some(pair) ==> out == (Selection::Valid { window: pair.0, now: pair.1 }),
))]
pub(super) fn summary_selection(input: Option<(Window, i64)>) -> Selection {
    match input {
        None => Selection::All,
        Some((window, now)) => Selection::Valid { window, now },
    }
}
