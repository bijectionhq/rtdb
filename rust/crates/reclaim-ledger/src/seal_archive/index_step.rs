//! The index of the archived packs: which one holds a position, where a new one goes, and which may be let go. Verus area
//! `seal_index`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Lsn;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::kept::Entry;

/// What the index does with a pack that was stored.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Place {
    /// The index names it, or collection let go of everything up to its end.
    Stands,
    At(usize),
    /// It crosses what the index holds, or cannot be a pack here.
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn lies(pack: Entry, at: int, retired: u64) -> bool {
    &&& retired < pack.range.first.0 <= pack.range.last.0
    &&& pack.birth ==> at == 0 && retired == 0
}

/// The packs ascend above `retired`, no two hold one position, and only the first of a whole log holds the birth.
pub(super) open spec fn ordered(packs: Seq<Entry>, retired: u64) -> bool {
    &&& forall|i: int| 0 <= i < packs.len() ==> lies(#[trigger] packs[i], i, retired)
    &&& forall|i: int, j: int| 0 <= i < j < packs.len() ==> (#[trigger] packs[i]).range.last.0 < (#[trigger] packs[j]).range.first.0
}

}

/// Whether stored packs can be an index. Any other index is damaged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ordered(packs@, retired.0)))]
pub(super) fn sound(packs: &[Entry], retired: Lsn) -> bool {
    let mut previous = retired.0;
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= packs@.len(), retired.0 <= previous,
            at == 0 ==> previous == retired.0,
            at > 0 ==> previous == packs@[at - 1].range.last.0,
            ordered(packs@.take(at as int), retired.0),
            forall|i: int| 0 <= i < at ==> (#[trigger] packs@[i]).range.last.0 <= previous,
        decreases packs@.len() - at,
    ))]
    while at < packs.len() {
        let pack = packs[at];
        #[cfg(verus_keep_ghost)]
        proof! {
            if ordered(packs@, retired.0) {
                assert(lies(packs@[at as int], at as int, retired.0));
                if at > 0 { assert(packs@[at - 1].range.last.0 < packs@[at as int].range.first.0); }
                assert(previous < pack.range.first.0);
            }
        }
        if (pack.birth && (at != 0 || retired.0 != 0)) || pack.range.first.0 <= previous || pack.range.last.0 < pack.range.first.0 {
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let (was, now) = (packs@.take(at as int), packs@.take(at + 1));
            assert(forall|i: int| 0 <= i < at ==> #[trigger] now[i] == was[i]);
            assert(now[at as int] == pack);
        }
        previous = pack.range.last.0;
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(packs@.take(packs@.len() as int) =~= packs@); }
    true
}

/// How many packs end below `position`. The next one is the only one that can hold it. `retired` is where the index begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(packs@, retired.0),
    ensures
        out <= packs@.len(),
        forall|i: int| 0 <= i < out ==> (#[trigger] packs@[i]).range.last.0 < position.0,
        forall|i: int| out <= i < packs@.len() ==> (#[trigger] packs@[i]).range.last.0 >= position.0,
))]
pub(super) fn seek(packs: &[Entry], retired: Lsn, position: Lsn) -> usize {
    if position.0 <= retired.0 { return 0; }
    let mut low: usize = 0;
    let mut high: usize = packs.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            low <= high <= packs@.len(), ordered(packs@, retired.0),
            forall|i: int| 0 <= i < low ==> (#[trigger] packs@[i]).range.last.0 < position.0,
            forall|i: int| high <= i < packs@.len() ==> (#[trigger] packs@[i]).range.last.0 >= position.0,
        decreases high - low,
    ))]
    while low < high {
        let middle = low + (high - low) / 2;
        let last = packs[middle].range.last.0;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(lies(packs@[middle as int], middle as int, retired.0));
            assert forall|i: int| 0 <= i < packs@.len() implies
                (i < middle ==> (#[trigger] packs@[i]).range.last.0 < last) && (i > middle ==> last < packs@[i].range.last.0) by {
                assert(lies(packs@[i], i, retired.0));
            }
        }
        if last < position.0 { low = middle + 1; } else { high = middle; }
    }
    low
}

/// An exact read must reject a gap even when the search found a later pack.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(packs@, retired.0),
    ensures
        out matches Some(pack) ==> packs@.contains(pack) && pack.range.first.0 <= position.0 <= pack.range.last.0,
        forall|i: int| 0 <= i < packs@.len() && (#[trigger] packs@[i]).range.first.0 <= position.0 <= packs@[i].range.last.0
            ==> out == Some(packs@[i]),
))]
pub(super) fn cut_pack_step(packs: &[Entry], retired: Lsn, position: Lsn) -> Option<Entry> {
    let at = seek(packs, retired, position);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < packs@.len() && (#[trigger] packs@[i]).range.first.0 <= position.0 <= packs@[i].range.last.0
            implies i == at by {
            if i > at { assert(packs@[at as int].range.last.0 < packs@[i].range.first.0); }
        }
    }
    if at == packs.len() { return None; }
    let pack = packs[at];
    if pack.range.first.0 > position.0 { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(packs@[at as int] == pack); }
    Some(pack)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> a == b))]
fn same(a: Entry, b: Entry) -> bool {
    a.range.first.0 == b.range.first.0 && a.range.last.0 == b.range.last.0
        && a.birth == b.birth && a.bytes == b.bytes
}

/// Where the stored `pack` goes. An index that takes it there is one that can be read back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(packs@, retired.0),
    ensures
        out is Stands <==> (pack.range.last.0 <= retired.0 || packs@.contains(pack)),
        out matches Place::At(at) ==> at <= packs@.len() && ordered(packs@.insert(at as int, pack), retired.0),
))]
pub(super) fn place(packs: &[Entry], retired: Lsn, pack: Entry) -> Place {
    let (first, last) = (pack.range.first.0, pack.range.last.0);
    if last <= retired.0 { return Place::Stands; }
    let at = seek(packs, retired, pack.range.first);
    #[cfg(verus_keep_ghost)]
    proof! {
        if packs@.contains(pack) {
            let held = choose|i: int| 0 <= i < packs@.len() && packs@[i] == pack;
            assert(lies(packs@[held], held, retired.0));
            if held > at {
                assert(packs@[at as int].range.last.0 < packs@[held].range.first.0);
            }
            assert(held == at);
            assert(at < packs@.len() && packs@[at as int] == pack);
        }
    }
    if at < packs.len() {
        let next = packs[at];
        if same(next, pack) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(packs@[at as int] == pack); }
            return Place::Stands;
        }
        if next.range.first.0 <= last || next.birth { return Place::Refused; }
    }
    if first <= retired.0 || last < first || (pack.birth && (at != 0 || retired.0 != 0)) { return Place::Refused; }
    #[cfg(verus_keep_ghost)]
    proof! {
        let now = packs@.insert(at as int, pack);
        assert(now[at as int] == pack);
        assert forall|i: int| 0 <= i < now.len() implies lies(#[trigger] now[i], i, retired.0) by {
            if i < at { assert(now[i] == packs@[i]); assert(lies(packs@[i], i, retired.0)); }
            if i > at { assert(now[i] == packs@[i - 1]); assert(lies(packs@[i - 1], i - 1, retired.0)); }
        }
        assert forall|i: int, j: int| 0 <= i < j < now.len()
            implies (#[trigger] now[i]).range.last.0 < (#[trigger] now[j]).range.first.0 by {
            if i < at { assert(now[i] == packs@[i]); } else if i > at { assert(now[i] == packs@[i - 1]); }
            if j < at { assert(now[j] == packs@[j]); } else if j > at { assert(now[j] == packs@[j - 1]); }
            if at < packs@.len() { assert(lies(packs@[at as int], at as int, retired.0)); }
        }
    }
    Place::At(at)
}

/// The position up to which collection let go once the first `count` packs are deleted, or `None` where it let none go.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(packs@, retired.0), count <= packs@.len(),
    ensures
        out is None <==> count == 0,
        out matches Some(mark) ==> mark.0 == packs@[count - 1].range.last.0 && retired.0 < mark.0
            && ordered(packs@.skip(count as int), mark.0),
))]
pub(super) fn let_go(packs: &[Entry], retired: Lsn, count: usize) -> Option<Lsn> {
    if count == 0 { return None; }
    let mark = packs[count - 1].range.last;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(lies(packs@[count - 1], count - 1, retired.0));
        let left = packs@.skip(count as int);
        assert forall|i: int| 0 <= i < left.len() implies lies(#[trigger] left[i], i, mark.0) by {
            assert(left[i] == packs@[i + count]);
            assert(lies(packs@[i + count], i + count, retired.0));
        }
        assert forall|i: int, j: int| 0 <= i < j < left.len()
            implies (#[trigger] left[i]).range.last.0 < (#[trigger] left[j]).range.first.0 by {
            assert(left[i] == packs@[i + count] && left[j] == packs@[j + count]);
        }
    }
    Some(mark)
}

/// An account covers a position only in its own database and up to its own end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_database && asked.0 <= through.0))]
pub(super) fn accounts(same_database: bool, asked: Lsn, through: Lsn) -> bool {
    same_database && asked.0 <= through.0
}
