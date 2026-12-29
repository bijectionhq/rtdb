//! What one record changes in the row of a served segment, and which rows belong to a database.
//!
//! `verification/verus/w37_c06_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A position at the loss frontier survived.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> frontier < position,
))]
pub(super) fn above_frontier(position: u64, frontier: u64) -> bool { position > frontier }

/// How far the settlement of a tail has come, without its positions.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Phase {
    Empty,
    Open,
    Kept,
    Lost,
    Revoked,
}

/// What the ledger stores for a segment.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Cell<T> {
    /// A claim gave the base of the segment.
    Claimed(T),
    /// A loss came before any claim, so its frontier is all that is known.
    BeforeClaim(T),
    Absent,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A claim is written only where it raises the standing one. A revoked tail takes none.
pub(super) open spec fn raises(standing: Option<u64>, revoked: bool, position: u64) -> bool {
    !revoked && match standing { Some(highest) => highest < position, None => true }
}

/// The first claim gives the base, and no later one moves it.
pub(super) open spec fn based<T>(held: Option<T>, claimed: Option<T>) -> Option<T> {
    match held { Some(base) => Some(base), None => claimed }
}

pub(super) open spec fn formed<T>(base: Option<T>, frontier: Option<T>) -> Cell<T> {
    match (base, frontier) {
        (Some(base), _) => Cell::Claimed(base),
        (None, Some(frontier)) => Cell::BeforeClaim(frontier),
        (None, None) => Cell::Absent,
    }
}

/// A settlement is recorded, or a loss judges every later claim by itself.
pub(super) open spec fn decided(phase: Phase) -> bool {
    phase is Kept || phase is Lost || phase is Revoked
}

/// `key` is from `first` to `last`, as an ordered map sorts the pairs.
pub open spec fn in_span(key: (u128, u128), first: (u128, u128), last: (u128, u128)) -> bool {
    &&& first.0 < key.0 || (first.0 == key.0 && first.1 <= key.1)
    &&& key.0 < last.0 || (key.0 == last.0 && key.1 <= last.1)
}

/// `out` names each database of `rows`, and no other.
pub open spec fn names_each(out: Seq<u128>, rows: Seq<u128>) -> bool {
    &&& forall|i: int| 0 <= i < rows.len() ==> out.contains(#[trigger] rows[i])
    &&& forall|i: int| 0 <= i < out.len() ==> rows.contains(#[trigger] out[i])
}

pub open spec fn ascending(rows: Seq<u128>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < rows.len() ==> #[trigger] rows[i] <= #[trigger] rows[j]
}

}

/// Whether a claim at `position` has to be written over the `standing` one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == raises(standing, revoked, position)))]
pub(super) fn owes(standing: Option<u64>, revoked: bool, position: u64) -> bool {
    if revoked {
        return false;
    }
    match standing {
        Some(highest) => highest < position,
        None => true,
    }
}

/// Whether a surviving end keeps a claim at `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (position <= end)))]
pub(super) fn keeps(position: u64, end: u64) -> bool { position <= end }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == based(held, claimed)))]
pub(super) fn first_base<T: Copy>(held: Option<T>, claimed: Option<T>) -> Option<T> {
    match held {
        Some(base) => Some(base),
        None => claimed,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == formed(base, frontier)))]
pub(super) fn cell<T: Copy>(base: Option<T>, frontier: Option<T>) -> Cell<T> {
    match (base, frontier) {
        (Some(base), _) => Cell::Claimed(base),
        (None, Some(frontier)) => Cell::BeforeClaim(frontier),
        (None, None) => Cell::Absent,
    }
}

/// Whether the tail is still owed a settlement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (phase is Open)))]
pub(super) fn is_open(phase: Phase) -> bool { matches!(phase, Phase::Open) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == decided(phase)))]
pub(super) fn is_final(phase: Phase) -> bool { !matches!(phase, Phase::Empty | Phase::Open) }

/// The first and the last index that a segment of `db` can have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == (db, 0u128), out.1 == (db, u128::MAX),
    forall|key: (u128, u128)| (key.0 == db) == (#[trigger] in_span(key, out.0, out.1)),
))]
pub fn span(db: u128) -> ((u128, u128), (u128, u128)) {
    ((db, 0), (db, u128::MAX))
}

/// The databases that `rows` names, each once. `rows` has the database of each row, in the order of the index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    names_each(out@, rows@),
    ascending(rows@) ==> forall|i: int, j: int| 0 <= i < j < out@.len() ==> #[trigger] out@[i] < #[trigger] out@[j],
))]
pub fn each_once(rows: &[u128]) -> Vec<u128> {
    let mut out: Vec<u128> = Vec::new();
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= rows@.len(),
            names_each(out@, rows@.take(i as int)),
            (out@.len() == 0) == (i == 0),
            i > 0 ==> out@.last() == rows@[i - 1],
            ascending(rows@) ==>
                forall|a: int, b: int| 0 <= a < b < out@.len() ==> #[trigger] out@[a] < #[trigger] out@[b],
        decreases rows@.len() - i,
    ))]
    while i < rows.len() {
        let db = rows[i];
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = out@;
            let ghost earlier = rows@.take(i as int);
            let ghost now = rows@.take(i as int + 1);
        }
        if i == 0 || rows[i - 1] != db {
            out.push(db);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(now =~= earlier.push(db));
            assert(out@.last() == db);
            assert forall|a: int| 0 <= a < now.len() implies out@.contains(#[trigger] now[a]) by {
                if a < i {
                    assert(now[a] == earlier[a]);
                    assert(before.contains(earlier[a]));
                    let b = choose|b: int| 0 <= b < before.len() && before[b] == earlier[a];
                    assert(out@[b] == before[b]);
                } else {
                    assert(out@[out@.len() - 1] == db);
                }
            }
            assert forall|a: int| 0 <= a < out@.len() implies now.contains(#[trigger] out@[a]) by {
                if a < before.len() {
                    assert(out@[a] == before[a]);
                    assert(earlier.contains(before[a]));
                    let b = choose|b: int| 0 <= b < earlier.len() && earlier[b] == before[a];
                    assert(now[b] == earlier[b]);
                } else {
                    assert(now[i as int] == db);
                }
            }
            if ascending(rows@) && out@.len() > before.len() {
                assert forall|a: int, b: int| 0 <= a < b < out@.len()
                    implies #[trigger] out@[a] < #[trigger] out@[b] by {
                    assert(out@[a] == before[a]);
                    if b < before.len() {
                        assert(out@[b] == before[b]);
                    } else {
                        assert(i > 0);
                        assert(rows@[i - 1] <= rows@[i as int]);
                        if a < before.len() - 1 { assert(before[a] < before[before.len() - 1]); }
                    }
                }
            }
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(rows@.take(rows@.len() as int) =~= rows@); }
    out
}
