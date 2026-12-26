//! Join keys, partner admission, fused presence and snapshot sizes of a maintained ranked state.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The physical domain of a join key column.
#[derive(Clone, Copy)]
pub(super) enum Domain {
    /// The identity of a row that is declared to be text.
    TextId,
    Id,
    Place,
    Field,
}

/// What a row holds in a key field. A null is absent.
#[derive(Clone, Copy)]
pub(super) enum Cell {
    Absent,
    Text,
    Other,
}

/// How a key is read for a target domain.
#[derive(Clone, Copy)]
pub(super) enum KeyRead {
    /// The row has no key, so it finds no partner.
    Nothing,
    /// The text names an identity.
    Identity,
    /// The text of the identity.
    Text,
    /// The value as it is stored.
    Stored,
    Refused,
}

/// What the described partner table does with the keys of the left side.
#[derive(Clone, Copy)]
pub(super) enum PartnerSeed {
    /// The left side has no key, so no partner is missing.
    Complete,
    /// The partners of the keys are read.
    Probe,
    /// The partners are not cached.
    Skip,
}

/// Where a fused candidate stands in the window.
#[derive(Clone, Copy)]
pub(super) enum FusedRow {
    /// No leg with a weight has it.
    Absent,
    /// It counts in the window, and the answer leaves it out since a leg misses it.
    Counted,
    Shown,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The length of an identity that a row can have.
pub(super) open spec fn sized(len: usize, most: usize) -> bool { 1 <= len <= most }

pub(super) open spec fn names_row(domain: Domain) -> bool { domain is TextId || domain is Id }

}

/// Whether an identity of `len` bytes is one that a row can have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> sized(len, most)))]
pub(super) fn is_sized(len: usize, most: usize) -> bool {
    1 <= len && len <= most
}

/// How a textual identity is read for `target`. An opaque identity and a place never equal a text.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Identity <==> target is TextId,
        out is Text <==> target is Field,
        out is Refused <==> target is Id || target is Place,
))]
pub(super) fn identity_read(target: Domain) -> KeyRead {
    match target {
        Domain::TextId => KeyRead::Identity,
        Domain::Field => KeyRead::Text,
        Domain::Id | Domain::Place => KeyRead::Refused,
    }
}

/// How a field is read for `target`, where `len` is the length of its text. A text that no identity has finds no partner, as a
/// null finds none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> cell is Absent || (cell is Text && target is TextId && !sized(len, most)),
        out is Identity <==> cell is Text && target is TextId && sized(len, most),
        out is Refused <==> cell is Other && target is TextId,
        out is Stored <==> !(cell is Absent) && !(target is TextId),
))]
pub(super) fn field_read(cell: Cell, len: usize, most: usize, target: Domain) -> KeyRead {
    match (cell, target) {
        (Cell::Absent, _) => KeyRead::Nothing,
        (Cell::Text, Domain::TextId) => if is_sized(len, most) { KeyRead::Identity } else { KeyRead::Nothing },
        (Cell::Other, Domain::TextId) => KeyRead::Refused,
        (Cell::Text | Cell::Other, Domain::Id | Domain::Place | Domain::Field) => KeyRead::Stored,
    }
}

/// Whether a key may be asked of `target`. `identity` is the length of the key where it is an identity. One that names a row
/// has to be an identity that a row can have.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (names_row(target) ==> (identity matches Some(len) && sized(len, most))),
))]
pub(super) fn key_admitted(target: Domain, identity: Option<usize>, most: usize) -> bool {
    match target {
        Domain::TextId | Domain::Id => match identity {
            Some(len) => is_sized(len, most),
            None => false,
        },
        Domain::Place | Domain::Field => true,
    }
}

/// Whether a join on these columns could give a key that has no order, or one that no partner is found by. `covers` says
/// whether the partner's column holds every value of the left one, and is none for a place, which joins any key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unordered || covers == Some(false)))]
pub(super) fn refuses_columns(unordered: bool, covers: Option<bool>) -> bool {
    match covers {
        Some(holds) => unordered || !holds,
        None => unordered,
    }
}

/// What the described partner table does with so many keys of the left side. None are known where the left side is not whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Complete <==> keys == Some(0usize),
        out is Probe <==> keys is Some && keys != Some(0usize) && probes,
))]
pub(super) fn partner_seed(keys: Option<usize>, probes: bool) -> PartnerSeed {
    match keys {
        Some(0) => PartnerSeed::Complete,
        Some(_) => if probes { PartnerSeed::Probe } else { PartnerSeed::Skip },
        None => PartnerSeed::Skip,
    }
}

/// Whether some leg has the candidate, and whether each of them does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <==> (exists|i: int| 0 <= i < present@.len() && #[trigger] present@[i]),
        out.1 <==> (forall|i: int| 0 <= i < present@.len() ==> #[trigger] present@[i]),
))]
pub(super) fn presence(present: &[bool]) -> (bool, bool) {
    let mut at: usize = 0;
    let mut some = false;
    let mut each = true;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= present@.len(),
            some <==> (exists|i: int| 0 <= i < at && #[trigger] present@[i]),
            each <==> (forall|i: int| 0 <= i < at ==> #[trigger] present@[i]),
        decreases present@.len() - at,
    ))]
    while at < present.len() {
        if present[at] { some = true; } else { each = false; }
        at += 1;
    }
    (some, each)
}

/// Where a fused candidate stands that `some` leg has, or `each` of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Absent <==> !some,
        out is Shown <==> some && (require_all ==> each),
))]
pub(super) fn fused_row(some: bool, each: bool, require_all: bool) -> FusedRow {
    if !some {
        FusedRow::Absent
    } else if require_all && !each {
        FusedRow::Counted
    } else {
        FusedRow::Shown
    }
}

/// The rows of a window with one more, or none where the window has no room for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> rows < limit, out matches Some(next) ==> next == rows + 1,
))]
pub(super) fn counted(rows: usize, limit: usize) -> Option<usize> {
    if rows < limit { Some(rows + 1) } else { None }
}

/// Whether the versions that a page names are the one of a single index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> versions == 1))]
pub(super) fn is_one_index(versions: usize) -> bool {
    versions == 1
}

/// What a snapshot entry adds to its total, or none past the largest count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> total + entry + row <= u64::MAX,
        out matches Some(sum) ==> sum == total + entry + row,
))]
pub(super) fn entry_added(total: u64, entry: u64, row: u64) -> Option<u64> {
    match total.checked_add(entry) {
        Some(sum) => sum.checked_add(row),
        None => None,
    }
}

/// The bytes of a fused entry beside its row: itself, the texts that name the row, and a rank of `rank` bytes for each leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> entry + table + address + ranks * rank <= usize::MAX,
        out matches Some(sum) ==> sum == entry + table + address + ranks * rank,
))]
pub(super) fn fused_entry_bytes(entry: usize, table: usize, address: usize, ranks: usize, rank: usize) -> Option<usize> {
    match ranks.checked_mul(rank) {
        Some(all) => {
            let sum = entry as u128 + table as u128 + address as u128 + all as u128;
            if sum <= usize::MAX as u128 { Some(sum as usize) } else { None }
        }
        None => None,
    }
}

/// The bytes of a row that a repair copies. The entries of several legs share their rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if legs > 1 { 0 } else { held })))]
pub(super) fn copied_bytes(legs: u64, held: u64) -> u64 {
    if legs > 1 { 0 } else { held }
}
