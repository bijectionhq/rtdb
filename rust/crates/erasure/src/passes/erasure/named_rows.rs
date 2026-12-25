//! Whether the review of an erase may pass over the rows that the live deadline index names.
//!
//! The index holds the key of each row beside its end, and nothing masks a key there. So where it names a row that the erase
//! reached, the row must still have a version that no erase ended: then the key is that version's. Otherwise the erase stays
//! owed. The sweep takes the entry out on its day at the latest.
//!
//! Which rows the index names, and which versions the newest root has of them, stays with the caller. The Verus area is
//! `named_rows`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A version that the newest root has of a row, for now or for a later time.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(super) struct RootVersion {
    pub version: u64,
    /// It is of the present table of that name, and no erase covers it.
    pub shown: bool,
    /// What the erase ended under the iid that this version is stored under. A row can have several.
    pub reached: Reached,
}

/// A row that the live deadline index names.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) struct NamedRow {
    /// The erase reached it under one iid at least.
    pub reached: bool,
    /// All that the newest root has of it.
    pub versions: Vec<RootVersion>,
}

/// What the erase under review ended under one iid.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(super) enum Reached {
    /// Single versions, each by its name. Any other version is outside the erase.
    Versions,
    /// Every version through this one, from which on the member's history reflects the erase.
    Through(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the version stands after the erase.
pub(super) open spec fn stands(of: RootVersion) -> bool {
    of.shown && (of.reached is Through ==> of.version > of.reached->Through_0)
}

/// Whether the key of the row belongs to a version that stands, or the erase did not reach the row.
pub(super) open spec fn may_stay(row: NamedRow) -> bool {
    !row.reached || exists|i: int| 0 <= i < row.versions@.len() && stands(#[trigger] row.versions@[i])
}

}

/// Whether a version of a row that the erase reached is outside the erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stands(of)))]
pub(super) fn is_standing(of: RootVersion) -> bool {
    match of.reached {
        Reached::Versions => of.shown,
        Reached::Through(erase) => of.shown && of.version > erase,
    }
}

/// Whether a row that the index names may stay named.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == may_stay(*row)))]
fn may_be_named(row: &NamedRow) -> bool {
    if !row.reached { return true; }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= row.versions@.len(), row.reached, forall|j: int| 0 <= j < i ==> !stands(#[trigger] row.versions@[j]),
        decreases row.versions@.len() - i,
    ))]
    while i < row.versions.len() {
        if is_standing(row.versions[i]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(stands(row.versions@[i as int])); }
            return true;
        }
        i += 1;
    }
    false
}

/// The first of `rows` that keeps the erase owed, `None` where the review may pass over them all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> forall|i: int| 0 <= i < rows@.len() ==> may_stay(#[trigger] rows@[i]),
    out matches Some(at) ==> at < rows@.len() && !may_stay(rows@[at as int]),
))]
pub(super) fn holds_erase(rows: &[NamedRow]) -> Option<usize> {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= rows@.len(), forall|j: int| 0 <= j < i ==> may_stay(#[trigger] rows@[j]),
        decreases rows@.len() - i,
    ))]
    while i < rows.len() {
        if !may_be_named(&rows[i]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!may_stay(rows@[i as int])); }
            return Some(i);
        }
        i += 1;
    }
    None
}
