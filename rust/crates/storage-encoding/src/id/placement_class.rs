//! Which tables share a place: a home table has none, and two placed tables share one where their places are taken under
//! one name.
//!
//! `verification/verus/row_placing` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::place::Place;

/// A table's placement class (SHARD-v1 §7), fixed when the table is declared.
/// `Home` is the class of every table that declares none, whose rows keep the 16-byte iid at `Home`.
/// `PartitionBy` places each row at `HMAC(K_place, locality value)[..4]`; `Group` places it the same way under the group's
/// name, so the rows of the group's tables with one locality value share one place.
/// The locality value is part of a placed row's identity: two rows with one `_id` and two locality values are two
/// entities, so a placed table's writes always carry it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum PlacementClass {
    Home,
    PartitionBy { column: String },
    Group { name: String, column: String },
}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition that the default is Home.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for PlacementClass {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Home))]
    fn default() -> Self { Self::Home }
}

#[cfg(verus_keep_ghost)]
verus! {

/// The name that the places of a table are taken under. A home table has none.
pub open spec fn placed_under(class: PlacementClass) -> Option<Seq<char>> {
    match class {
        PlacementClass::Home => None,
        PlacementClass::PartitionBy { .. } => Some(""@),
        PlacementClass::Group { name, .. } => Some(name@),
    }
}

/// The column whose value places a row.
pub open spec fn placed_by_column(class: PlacementClass) -> Option<Seq<char>> {
    match class {
        PlacementClass::Home => None,
        PlacementClass::PartitionBy { column } => Some(column@),
        PlacementClass::Group { column, .. } => Some(column@),
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PlacementClass {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (placed_under(*self) is None)))]
    pub fn is_home(&self) -> bool { matches!(self, Self::Home) }

    /// The column whose value places a row, `None` at `Home`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some == (placed_under(*self) is Some),
            out matches Some(column) ==> placed_by_column(*self) == Some(column@),
    ))]
    pub fn column(&self) -> Option<&str> {
        match self {
            Self::Home => None,
            Self::PartitionBy { column } => Some(column.as_str()),
            Self::Group { column, .. } => Some(column.as_str()),
        }
    }

    /// The name the place digest is taken under: a group's name, or the empty name of an ungrouped `PartitionBy`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out@ == (match placed_under(*self) { Some(name) => name, None => ""@ }),
    ))]
    pub fn group(&self) -> &str {
        match self {
            Self::Group { name, .. } => name.as_str(),
            Self::Home | Self::PartitionBy { .. } => "",
        }
    }

    /// The place of a row, where `prefix` derives the bytes of a place from the name that it is taken under.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|name: &str| call_requires(prefix, (name,)),
        ensures match placed_under(*self) {
            None => out is Home,
            Some(under) => out matches Place::At(bytes)
                && exists|name: &str| name@ == under && #[trigger] call_ensures(prefix, (name,), bytes),
        },
    ))]
    pub fn place<F: FnOnce(&str) -> [u8; 4]>(&self, prefix: F) -> Place {
        if self.is_home() { return Place::Home; }
        let name = self.group();
        let bytes = prefix(name);
        #[cfg(verus_keep_ghost)]
        proof! {
            let under = placed_under(*self)->0;
            assert(name@ == under && call_ensures(prefix, (name,), bytes));
            assert(exists|name: &str| name@ == under && #[trigger] call_ensures(prefix, (name,), bytes));
        }
        let place = Place::At(bytes);
        #[cfg(verus_keep_ghost)]
        proof! {
            if let Place::At(at) = place { assert(at == bytes); }
        }
        place
    }
}
