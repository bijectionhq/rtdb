//! The places that a selection names, for a reader that acts on them.
//!
//! A selection is stored and sent as two lists, and two empty lists take every place. A set of places that somebody has
//! found can be empty as well, and it takes nothing. A reader matches on [`NamedPlaces`], and a found set becomes a
//! selection by [`Predicate::at`](super::Predicate::at), so no reader decides what an empty list means.

use std::collections::BTreeSet;

use super::places::{self, Places};

/// The names of places or of families, of which there is at least one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Names<'a>(&'a BTreeSet<Vec<u8>>);

impl<'a> Names<'a> {
    pub fn all(self) -> &'a BTreeSet<Vec<u8>> { self.0 }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NamedPlaces<'a> {
    /// The selection names no place, and takes every one.
    Every,
    /// The selection takes these places and no other.
    Listed(Names<'a>),
    /// The selection takes the listed places, of which there may be none, and every member of the families.
    Families { listed: &'a BTreeSet<Vec<u8>>, families: Names<'a> },
    /// A registry or a union names the places.
    Members,
}

impl<'a> NamedPlaces<'a> {
    pub(crate) fn of(listed: &'a BTreeSet<Vec<u8>>, families: &'a BTreeSet<Vec<u8>>, members: bool) -> Self {
        match places::naming(!listed.is_empty(), !families.is_empty(), members) {
            Places::Every => Self::Every,
            Places::Listed => Self::Listed(Names(listed)),
            Places::Families => Self::Families { listed, families: Names(families) },
            Places::Members => Self::Members,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_selection_that_names_nothing_takes_every_place_and_each_other_names_one() {
        let none = BTreeSet::new();
        let some = BTreeSet::from([b"here".to_vec()]);
        assert_eq!(NamedPlaces::of(&none, &none, false), NamedPlaces::Every);
        assert_eq!(NamedPlaces::of(&some, &none, false), NamedPlaces::Listed(Names(&some)));
        assert_eq!(NamedPlaces::of(&none, &some, false), NamedPlaces::Families { listed: &none, families: Names(&some) });
        assert_eq!(NamedPlaces::of(&none, &some, true), NamedPlaces::Members);
    }
}
