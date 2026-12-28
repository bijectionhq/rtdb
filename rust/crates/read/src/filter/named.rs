//! Two empty restriction lists select every partition.
//! An indexed IN that resolves to an empty set selects no rows.
//! Keep these cases distinct through planning and replay.

use std::collections::BTreeSet;

use super::places::{self, Places};

/// A nonempty set of exact keys or prefixes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Names<'a>(&'a BTreeSet<Vec<u8>>);

impl<'a> Names<'a> {
    pub fn all(self) -> &'a BTreeSet<Vec<u8>> { self.0 }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionSelection<'a> {
    /// No partition restriction.
    Every,
    /// Select exactly these partition keys.
    Listed(Names<'a>),
    /// Select the union of the exact keys and the binary prefix ranges.
    Prefixes { listed: &'a BTreeSet<Vec<u8>>, prefixes: Names<'a> },
    /// Evaluate the IN predicate against the source index and literal keys.
    Members,
}

impl<'a> PartitionSelection<'a> {
    pub fn of(listed: &'a BTreeSet<Vec<u8>>, prefixes: &'a BTreeSet<Vec<u8>>, members: bool) -> Self {
        match places::naming(!listed.is_empty(), !prefixes.is_empty(), members) {
            Places::Every => Self::Every,
            Places::Listed => Self::Listed(Names(listed)),
            Places::Prefixes => Self::Prefixes { listed, prefixes: Names(prefixes) },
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
        assert_eq!(PartitionSelection::of(&none, &none, false), PartitionSelection::Every);
        assert_eq!(PartitionSelection::of(&some, &none, false), PartitionSelection::Listed(Names(&some)));
        assert_eq!(PartitionSelection::of(&none, &some, false), PartitionSelection::Prefixes { listed: &none, prefixes: Names(&some) });
        assert_eq!(PartitionSelection::of(&none, &some, true), PartitionSelection::Members);
    }
}
