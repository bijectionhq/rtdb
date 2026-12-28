//! Why rows are keyed. The purpose alone says how a key that is absent compares, in the hash table as in every comparison
//! beside it, so one table never pairs by one equality and tests by another. The Verus area `key_purpose` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_scalar::truth::NullEquality;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::truth::absent_rule;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum KeyPurpose {
    /// A join or a membership test: two rows meet where `=` is true.
    Pair,
    /// GROUP BY, DISTINCT, set operations, window partitions and distinct aggregates: every row has one group.
    Group,
}

#[cfg(verus_keep_ghost)]
verus! {

impl KeyPurpose {
    /// Whether two rows are put together by one key. `equal` is what the values say where both rows have one.
    pub open spec fn together(self, left_absent: bool, right_absent: bool, equal: bool) -> bool {
        match self {
            KeyPurpose::Pair => !left_absent && !right_absent && equal,
            KeyPurpose::Group => if left_absent || right_absent { left_absent && right_absent } else { equal },
        }
    }
}

/// Whether a comparison under `nulls` ends with true.
pub open spec fn ties(nulls: NullEquality, left_absent: bool, right_absent: bool, equal: bool) -> bool {
    match absent_rule(nulls, left_absent, right_absent) {
        Some(decided) => decided == Some(true),
        None => equal,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl KeyPurpose {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|left_absent: bool, right_absent: bool, equal: bool|
            #[trigger] ties(out, left_absent, right_absent, equal) == self.together(left_absent, right_absent, equal),
    ))]
    pub fn nulls(self) -> NullEquality {
        match self {
            KeyPurpose::Pair => NullEquality::Unknown,
            KeyPurpose::Group => NullEquality::Grouped,
        }
    }
}

/// Decoded keys must select the comparison that agrees with the index on two absent values.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ties(nulls, true, true, false), out == (nulls is Grouped),
))]
pub(super) fn groups_absent(nulls: NullEquality) -> bool {
    match nulls {
        NullEquality::Unknown => false,
        NullEquality::Grouped => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_group_decodes_missing_cells_as_equal() {
        assert!(groups_absent(KeyPurpose::Group.nulls()));
        assert!(!groups_absent(KeyPurpose::Pair.nulls()));
    }
}
