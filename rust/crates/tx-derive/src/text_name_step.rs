//! What a record does to the counts that a head holds of one text index under several names.
//!
//! Each build gives an index the name of its own analyzer and knows the names of the builds before it. The Verus area is
//! `text_name_step`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a record says of the counts under this build's name. An author decides before it says anything.
#[derive(Clone, Copy)]
pub(crate) struct Said {
    /// It moves counts that its author held.
    pub moves: bool,
    /// Its erase corrects counts that its author held.
    pub corrects: bool,
}

/// Whether the counts under this build's name are forgotten. `left_behind` says that another name counts one of its places too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (left_behind && !said.moves && !said.corrects),
))]
pub(crate) fn forgets(left_behind: bool, said: Said) -> bool {
    left_behind && !said.moves && !said.corrects
}

/// The name under which a record corrects counts that the head does not hold.
#[derive(Clone, Copy)]
pub(crate) enum Unheld {
    /// This build's name.
    Own,
    /// The name of another build, for a typed index.
    Other,
    /// No name that is declared now, at a table whose typed indexes are known or that is gone.
    Undeclared,
    /// Any other name.
    Unexplained,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Correction {
    /// Goes to the fold, which refuses it.
    Refuse,
    /// Is left out. What is held of the index had the erase too.
    LeaveOut,
    /// Is left out, and what is held of the index is forgotten, because it misses the erase.
    Forget,
}

/// What a replay does with a correction of counts that it does not hold. `other_counts` says that the index has counts under the
/// name of another build: a record of that build ended this build's name here, and its author did not know this name and went on
/// holding it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refuse <==> (name is Unexplained || (name is Own && !other_counts)),
    out is LeaveOut <==> (name is Own && other_counts),
    out is Forget <==> (name is Other || name is Undeclared),
))]
pub(crate) fn unheld_correction(name: Unheld, other_counts: bool) -> Correction {
    match name {
        Unheld::Own => if other_counts { Correction::LeaveOut } else { Correction::Refuse },
        Unheld::Other | Unheld::Undeclared => Correction::Forget,
        Unheld::Unexplained => Correction::Refuse,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_name_that_its_author_went_on_with_survives_beside_another() {
        assert!(forgets(true, Said { moves: false, corrects: false }));
        for said in [Said { moves: true, corrects: false }, Said { moves: false, corrects: true }] { assert!(!forgets(true, said)); }
        assert!(!forgets(false, Said { moves: false, corrects: false }));
    }

    #[test]
    fn a_missing_count_under_this_name_is_explained_only_by_another_name() {
        assert_eq!(unheld_correction(Unheld::Own, true), Correction::LeaveOut);
        assert_eq!(unheld_correction(Unheld::Own, false), Correction::Refuse);
        assert_eq!(unheld_correction(Unheld::Unexplained, true), Correction::Refuse);
    }
}
