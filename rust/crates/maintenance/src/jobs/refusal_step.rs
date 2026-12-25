//! What the refusal of a rewrite says of the files that it took. Verus area `refused_files`.
//!
//! A refusal that names no rows read is of the whole rewrite, and most of its files are good. So a file of it is tried at once by
//! itself. Files that pass alone and are refused together must not be merged again and again, so the second such refusal of a
//! table takes it apart, but only if its rewrite was planned at a later root: two rewrites of one root have different files, and
//! each is tried.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Blame {
    /// Of the files themselves. They wait before they are tried again.
    Files,
    /// Of the rewrite. Each of its files is tried at once, and the root is remembered.
    Rewrite { root: u64 },
    /// Of files that do not go together. The table is taken apart.
    Table,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The refusal is of a rewrite of several files, and does not say which: none of them was refused before.
pub(super) open spec fn of_a_rewrite(files: int, all_judged: bool, one_known: bool) -> bool {
    files > 1 && !all_judged && !one_known
}

}

/// Who is to blame for the refusal of a rewrite of `files` files that was planned at `root`. `all_judged` says that the refusal
/// gives the rows read of each, `one_known` that one of them was refused before, and `before` is the root of an earlier refusal
/// of a whole rewrite of the table that nothing explains yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Files <==> !of_a_rewrite(files as int, all_judged, one_known),
        out is Table ==> before is Some && before->Some_0 < root,
        out matches Blame::Rewrite { root: held } ==> held >= root && (before matches Some(earlier) ==> held == earlier),
))]
pub(super) fn blame(files: usize, all_judged: bool, one_known: bool, before: Option<u64>, root: u64) -> Blame {
    if files <= 1 || all_judged || one_known { return Blame::Files; }
    match before {
        Some(earlier) if earlier < root => Blame::Table,
        Some(earlier) => Blame::Rewrite { root: earlier },
        None => Blame::Rewrite { root },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_table_is_taken_apart_only_after_a_second_refusal_at_a_later_root() {
        assert_eq!(blame(3, false, false, None, 7), Blame::Rewrite { root: 7 });
        assert_eq!(blame(3, false, false, Some(7), 7), Blame::Rewrite { root: 7 });
        assert_eq!(blame(3, false, false, Some(9), 7), Blame::Rewrite { root: 9 });
        assert_eq!(blame(3, false, false, Some(7), 8), Blame::Table);
    }

    #[test]
    fn a_refusal_that_names_its_files_is_of_them() {
        for (files, all_judged, one_known) in [(1, false, false), (3, true, false), (3, false, true)] {
            assert_eq!(blame(files, all_judged, one_known, Some(1), 8), Blame::Files);
        }
    }
}
