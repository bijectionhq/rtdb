//! Which enrollment a fold takes: one of its own incarnation, whose tags keep the lineages that are folded already.
//!
//! `verification/verus/w27_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a database at `marker` is the one that an enrollment names. A name that moved to another line has another marker.
pub(super) open spec fn own(same_database: bool, named: u64, marker: u64) -> bool {
    same_database && named == marker
}

}

/// Whether an enrollment belongs to the incarnation that folds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> own(same_database, named, marker)))]
pub(super) fn is_own(same_database: bool, named: u64, marker: u64) -> bool {
    same_database && named == marker
}

/// Whether a tag may be marked. `same` says whether its lineage is that of the folded tag, and is absent where none is
/// folded: an open enrolls only what is on record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same == Some(true)))]
pub(super) fn keeps_lineage(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_folded_tag_of_one_incarnation_and_lineage_is_marked() {
        assert!(is_own(true, 2, 2) && !is_own(true, 2, 3) && !is_own(false, 2, 2));
        assert!(keeps_lineage(Some(true)) && !keeps_lineage(Some(false)) && !keeps_lineage(None));
    }
}
