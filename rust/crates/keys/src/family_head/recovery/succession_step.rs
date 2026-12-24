//! Which cut of a lost region's database its replacement takes over. Verus area `regional_succession`.
//!
//! The replacement's own log starts at position one, and its versions follow the certified version. So the cut that an
//! import names must be the one that the certificate covers, in both coordinates.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A cut of the source database: its keeper position and its logical version there.
#[derive(Clone, Copy)]
pub(super) struct SourceCut {
    pub(super) position: u64,
    pub(super) version: u64,
}

/// Whether an import that names `named` takes over the history that a certificate covers through `certified`. A source
/// without a commit has nothing to take over.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named == certified && certified.version > 0))]
pub(super) fn takes_over(named: SourceCut, certified: SourceCut) -> bool {
    named.position == certified.position && named.version == certified.version && certified.version != 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_import_takes_over_the_certified_cut_alone() {
        let at = |position, version| SourceCut { position, version };
        assert!(takes_over(at(7, 45), at(7, 45)));
        assert!(!takes_over(at(7, 7), at(7, 45)), "the position is no version");
        assert!(!takes_over(at(6, 45), at(7, 45)));
        assert!(!takes_over(at(0, 0), at(0, 0)));
    }
}
