//! Whether an image is the root that a name, a register or a cut means.
//!
//! Several roots of a database can lie at one position, from several writers, and a copied or
//! misplaced object decodes like any other. So each reader compares the database, the position and the catalog before it takes
//! an image. The Verus area `root_identity` mounts this file.

#![allow(unexpected_cfgs)]

use super::root_evidence::{Identity, same_root};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int + through as int == u64::MAX as int,
))]
pub(super) fn publication_order(through: u64) -> u64 {
    u64::MAX - through
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_cut { Some(installed) } else { None },
))]
pub(super) fn trim_checkpoint<T>(same_cut: bool, installed: T) -> Option<T> {
    if same_cut { Some(installed) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures own is None ==> out == 0,
    own matches Some(position) ==> out == position,
))]
pub(super) fn basis_position(own: Option<u64>) -> u64 {
    match own { Some(position) => position, None => 0 }
}

/// Whether an image rests on a cut of the database `db`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cut_of_basis == Some(db))))]
pub(super) fn owned_by(db: u128, cut_of_basis: Option<u128>) -> bool {
    match cut_of_basis { Some(owner) => owner == db, None => false }
}

/// The register can name exact bytes for the lookup.
/// Keep the publication predicate for a second check whenever that digest displaced it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match seal { Some(object) => (object, Some(published)), None => (published, None) },
))]
pub(super) fn publication_checks<N>(published: N, seal: Option<N>) -> (N, Option<N>) {
    match seal {
        Some(exact) => (exact, Some(published)),
        None => (published, None),
    }
}

/// The register indexes the catalog at the cut position and checks the seal against the whole image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == (through, catalog),
    *out.1 == *image,
))]
pub(super) fn publication_query(through: u64, catalog: [u8; 32], image: &[u8; 32]) -> (Identity, &[u8; 32]) {
    ((through, catalog), image)
}

/// Retirement may use the selected cut only while the register admits its image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if publication is Some { Some(cut) } else { None },
))]
pub(super) fn registered_cut<C, P>(cut: C, publication: Option<P>) -> Option<C> {
    match publication { Some(_) => Some(cut), None => None }
}

/// A parked image must decode as a Home root on a cut of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if home_root { direct } else { None }))]
pub(super) fn parked_cut<C>(direct: Option<C>, home_root: bool) -> Option<C> {
    if home_root { direct } else { None }
}

/// Whether a cut is the one of `db` at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cut_of_basis == db && through == at)))]
pub(super) fn ends_at(db: u128, at: u64, cut_of_basis: u128, through: u64) -> bool { cut_of_basis == db && through == at }

/// Whether the catalog `named` by an image that ends at `through` is the `wanted` one. The two positions are stated apart, and
/// an image whose records end elsewhere is another root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (named == wanted && through == wanted.0)))]
pub(super) fn stands_as(named: Identity, through: u64, wanted: Identity) -> bool {
    same_root(named, wanted) && through == wanted.0
}

/// Whether the parent's root that a filtered fork carries is the one that it reads: the same catalog, covering the same version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (carried == read && covers == frontier)))]
pub(super) fn is_parent_root(carried: Identity, covers: u64, read: Identity, frontier: u64) -> bool {
    same_root(carried, read) && covers == frontier
}

/// The place of the highest of the positions, the last one of several equal ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> positions@.len() == 0,
    out is Some ==> out->0 < positions@.len()
        && (forall|i: int| 0 <= i < positions@.len() ==> #[trigger] positions@[i] <= positions@[out->0 as int])
        && (forall|i: int| out->0 < i < positions@.len() ==> #[trigger] positions@[i] < positions@[out->0 as int]),
))]
#[allow(clippy::arithmetic_side_effects, clippy::indexing_slicing, reason = "Verus proves the sums and indexes in range.")]
pub(super) fn newest_at(positions: &[u64]) -> Option<usize> {
    if positions.is_empty() { return None; }
    let mut newest: usize = 0;
    let mut at: usize = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            newest < at <= positions@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] positions@[i] <= positions@[newest as int],
            forall|i: int| newest < i < at ==> #[trigger] positions@[i] < positions@[newest as int],
        decreases positions@.len() - at,
    ))]
    while at < positions.len() {
        if positions[newest] <= positions[at] { newest = at; }
        at += 1;
    }
    Some(newest)
}

/// Whether the edge to a child keeps a root for one attempt to bear it. `owner` says that the edge is of this attempt: another
/// attempt can cancel its own pin at any time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (edge == Some((true, true)))))]
pub(super) fn pins(edge: Option<(bool, bool)>) -> bool {
    match edge { Some((owner, holds)) => owner && holds, None => false }
}

/// What a stored root object holds, against its key.
pub(super) enum Held {
    /// A root that the database cut. `named` says that the key has the names of its catalog and bytes, `owned` that its
    /// cut is one of the database.
    Own { named: bool, owned: bool },
    Birth,
}

/// Why a root object does not belong under its key.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Misfiled {
    Position,
    Name,
    Owner,
    /// A birth root under the key of a publication.
    Birth,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A publication lies under its own name, and a birth root under the name of a birth.
pub(super) open spec fn belongs(held: Held, birth_key: bool, at_position: bool) -> bool {
    at_position && match held {
        Held::Own { named, owned } => named && owned,
        Held::Birth => birth_key,
    }
}

}

/// Whether the object lies where its content says. `birth_key` says that the key is the one of a birth root or of its copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> belongs(held, birth_key, at_position),
    out == Some(Misfiled::Position) <==> !at_position,
    out == Some(Misfiled::Name) <==> at_position && (held matches Held::Own { named, .. } && !named),
    out == Some(Misfiled::Owner) <==> at_position && held == (Held::Own { named: true, owned: false }),
    out == Some(Misfiled::Birth) <==> at_position && held is Birth && !birth_key,
))]
pub(super) fn misfiled(held: Held, birth_key: bool, at_position: bool) -> Option<Misfiled> {
    if !at_position { return Some(Misfiled::Position); }
    match held {
        Held::Own { named, owned } => if !named { Some(Misfiled::Name) } else if !owned { Some(Misfiled::Owner) } else { None },
        Held::Birth => if birth_key { None } else { Some(Misfiled::Birth) },
    }
}

/// What an imported root says of itself and of the certified cut that it was projected at.
pub(super) struct Import {
    pub(super) owner: u128,
    pub(super) source: u128,
    pub(super) lost: Option<u128>,
    /// The database whose history the cut names.
    pub(super) cut_of: u128,
    pub(super) through: u64,
    pub(super) frontier: u64,
    pub(super) cut_version: u64,
    pub(super) time: i64,
    pub(super) cut_time: i64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Import {
    /// Whether the root starts the replacement of `source` exactly at the certified cut, before its own first record.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == {
            &&& self.owner != 0 && self.owner != self.source && self.lost != Some(0u128)
            &&& self.cut_of == self.source
            &&& self.through == 0 && self.frontier == self.cut_version && self.time == self.cut_time
        },
    ))]
    pub(super) fn is_at_its_cut(&self) -> bool {
        let named = match self.lost { Some(lost) => lost != 0, None => true };
        self.owner != 0 && self.owner != self.source && named && self.cut_of == self.source
            && self.through == 0 && self.frontier == self.cut_version && self.time == self.cut_time
    }
}

/// Why a root and its cut can't be put together.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Uncertified {
    /// The cut names other bytes.
    Foreign,
    /// The bytes read back as another root.
    Unreadable,
}

/// A cursor acknowledges exactly the records folded by the candidate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (committed == folded)))]
pub(super) fn acknowledges_position(committed: u64, folded: u64) -> bool {
    committed == folded
}

/// Whether a root may be put under its cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> names_bytes && reads_back,
    out is Some ==> (out->0 is Unreadable <==> names_bytes),
))]
pub(super) fn uncertified(names_bytes: bool, reads_back: bool) -> Option<Uncertified> {
    if !names_bytes { return Some(Uncertified::Foreign); }
    if reads_back { None } else { Some(Uncertified::Unreadable) }
}

/// The time at which a fork reads its parent. Each time is in microseconds.
#[derive(Clone, Copy)]
pub(super) enum ReadTime {
    /// All that the root covers.
    Head,
    /// An exact cut read as of `cap` where the fork asked for one.
    Exact { cap: Option<i64> },
    /// The successor of a lost fork that states no cut of its own. A shared catalog keeps the time that it was capped at.
    Loss { shared: Option<i64> },
}

/// The system time as of which the child reads its parent, if it reads less than all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match read { ReadTime::Head => None::<i64>, ReadTime::Exact { cap } => cap, ReadTime::Loss { shared } => shared },
))]
pub(super) fn reads_as_of(read: ReadTime) -> Option<i64> {
    match read {
        ReadTime::Head => None,
        ReadTime::Exact { cap } => cap,
        ReadTime::Loss { shared } => shared,
    }
}

/// Whether a database can be born with a history window: more than none and at most `most`, both in nanoseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (0 < window && window <= most)))]
pub(super) fn window_admitted(window: u128, most: u128) -> bool { 0 < window && window <= most }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_object_digest_keeps_the_publication_check_and_a_park_needs_both_inputs() {
        assert_eq!(publication_checks(7, None), (7, None));
        assert_eq!(publication_checks(7, Some(11)), (11, Some(7)));
        assert_eq!(parked_cut(Some(7), true), Some(7));
        assert_eq!(parked_cut(Some(7), false), None);
        assert_eq!(parked_cut(None::<u64>, true), None);
    }

    #[test]
    fn a_root_of_another_position_or_catalog_is_another_root() {
        let wanted = (7, [1; 32]);
        assert!(stands_as(wanted, 7, wanted));
        assert!(!stands_as(wanted, 8, wanted) && !stands_as((7, [2; 32]), 7, wanted) && !stands_as((8, [1; 32]), 7, wanted));
    }

    #[test]
    fn only_the_acknowledged_position_can_be_certified() {
        assert!(acknowledges_position(7, 7));
        assert!(!acknowledges_position(7, 6));
        assert!(!acknowledges_position(7, 8));
    }

    #[test]
    fn the_last_equal_maximum_wins() {
        assert_eq!(newest_at(&[2, 8, 3, 8, 5]), Some(3));
    }

    #[test]
    fn a_birth_root_under_a_publication_key_is_misfiled() {
        assert_eq!(misfiled(Held::Own { named: false, owned: false }, false, false), Some(Misfiled::Position));
        assert_eq!(misfiled(Held::Own { named: false, owned: false }, false, true), Some(Misfiled::Name));
        assert_eq!(misfiled(Held::Birth, false, true), Some(Misfiled::Birth));
        assert_eq!(misfiled(Held::Birth, true, true), None);
        assert_eq!(misfiled(Held::Own { named: true, owned: false }, false, true), Some(Misfiled::Owner));
    }
}
