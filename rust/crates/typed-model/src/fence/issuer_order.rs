//! Which of two issuers may still act on the fences of a namespace.
//!
//! An issuer stands by its edition: the epoch of the register's store, then the generation in it. One edition belongs to one
//! lineage, so two lineages with the same edition contradict each other, and nothing is concluded from them.
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use super::lineage::FenceLineage;
#[cfg(verus_keep_ghost)]
use super::lineage::line_order;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An issuer, by what orders it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Stand {
    pub(super) store_epoch: u64,
    pub(super) generation: u64,
    pub lineage: FenceLineage,
}

/// Where one issuer stands to another.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Place {
    Older,
    Same,
    Newer,
    /// One edition, two lineages.
    Clash,
}

/// Why an issuer may not act under the register's current one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Turned {
    /// The register read is older than the issuer.
    Behind,
    /// The same lineage has a newer edition, so the register was rebuilt.
    Rebuilt,
    Superseded,
}

/// The enrollment of a ledger after another one is stored.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Enrolled {
    /// The one before stays.
    pub(super) keeps: bool,
    /// Claims are judged by it.
    pub(super) active: bool,
}

/// A write as the register's stamp admits it, once its issuer is the current one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Asked {
    Raise { enrolling: bool, own_ledger: bool },
    /// `listed` says that the stamp names the ledger as sealed, `within` that the span ends no later than the stamp's seal.
    Seal { listed: bool, own_ledger: bool, within: bool },
    Confirm { own_lineage: bool },
    Stamp { same: bool },
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn newer(one: Stand, other: Stand) -> bool {
    one.store_epoch > other.store_epoch || (one.store_epoch == other.store_epoch && one.generation > other.generation)
}

pub(super) open spec fn place_of(one: Stand, other: Stand) -> Place {
    if newer(other, one) {
        Place::Older
    } else if newer(one, other) {
        Place::Newer
    } else if one.lineage == other.lineage {
        Place::Same
    } else {
        Place::Clash
    }
}

/// The places of two issuers mirror each other, the same place is the same issuer, and what is older stays older. So the pick
/// among several issuers doesn't depend on their order.
pub(super) proof fn issuers_have_one_line(one: Stand, other: Stand, third: Stand)
    ensures
        place_of(one, other) is Older <==> place_of(other, one) is Newer,
        place_of(one, other) is Clash <==> place_of(other, one) is Clash,
        place_of(one, other) is Same <==> one == other,
        place_of(one, other) is Older && place_of(other, third) is Older ==> place_of(one, third) is Older,
{
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == place_of(one, other)))]
pub(super) fn place(one: Stand, other: Stand) -> Place {
    if one.store_epoch < other.store_epoch {
        Place::Older
    } else if one.store_epoch > other.store_epoch {
        Place::Newer
    } else if one.generation < other.generation {
        Place::Older
    } else if one.generation > other.generation {
        Place::Newer
    } else if one.lineage.eq(&other.lineage) {
        Place::Same
    } else {
        Place::Clash
    }
}

/// Why `issuer` may not act where the register has `current`. Only the current issuer acts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> issuer == current,
    out == Some(Turned::Behind) <==> newer(issuer, current),
    out == Some(Turned::Rebuilt) <==> newer(current, issuer) && issuer.lineage == current.lineage,
    out == Some(Turned::Superseded) <==> !newer(issuer, current) && issuer.lineage != current.lineage,
))]
pub(super) fn turned(issuer: Stand, current: Stand) -> Option<Turned> {
    match place(issuer, current) {
        Place::Same => None,
        Place::Newer => Some(Turned::Behind),
        Place::Older => Some(if issuer.lineage.eq(&current.lineage) { Turned::Rebuilt } else { Turned::Superseded }),
        Place::Clash => Some(Turned::Superseded),
    }
}

/// The enrollment that a ledger has after `issuer` is stored over `held`, an issuer and whether claims are judged by it. The
/// newer one stays. Claims are judged by it only where one of the two gave that for this very issuer. `None` for a clash.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    None => held is Some && place_of(held->Some_0.0, issuer) is Clash,
    Some(next) => {
        &&& held is Some ==> !(place_of(held->Some_0.0, issuer) is Clash)
        &&& next.keeps ==> held is Some && !newer(issuer, held->Some_0.0)
        &&& !next.keeps ==> held is None || newer(issuer, held->Some_0.0)
        &&& next.active == ((next.keeps && held->Some_0.1) || (active && (!next.keeps || held->Some_0.0 == issuer)))
    },
}))]
pub(super) fn enrolled(held: Option<(Stand, bool)>, issuer: Stand, active: bool) -> Option<Enrolled> {
    let (current, was_active) = match held { Some(held) => held, None => return Some(Enrolled { keeps: false, active }) };
    match place(current, issuer) {
        Place::Older => Some(Enrolled { keeps: false, active }),
        Place::Same => Some(Enrolled { keeps: true, active: was_active || active }),
        Place::Newer => Some(Enrolled { keeps: true, active: was_active }),
        Place::Clash => None,
    }
}

/// Whether one stamp can follow another: the edition of both is one only where the stamps are the `same`, every sealed ledger
/// stays (`ids_kept`), and on one ledger the seal goes no lower.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((older.store_epoch != newer.store_epoch || older.generation != newer.generation || same) && ids_kept
        && (older_seal.ledger == newer_seal.ledger ==> !(line_order(newer_seal, older_seal) is Less))),
))]
pub(super) fn follows(
    older: Stand, newer: Stand, same: bool, ids_kept: bool, older_seal: FenceLineage, newer_seal: FenceLineage,
) -> bool {
    if older.store_epoch == newer.store_epoch && older.generation == newer.generation && !same { return false; }
    if !ids_kept { return false; }
    !(older_seal.ledger.same(newer_seal.ledger) && matches!(newer_seal.cmp(&older_seal), Ordering::Less))
}

/// Whether a stamp stands: its issuer's own ledger is not among the sealed ones, and its seal lies on that ledger and no higher
/// than the issuer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!lists_own && seal.ledger == issuer.ledger && !(line_order(issuer, seal) is Less)),
))]
pub(super) fn stands(lists_own: bool, seal: FenceLineage, issuer: FenceLineage) -> bool {
    !lists_own && seal.ledger.same(issuer.ledger) && !matches!(issuer.cmp(&seal), Ordering::Less)
}

/// Whether the register's stamp admits the write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match asked {
    Asked::Raise { enrolling, own_ledger } => enrolling ==> own_ledger,
    Asked::Seal { listed, own_ledger, within } => listed || (own_ledger && within),
    Asked::Confirm { own_lineage } => own_lineage,
    Asked::Stamp { same } => same,
}))]
pub(super) fn admits(asked: Asked) -> bool {
    match asked {
        Asked::Raise { enrolling, own_ledger } => !enrolling || own_ledger,
        Asked::Seal { listed, own_ledger, within } => listed || (own_ledger && within),
        Asked::Confirm { own_lineage } => own_lineage,
        Asked::Stamp { same } => same,
    }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::coord::DatabaseId;

    use super::*;

    fn stand(store_epoch: u64, generation: u64, epoch: u32) -> Stand {
        Stand { store_epoch, generation, lineage: FenceLineage { ledger: DatabaseId([1; 16]), marker: 0, epoch } }
    }

    /// Unrun.
    #[test]
    fn the_store_epoch_goes_before_the_generation_and_two_lineages_of_one_edition_clash() {
        assert_eq!(place(stand(1, 9, 1), stand(2, 1, 1)), Place::Older);
        assert_eq!(place(stand(2, 3, 1), stand(2, 1, 1)), Place::Newer);
        assert_eq!((place(stand(2, 3, 1), stand(2, 3, 1)), place(stand(2, 3, 1), stand(2, 3, 2))), (Place::Same, Place::Clash));
        assert_eq!(turned(stand(1, 9, 1), stand(2, 1, 1)), Some(Turned::Rebuilt));
        assert_eq!(turned(stand(1, 9, 1), stand(2, 1, 2)), Some(Turned::Superseded));
        assert_eq!((turned(stand(3, 1, 1), stand(2, 1, 1)), turned(stand(3, 1, 1), stand(3, 1, 1))), (Some(Turned::Behind), None));
    }

    /// Unrun.
    #[test]
    fn an_older_enrollment_gives_no_claim_permission_to_the_newer_one() {
        let (old, new) = (stand(1, 1, 1), stand(1, 2, 2));
        assert_eq!(enrolled(Some((old, true)), new, false), Some(Enrolled { keeps: false, active: false }));
        assert_eq!(enrolled(Some((new, false)), old, true), Some(Enrolled { keeps: true, active: false }));
        assert_eq!(enrolled(Some((new, true)), new, false), Some(Enrolled { keeps: true, active: true }));
        assert_eq!(enrolled(Some((new, true)), stand(1, 2, 3), true), None);
    }

    #[test]
    fn a_clash_cannot_reactivate_an_issuer_in_either_order() {
        let (a, b) = (stand(4, 8, 1), stand(4, 8, 2));
        for (current, offered) in [(a, b), (b, a)] {
            assert_eq!(turned(offered, current), Some(Turned::Superseded));
            assert_eq!(enrolled(Some((current, false)), offered, true), None);
            assert_eq!(enrolled(Some((current, true)), offered, false), None);
        }
    }
}
