//! Claim verification on a shard writer (SHARD-v1 §3, §6): a shard writer opens the claims its batch carries before it
//! asks its grant, then checks each against the places it owns at the head it decides at. A claim whose footprint lies
//! within those places is verified as at N = 1. A writer the shard runtime runs reads the other shards at the version
//! below its decision's (§6.3 step 3), so its claims may reach any place; a writer without peers refuses a claim whose
//! footprint reaches a place another shard owns [`SHARD_CROSS_SHARD`].

use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::{head::HeadState, history::{PlacedRange, ShardPlacement}};
use rtdb_keys::{claims::{Claim, ClaimEvidence, ClaimVerifier}, tokens::TokenKeyRing};
use rtdb_value::claim::ClaimRegion;
use rtdb_unit_store::crypt::tokens::verify_claims_in;
use rtdb_value::{cell::{Cell as RowCell, CellRange}, error::{Anomaly, Result}, id::TableRef};
use uuid::Uuid;

/// The code of the refusal a shard writer gives a claim whose footprint reaches a place another shard owns, or the
/// whole database, while it has no peers to read the other shards through (SHARD-v1 §6.3 step 3); also the refusal of
/// a write on several shards that SHARD-v2 §4 does not run: a global record or one mixed with placed writes, a scoped
/// write, a session write whose resolution spans shards. A timed write is admitted (SHARD-v2 §6).
pub const SHARD_CROSS_SHARD: &str = "rtdb.shard/cross-shard";

/// How a shard writer opens the claims of one batch: every claim at once, before the grant, since opening may wait on
/// the token keys. Every synchronous [`ClaimVerifier`] opens a claim by verifying it.
#[async_trait::async_trait]
pub trait ClaimOpener: Send + Sync {
    async fn open(&self, claims: Vec<Claim>) -> Box<dyn ClaimVerifier>;
}

#[async_trait::async_trait]
impl<T: ClaimVerifier> ClaimOpener for T {
    async fn open(&self, claims: Vec<Claim>) -> Box<dyn ClaimVerifier> {
        Box::new(Opened::of(claims, |claim| self.verify(claim)))
    }
}

/// The database's token key ring as a shard writer's claim opener: it opens each claim as today's writer does for an
/// unscoped request.
pub struct TokenClaims {
    pub database_id: Uuid,
    pub keys: Arc<dyn TokenKeyRing>,
}

#[async_trait::async_trait]
impl ClaimOpener for TokenClaims {
    async fn open(&self, claims: Vec<Claim>) -> Box<dyn ClaimVerifier> {
        Box::new(verify_claims_in(self.database_id, self.keys.as_ref(), &claims, None).await)
    }
}

/// Claims opened for one batch, each with its verdict. A claim not opened is invalid, as at N = 1.
pub(super) struct Opened(Vec<(Claim, Result<ClaimEvidence>)>);

impl Opened {
    fn of(claims: impl IntoIterator<Item = Claim>, mut verify: impl FnMut(&Claim) -> Result<ClaimEvidence>) -> Self {
        let mut opened: Vec<(Claim, Result<ClaimEvidence>)> = Vec::new();
        for claim in claims {
            if !opened.iter().any(|(known, _)| *known == claim) {
                let verdict = verify(&claim);
                opened.push((claim, verdict));
            }
        }
        Self(opened)
    }
}

impl ClaimVerifier for Opened {
    fn verify(&self, claim: &Claim) -> Result<ClaimEvidence> {
        self.0.iter().find(|(known, _)| known == claim).map(|(_, verdict)| verdict.clone())
            .unwrap_or_else(|| Err(Anomaly::from_code(crate::errors::INVALID_CLAIM, "Invalid query claim")))
    }
}

/// `claims` as `opened` verified them, each refused [`SHARD_CROSS_SHARD`] unless its footprint lies within the places
/// `shard` owns by `head`'s placement map.
pub(super) fn placed<'a>(
    opened: &dyn ClaimVerifier, claims: impl IntoIterator<Item = &'a Claim>, head: &HeadState, shard: ShardId,
) -> Opened {
    Opened::of(claims.into_iter().cloned(), |claim| {
        let evidence = opened.verify(claim)?;
        if !within(&evidence, head, shard) {
            return Err(cross_shard());
        }
        Ok(evidence)
    })
}

/// Whether every region of `evidence`'s footprint lies in cells `shard` owns. A row of a placed table lies at its iid's
/// cell, and a row of a table not placed at `Home`; a whole table or an index range of a placed table spans every cell; a
/// footprint that names no regions spans the whole database.
fn within(evidence: &ClaimEvidence, head: &HeadState, shard: ShardId) -> bool {
    let placement = head.meta.shard_placement();
    let placed = |table: &TableRef| !head.snapshot().placement(table).is_home();
    let Some(regions) = evidence.footprint.regions() else {
        return shard == ShardId::HOME && owns_every_cell(placement, shard);
    };
    regions.iter().all(|region| match region {
        // A claim of one row is the row's owner's alone, at its cell (SHARD-v2 R57 §5).
        ClaimRegion::Row { table, iid } => {
            let cell = if placed(table) { RowCell::At(iid.cell()) } else { RowCell::Home };
            placement.owner(cell).shard == shard
        }
        ClaimRegion::Table(table) | ClaimRegion::IndexRange { table, .. } => {
            if placed(table) { owns_every_cell(placement, shard) } else { shard == ShardId::HOME }
        }
    })
}

/// The owners of split places a write carrying `claims` must run an Xact over (SHARD-v2 R57 §5): a claim over a whole table, an
/// index range of a placed table, or the whole database reads every owner of a place that several shards own at the version
/// below the decision, so the write commits over those owners, and two concurrent writes guarded in different slices of one
/// place are ordered by their holds. A claim of one row, a claim over a table placed at `Home`, and every claim while no place is
/// split (N = 1 included) name none: the set is empty and the write is as it was.
pub(super) fn split_owners<'a>(
    opened: &dyn ClaimVerifier, claims: impl IntoIterator<Item = &'a Claim>, head: &HeadState,
) -> BTreeSet<ShardId> {
    let placement = head.meta.shard_placement();
    if !placement.has_placed_owners() {
        return BTreeSet::new();
    }
    let reaches_places = claims.into_iter().filter_map(|claim| opened.verify(claim).ok()).any(|evidence| {
        evidence.footprint.regions().is_none_or(|regions| regions.iter().any(|region| match region {
            ClaimRegion::Row { .. } => false,
            ClaimRegion::Table(table) | ClaimRegion::IndexRange { table, .. } => !head.snapshot().placement(table).is_home(),
        }))
    });
    if reaches_places { placement.split_owners() } else { BTreeSet::new() }
}

/// The owners of every cell `claims` reach, as `opened` verified them (SHARD-v2 §5.1 K5, R71): a claim of one row is the owner's
/// of its cell, a claim over a whole table or an index range of a placed table, and one that names no regions, every owner's
/// that holds a range and home's, and anything of a table placed at `Home` home's. A scoped erase holds them all, the R57 §5
/// split owners ([`split_owners`]) among them. A claim that does not verify reaches nobody: its decision refuses it.
pub(super) fn footprint_owners<'a>(
    opened: &dyn ClaimVerifier, claims: impl IntoIterator<Item = &'a Claim>, head: &HeadState,
) -> BTreeSet<ShardId> {
    let placement = head.meta.shard_placement();
    let placed = |table: &TableRef| !head.snapshot().placement(table).is_home();
    let every = placement.placed_table_owners(ShardId::HOME);
    let mut owners = BTreeSet::new();
    for evidence in claims.into_iter().filter_map(|claim| opened.verify(claim).ok()) {
        let Some(regions) = evidence.footprint.regions() else {
            owners.extend(every.iter().copied());
            continue;
        };
        for region in regions {
            match region {
                ClaimRegion::Row { table, iid } => {
                    let cell = if placed(table) { RowCell::At(iid.cell()) } else { RowCell::Home };
                    owners.insert(placement.owner(cell).shard);
                }
                ClaimRegion::Table(table) | ClaimRegion::IndexRange { table, .. } => {
                    if placed(table) {
                        owners.extend(every.iter().copied());
                    } else {
                        owners.insert(ShardId::HOME);
                    }
                }
            }
        }
    }
    owners
}

/// Whether `shard` owns every cell: home while no other shard holds a range, another shard while its ranges, joined, are the
/// whole cell space.
fn owns_every_cell(placement: &ShardPlacement, shard: ShardId) -> bool {
    if shard == ShardId::HOME {
        return placement.shards().all(|other| placement.ranges_of(other).is_empty());
    }
    PlacedRange::coalesced(&placement.ranges_of(shard)).iter().filter_map(PlacedRange::cells).eq([CellRange::ALL])
}

fn cross_shard() -> Anomaly {
    Anomaly::from_code(crate::errors::SHARD_CROSS_SHARD,
        "The claim reaches places another shard owns; a shard writer verifies claims within its own places only")
}

#[cfg(test)]
mod tests {
    use rtdb_fold_persisted::{catalog::PageCache, history::DbHead};
    use rtdb_value::{claim::ClaimFootprint, coord::{Cut, SpaceId}};

    use super::*;

    struct Fixed(ClaimEvidence);

    impl ClaimVerifier for Fixed {
        fn verify(&self, _: &Claim) -> Result<ClaimEvidence> { Ok(self.0.clone()) }
    }

    fn head() -> HeadState {
        let store: Arc<rtdb_unit_store::unit_store::UnitStore> = rtdb_unit_store::memory::writer();
        HeadState::empty(
            SpaceId([3; 32]), DbHead::genesis([1; 16]), &store, PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
            rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
        )
    }

    fn evidence(regions: impl IntoIterator<Item = ClaimRegion>) -> Fixed {
        Fixed(ClaimEvidence { basis: Cut::new([1; 16], 1), footprint: ClaimFootprint::from_regions(regions), binding: Default::default() })
    }

    /// Guessed fixture: the head places no table and no range, as at N = 1; a split place is covered by the placement's own test
    /// (`the_split_owners_are_every_owner_of_a_place_a_range_cuts_and_none_while_no_place_is_cut`).
    #[test]
    fn no_claim_names_a_split_owner_at_one_shard_and_a_row_claim_names_none() {
        let claim = Claim::from_bytes(vec![1]);
        let table = evidence([ClaimRegion::Table(TableRef::new("app", "placed"))]);
        assert!(split_owners(&table, [&claim], &head()).is_empty(), "no place is split at N = 1, so the write is as it was");
        let row = evidence([ClaimRegion::Row { table: TableRef::new("app", "placed"), iid: rtdb_value::id::Iid([0; 16]) }]);
        assert!(split_owners(&row, [&claim], &head()).is_empty(), "a claim of one row is its owner's alone");
    }

    /// SHARD-v2 §5.1 K5, R71 (unrun; guessed fixture: a head whose map folded one `Place` of shard 2, and no table placed): a
    /// claim over a table placed at `Home`, or of one of its rows, reaches home alone; a claim that names no regions reaches every
    /// owner holding a range, and home; a claim that does not verify reaches nobody.
    #[test]
    fn r71_a_claim_reaches_the_owners_of_its_footprint_and_one_naming_no_regions_reaches_every_owner() {
        let claim = Claim::from_bytes(vec![1]);
        let place = rtdb_format::log_record::shard::ShardRecord::Place {
            places: vec![rtdb_format::log_record::shard::PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }],
            shard: ShardId(2), epoch: 1, seat: None,
        };
        let placed_head = {
            let store: Arc<rtdb_unit_store::unit_store::UnitStore> = rtdb_unit_store::memory::writer();
            HeadState::empty(
                SpaceId([3; 32]), DbHead::genesis([1; 16]).fold_shard_record(&place, 5).unwrap(), &store,
                PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)), rtdb_format::trie::TrieConfig::default(),
                rtdb_keys::memory::lineage_keys(),
            )
        };
        let table = evidence([ClaimRegion::Table(TableRef::new("app", "home"))]);
        assert_eq!(footprint_owners(&table, [&claim], &placed_head), BTreeSet::from([ShardId::HOME]), "a Home table is home's");
        let row = evidence([ClaimRegion::Row { table: TableRef::new("app", "home"), iid: rtdb_value::id::Iid([0x50; 16]) }]);
        assert_eq!(footprint_owners(&row, [&claim], &placed_head), BTreeSet::from([ShardId::HOME]), "a row of a Home table lies at Home");
        let whole = Fixed(ClaimEvidence { basis: Cut::new([1; 16], 1), footprint: ClaimFootprint::default(), binding: Default::default() });
        assert_eq!(footprint_owners(&whole, [&claim], &placed_head), BTreeSet::from([ShardId::HOME, ShardId(2)]), "the whole database is every owner's");
        assert_eq!(footprint_owners(&whole, [&claim], &head()), BTreeSet::from([ShardId::HOME]), "at N = 1 home owns every cell");
        assert!(footprint_owners(&whole, [], &placed_head).is_empty(), "no claim reaches nobody");
    }
}
