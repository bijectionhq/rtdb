//! Claim verification on a shard writer (SHARD-v1 §3, §6): a shard writer opens the claims its batch carries before it
//! asks its grant, then checks each against the places it owns at the head it decides at. A claim whose footprint lies
//! within those places is verified as at N = 1. A writer the shard runtime runs reads the other shards at the version
//! below its decision's (§6.3 step 3), so its claims may reach any place; a writer without peers refuses a claim whose
//! footprint reaches a place another shard owns [`SHARD_CROSS_SHARD`].

use crate::write::placement::HeadFold;
use std::sync::Arc;

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::head::HeadState;
use rtdb_keys::{claims::{Claim, ClaimEvidence, ClaimVerifier}, tokens::TokenKeyRing};
use rtdb_unit_store::crypt::tokens::verify_claims_in;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use crate::placement::footprint::within;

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

fn cross_shard() -> Anomaly {
    Anomaly::from_code(crate::errors::SHARD_CROSS_SHARD,
        "The claim reaches places another shard owns; a shard writer verifies claims within its own places only")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rtdb_fold_persisted::{catalog::PageCache, history::DbHead};
    use rtdb_value::{claim::{ClaimFootprint, ClaimRegion}, coord::{Cut, SpaceId}, id::TableRef};

    use crate::placement::footprint::{footprint_owners, split_owners};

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
