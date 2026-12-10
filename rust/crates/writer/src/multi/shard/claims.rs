//! Claim verification on a shard writer (SHARD-v1 §3, §6): a shard writer opens the claims its batch carries before it
//! asks its grant, then checks each against the places it owns at the head it decides at. A claim whose footprint lies
//! within those places is verified as at N = 1. A writer the shard runtime runs reads the other shards at the version
//! below its decision's (§6.3 step 3), so its claims may reach any place; a writer without peers refuses a claim whose
//! footprint reaches a place another shard owns [`SHARD_CROSS_SHARD`].

use std::sync::Arc;

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::{head::HeadState, history::{PlacedRange, ShardPlacement}};
use rtdb_keys::{claims::{Claim, ClaimEvidence, ClaimVerifier}, tokens::TokenKeyRing};
use rtdb_value::claim::ClaimRegion;
use rtdb_unit_store::crypt::tokens::verify_claims_in;
use rtdb_value::{error::{Anomaly, Result}, id::{Place, TableRef}};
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
            .unwrap_or_else(|| Err(Anomaly::from_code(crate::multi::shard::errors::INVALID_CLAIM, "Invalid query claim")))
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

/// Whether every region of `evidence`'s footprint lies in a place `shard` owns. A row of a placed table lies at its
/// iid's prefix, and a row of a table not placed at `Home`; a whole table or an index range of a placed table spans
/// every prefix; a footprint that names no regions spans the whole database.
fn within(evidence: &ClaimEvidence, head: &HeadState, shard: ShardId) -> bool {
    let placement = head.meta.shard_placement();
    let placed = |table: &TableRef| !head.snapshot().placement(table).is_home();
    let Some(regions) = evidence.footprint.regions() else {
        return shard == ShardId::HOME && owns_every_prefix(placement, shard);
    };
    regions.iter().all(|region| match region {
        ClaimRegion::Row { table, iid } => {
            let place = if placed(table) {
                let mut prefix = [0; 4];
                prefix.copy_from_slice(&iid.0[..4]);
                Place::At(prefix)
            } else {
                Place::Home
            };
            placement.owner(place).shard == shard
        }
        ClaimRegion::Table(table) | ClaimRegion::IndexRange { table, .. } => {
            if placed(table) { owns_every_prefix(placement, shard) } else { shard == ShardId::HOME }
        }
    })
}

/// Whether `shard` owns every four-byte prefix: home while no other shard holds a range, another shard while its
/// ranges cover the whole prefix space.
fn owns_every_prefix(placement: &ShardPlacement, shard: ShardId) -> bool {
    if shard == ShardId::HOME {
        return placement.shards().all(|other| placement.ranges_of(other).is_empty());
    }
    let mut next = 0u64;
    for range in placement.ranges_of(shard) {
        let PlacedRange::Prefixes { start, end } = range else { return false };
        if u64::from(start) != next {
            return false;
        }
        next = end.map_or(1 << 32, u64::from);
    }
    next == 1 << 32
}

fn cross_shard() -> Anomaly {
    Anomaly::from_code(crate::multi::shard::errors::SHARD_CROSS_SHARD,
        "The claim reaches places another shard owns; a shard writer verifies claims within its own places only")
}
