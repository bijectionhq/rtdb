//! Control admits a birth or an attach that a data node brought for its caller by the caller's own signed database token.

#[path = "placed_caller_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placed_caller_step;
use placed_caller_step as step;

use std::sync::Arc;

use bijection_effects::{Monotonic, WallClock};
use rtdb_cell_registers::{
    grant_roots::GrantRoots, name::DatabaseName, records::{Db, NamedRecord, Pool}, standing::ReceiptKey,
};
use rtdb_domain::{names::{CellName, PoolName}, tenant::{TenantMember, PrincipalIdentity, DatabaseAudience}};
use rtdb_auth::token::DatabaseToken;
use rtdb_trust::acl::PoolCeiling;
use rtdb_trust::policy::PolicyRead;
use rtdb_trust::session::DatabaseSession;
use rtdb_auth::policy_cache::{CredentialClock, PolicyCache};
use rtdb_trust::{
    access::AccessVerb, actor
};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize, Serializer};
use zeroize::Zeroizing;

use super::{desk::LifecycleDesk, placed_step::{Actor, PlacedStep, Shown, placed_step}};

/// A relayed credential. Only the peer encoding exposes its bytes.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(from = "Vec<u8>")]
pub struct SignedToken(Zeroizing<Vec<u8>>);

impl From<Vec<u8>> for SignedToken {
    fn from(bytes: Vec<u8>) -> Self { Self(Zeroizing::new(bytes)) }
}

impl std::fmt::Debug for SignedToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("[REDACTED]") }
}

impl Serialize for SignedToken {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        self.0.as_slice().serialize(serializer)
    }
}

/// What a node relays of its caller. Control verifies the token, and the caller of the order is who the token says. The
/// chain is no signature over the order: a node that has served a caller can bring other orders under the caller's chain
/// until its leaf expires.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallerProof {
    pub actor: PrincipalIdentity,
    /// The key that the caller proved to the node. The token must name it.
    pub subject_key: [u8; 32],
    pub signed_token: SignedToken,
}

/// What a relayed token must admit.
#[derive(Clone, Copy)]
pub(crate) enum PlacedOrder<'a> {
    Create { database: Db, feed_key: &'a [u8], name: &'a DatabaseName },
}

/// What Control judges a relayed token by: its clocks and the grant roots of the pool whose node brought it.
pub(crate) struct TokenVerifier<'a> {
    pub(crate) pool: &'a Pool,
    pub(crate) wall: &'a dyn WallClock,
    pub(crate) monotonic: &'a Arc<dyn Monotonic>,
    pub(crate) grant_roots: &'a GrantRoots,
    pub(crate) proof_clock: &'a Arc<CredentialClock>,
}

impl TokenVerifier<'_> {
    /// The grant of a relayed token under the current roots. The token must name `subject_key`, the key that the caller
    /// proved to the node.
    pub(crate) async fn admit(&self, signed_token: &SignedToken, subject_key: [u8; 32]) -> Result<DatabaseSession> {
        let chain = DatabaseToken::decode_cbor(&signed_token.0).map_err(|_| not_admitted())?;
        let observed_at = rtdb_effects::HeldSince::now(self.monotonic);
        let roots = self.grant_roots.for_pool(self.pool.clone()).current().await?;
        let current = Arc::new(PolicyCache::with_proof_clock(Arc::clone(self.proof_clock)));
        current.install(roots, observed_at);
        current.admit(&chain, subject_key, self.wall.now())
    }
}

impl LifecycleDesk {
    /// Refuses a grant whose actor or authority was revoked for good, and one that no longer stands.
    pub(crate) async fn require_unrevoked(
        &self, grant: &DatabaseSession, actor: &PrincipalIdentity, member: [u8; 32], wall: &dyn WallClock,
    ) -> Result<()> {
        let realm = CellName::try_from(self.cell().as_str().to_owned())?;
        let key = actor.actor_key(&realm).ok_or_else(not_admitted)?;
        let [actor, authority] = [actor::terminal_revocation(&key), actor::credential_digest(&realm, &member)];
        self.records().claim_with_terminal_revocations(self.cell(), |revoked| {
            if step::revoked(revoked.get(&actor).is_some(), revoked.get(&authority).is_some()) { return Err(not_admitted()); }
            grant.check(wall.now())
        }).await
    }

    /// Refuses an order that the relayed chain does not admit under the current roots: an expired token, one of another
    /// cell or pool, and one whose caller, database or name is not the order's. It answers the pools that the token covers.
    pub(crate) async fn require_placed_caller(
        &self, order: PlacedOrder<'_>, key: &ReceiptKey, audience: &DatabaseAudience, proof: &CallerProof, judge: TokenVerifier<'_>,
    ) -> Result<PoolCeiling> {
        let realm = CellName::try_from(self.cell().as_str().to_owned())?;
        let capability = judge.admit(&proof.signed_token, proof.subject_key).await?;
        let assigned = capability.subject_key();
        let member = proof.actor.member_in(&realm);
        let (verb, database, name) = match order {
            PlacedOrder::Create { database, feed_key, name } => (
                AccessVerb::Create,
                capability.covers_database(database.0.into_bytes(), &rtdb_domain::feed_key::at_birth(feed_key, database.0)),
                Some(name),
            ),
        };
        let step = placed_step(Shown {
            actor: match member {
                Some(TenantMember::CapabilityKey { key_digest, .. }) => Actor::Key { same: step::same_member(&key_digest, &assigned) },
                Some(TenantMember::Local { .. } | TenantMember::Oidc { .. }) => Actor::Account,
                None => Actor::AnotherCell,
            },
            receipt: key.principal == actor::lifecycle_principal(assigned, &proof.actor),
            ordered: capability.admits_lifecycle(verb, judge.wall.now())?,
            database,
            name: step::name_bound(name.map(|name| capability.binds_name(name.as_str()))),
            audience: step::in_audience(member.map(|member| audience.admits(&realm, member))),
        });
        match step {
            PlacedStep::Admitted => {}
            PlacedStep::AnotherCaller | PlacedStep::NotGranted => return Err(not_admitted()),
        }
        self.require_unrevoked(&capability, &proof.actor, assigned, judge.wall).await?;
        Ok(capability.pool_ceiling().clone())
    }

}

/// Whether `ceiling` covers `pool`. A pool whose name no ceiling can list is covered by a cell-wide one alone.
pub(crate) fn covers_pool(ceiling: &PoolCeiling, pool: &Pool) -> bool {
    let listed = PoolName::try_from(pool.as_str().to_owned()).map(|pool| ceiling.admits(&pool)).ok();
    step::covers(listed, matches!(ceiling, PoolCeiling::CellWide))
}

/// Whether `pool` is the only one that `ceiling` covers.
pub(crate) fn covers_only(ceiling: &PoolCeiling, pool: &Pool) -> bool {
    let only = PoolName::try_from(pool.as_str().to_owned()).map(|pool| *ceiling == PoolCeiling::only(pool)).ok();
    step::covers_only(only)
}

/// The refusal of a repeat whose chain does not cover the pool of the earlier attempt. That attempt can have taken effect.
pub(crate) fn uncovered() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::BIRTH_POOL_UNCOVERED,
        "The capability does not cover the pool of the earlier attempt; repeat the request with one that does").with_prior_use_unknown()
}

fn not_admitted() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::ACCESS_DENIED, "The caller's capability does not admit this order")
}

#[cfg(test)]
pub(super) mod tests;
