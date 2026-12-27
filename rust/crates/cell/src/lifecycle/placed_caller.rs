//! Control admits a birth or an attach that a data node brought for its caller by the caller's own capability chain.

#[path = "placed_caller_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placed_caller_step;
use placed_caller_step as step;

use std::sync::Arc;

use logkeeper_effects::{Monotonic, WallClock};
use rtdb_cell_registers::{
    grant_roots::GrantRoots, name::DatabaseName, records::{Db, NamedRecord, Pool}, standing::ReceiptKey,
};
use rtdb_domain::{admission::PermitOrigin, names::{CellName, PoolName}, tenant::{TenantMember, TenantSelector, TenantSelectors}};
use rtdb_store::register::NodeId;
use rtdb_trust::{
    access::AccessVerb, actor, capability::{Chain, PoolCeiling, RootRegisterRead}, trust_roots::{AdmittedCapability, CapabilityProofClock, TrustRootFreshness},
};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use super::{copy_export::CopyAttachPermit, desk::LifecycleDesk, placed_step::{Actor, PlacedStep, Shown, placed_step}};

/// What a node relays of its caller. Control verifies the chain, and the caller of the order is who the chain says. The
/// chain is no signature over the order: a node that has served a caller can bring other orders under the caller's chain
/// until its leaf expires.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallerProof {
    pub actor: TenantSelector,
    /// The key that the caller proved to the node. The chain must name it.
    pub subject_key: [u8; 32],
    pub signed_chain: Vec<u8>,
}

/// An order that a node brought to Control, and the permit of a copy that its client consented to.
pub(crate) struct Placed {
    pub(crate) node: NodeId,
    pub(crate) copy: Option<CopyAttachPermit>,
}

/// What a relayed chain must admit.
#[derive(Clone, Copy)]
pub(crate) enum PlacedOrder<'a> {
    Create { database: Db, feed_key: &'a [u8], name: &'a DatabaseName },
    Attach { child: Db, name: Option<&'a DatabaseName> },
}

/// What Control judges a relayed chain by: its clocks and the grant roots of the pool whose node brought it.
pub(crate) struct ChainJudge<'a> {
    pub(crate) pool: &'a Pool,
    pub(crate) wall: &'a dyn WallClock,
    pub(crate) monotonic: &'a Arc<dyn Monotonic>,
    pub(crate) grant_roots: &'a GrantRoots,
    pub(crate) proof_clock: &'a Arc<CapabilityProofClock>,
}

impl ChainJudge<'_> {
    /// The grant of a relayed chain under the current roots. The chain must name `subject_key`, the key that the caller
    /// proved to the node.
    pub(crate) async fn admit(&self, signed_chain: &[u8], subject_key: [u8; 32]) -> Result<AdmittedCapability> {
        let chain = Chain::decode_cbor(signed_chain).map_err(|_| not_admitted())?;
        let observed_at = rtdb_effects::HeldSince::now(self.monotonic);
        let roots = self.grant_roots.for_pool(self.pool.clone()).current().await?;
        let current = Arc::new(TrustRootFreshness::with_proof_clock(Arc::clone(self.proof_clock)));
        current.install(roots, observed_at);
        current.admit(&chain, subject_key, self.wall.now())
    }
}

impl LifecycleDesk {
    /// Refuses a grant whose actor or authority was revoked for good, and one that no longer stands.
    pub(crate) async fn require_unrevoked(
        &self, grant: &AdmittedCapability, actor: &TenantSelector, member: [u8; 32], wall: &dyn WallClock,
    ) -> Result<()> {
        let realm = CellName::try_from(self.cell().as_str().to_owned())?;
        let origin = PermitOrigin::Capability { actor: actor.actor_key(&realm).ok_or_else(not_admitted)?, member };
        let [actor, authority] = [actor::terminal_revocation(origin.actor()), actor::authority_revocation(&realm, &origin)];
        self.records().claim_with_terminal_revocations(self.cell(), |revoked| {
            if step::revoked(revoked.get(&actor).is_some(), revoked.get(&authority).is_some()) { return Err(not_admitted()); }
            grant.check(wall.now())
        }).await
    }

    /// Refuses an order that the relayed chain does not admit under the current roots: an expired chain, one of another
    /// cell or pool, and one whose caller, database or name is not the order's. It answers the pools that the chain covers.
    pub(crate) async fn require_placed_caller(
        &self, order: PlacedOrder<'_>, key: &ReceiptKey, audience: &TenantSelectors, proof: &CallerProof, judge: ChainJudge<'_>,
    ) -> Result<PoolCeiling> {
        let realm = CellName::try_from(self.cell().as_str().to_owned())?;
        let capability = judge.admit(&proof.signed_chain, proof.subject_key).await?;
        let assigned = capability.tenant_member_key().ok_or_else(not_admitted)?;
        let member = proof.actor.member_in(&realm);
        let (verb, database, name) = match order {
            PlacedOrder::Create { database, feed_key, name } => (
                AccessVerb::Create,
                capability.covers_database(database.0.into_bytes(), &rtdb_log::feed_key::at_birth(feed_key, database.0)),
                Some(name),
            ),
            PlacedOrder::Attach { child, name } => (AccessVerb::Fork, self.covers_fork_parent(&capability, child, key, judge.pool).await?, name),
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

    /// Whether the grant covers the parent that the prepared `child` records. A child that `reservation` did not fork is
    /// refused as an unknown one is, whatever the grant covers. That answer depends on the key and on `asked`, the pool
    /// whose node brought the order, and on nothing of the child.
    async fn covers_fork_parent(
        &self, capability: &AdmittedCapability, child: Db, reservation: &ReceiptKey, asked: &Pool,
    ) -> Result<bool> {
        let prepared = self.records().named(self.cell(), child).await?.map(|record| record.value);
        let reserved = match &prepared {
            Some(prepared) => self.reserved_under(prepared, child, reservation).await?,
            None => false,
        };
        let Some(prepared) = prepared.filter(|_| reserved) else {
            return Err(if step::reservation_expired(reservation.issued_at_millis, self.expired_through(asked).await?) {
                rtdb_cell_registers::errors::receipt_expired()
            } else {
                Anomaly::from_code(rtdb_cell_registers::errors::FORK_RESERVATION_MISSING, "The reservation forked no such child")
            });
        };
        let Some(source) = prepared.fork_source else { return Ok(false) };
        let parent = source.parent.0.into_bytes();
        // Disposal deletes the birth record of a parent that ended, and its id is never used again.
        Ok(match self.records().binding(self.cell(), source.parent).await? {
            Some(binding) => capability.covers_database(parent, &binding.birth.feed_key),
            None => capability.may_cover_database(parent),
        })
    }

    /// Whether `reservation` forked the `prepared` child: its receipt planned the child, or the attach that it claimed
    /// still names it, which outlives the receipt.
    async fn reserved_under(&self, prepared: &NamedRecord, child: Db, reservation: &ReceiptKey) -> Result<bool> {
        let Some(pool) = &prepared.fork_reservation_pool else { return Ok(false) };
        let records = self.records();
        let planned = records.receipts().read(&records.receipt_key(pool, reservation)?).await?
            .and_then(|receipt| receipt.value.planned);
        if step::planned_child(planned.map(|db| db.0.as_u128()), child.0.as_u128()) {
            return Ok(true);
        }
        let disposition = records.fork_disposition(pool, child).await?;
        Ok(step::claimed_child(disposition.map(|state| state.value.binding().map(|binding| binding.owner == *reservation))))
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
