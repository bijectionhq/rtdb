//! Control admits a birth or an attach that a data node brought for its caller by the caller's own capability chain.

use std::sync::Arc;

use logkeeper_contract::effects::{Monotonic, WallClock};
use rtdb_cell_records::{
    grant_roots::GrantRoots, name::DatabaseName, records::{Db, Pool}, standing::ReceiptKey,
};
use rtdb_domain::{admission::PermitOrigin, names::CellName, tenant::{TenantMember, TenantSelector, TenantSelectors}};
use rtdb_store::register::NodeId;
use rtdb_trust::{
    access::AccessVerb, actor::{self, Purpose}, capability::{Chain, RootRegisterRead}, trust_roots::{AdmittedCapability, CapabilityProofClock, TrustRootFreshness},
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

impl LifecycleDesk {
    /// Refuses an order that the relayed chain does not admit under the current roots: an expired chain, one of another
    /// cell or pool, and one whose caller, database or name is not the order's.
    pub(crate) async fn require_placed_caller(
        &self, order: PlacedOrder<'_>, key: &ReceiptKey, audience: &TenantSelectors, proof: &CallerProof, judge: ChainJudge<'_>,
    ) -> Result<()> {
        let realm = CellName::try_from(self.cell().as_str().to_owned())?;
        let chain = Chain::decode_cbor(&proof.signed_chain).map_err(|_| not_admitted())?;
        let observed_at = rtdb_effects::HeldSince::now(judge.monotonic);
        let roots = judge.grant_roots.for_pool(judge.pool.clone()).current().await?;
        let current = Arc::new(TrustRootFreshness::with_proof_clock(Arc::clone(judge.proof_clock)));
        current.install(roots, observed_at);
        let now = judge.wall.now();
        let capability = current.admit(&chain, proof.subject_key, now)?;
        let assigned = capability.tenant_member_key().ok_or_else(not_admitted)?;
        let member = proof.actor.member_in(&realm);
        let (verb, database, name) = match order {
            PlacedOrder::Create { database, feed_key, name } => (
                AccessVerb::Create,
                capability.covers_database(database.0.into_bytes(), &rtdb_log::feed_key::at_birth(feed_key, database.0)),
                Some(name),
            ),
            PlacedOrder::Attach { child, name } => (AccessVerb::Fork, self.covers_fork_parent(&capability, child).await?, name),
        };
        let step = placed_step(Shown {
            actor: match member {
                Some(TenantMember::CapabilityKey { key_digest, .. }) => Actor::Key { same: key_digest == assigned },
                Some(_) => Actor::Account,
                None => Actor::AnotherCell,
            },
            receipt: key.principal == actor::lifecycle_principal(assigned, &proof.actor),
            ordered: capability.admits_lifecycle(verb, now)?,
            database,
            name: name.is_none_or(|name| capability.binds_name(name.as_str())),
            audience: member.is_some_and(|member| audience.admits(&realm, member)),
        });
        match step {
            PlacedStep::Admitted => {}
            PlacedStep::AnotherCaller | PlacedStep::NotGranted => return Err(not_admitted()),
        }
        let revocations = [
            actor::digest(Purpose::TerminalRevocation, &proof.actor),
            actor::authority_revocation(&realm, &PermitOrigin::Capability { actor: proof.actor.clone(), member: assigned }),
        ];
        self.records().claim_with_terminal_revocations(self.cell(), |revoked| {
            if revocations.iter().any(|digest| revoked.get(digest).is_some()) { return Err(not_admitted()); }
            capability.check(judge.wall.now())
        }).await
    }

    /// Whether the grant covers the parent that the prepared `child` records.
    async fn covers_fork_parent(&self, capability: &AdmittedCapability, child: Db) -> Result<bool> {
        let prepared = self.records().named(self.cell(), child).await?
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::FORK_NEVER_ADMITTED, "The child has no fork reservation"))?;
        let Some(source) = prepared.value.fork_source else { return Ok(false) };
        let parent = source.parent.0.into_bytes();
        // Disposal deletes the birth record of a parent that ended, and its id is never used again.
        Ok(match self.records().binding(self.cell(), source.parent).await? {
            Some(binding) => capability.covers_database(parent, &binding.birth.feed_key),
            None => capability.may_cover_database(parent),
        })
    }
}

fn not_admitted() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "The caller's capability does not admit this order")
}

#[cfg(test)]
mod tests;
