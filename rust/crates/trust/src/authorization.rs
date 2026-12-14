//! Decisions over verified capability and database facts.

use std::sync::Arc;

use rtdb_effects::{Tick, WallTime};
use rtdb_value::{
    admission::{AuthorityPosition, PermitOrigin, PermitProvenance},
    error::Result, labels::{DecisionVisibility, ReaderScope}, names::{CellName, PoolName}, tenant::TenantSelector,
};

use crate::{
    capability::{AccessTarget, RootVersions},
    rights::{Right, RightSet},
    trust_roots::{AdmittedCapability, CapabilityRootObservation, TrustRootFreshness, invalid_grant},
};

pub(crate) mod decision;
mod reaction;

pub use reaction::{ReactionTarget, authorize_keyed_reaction};

/// Exact database scope and requested rights of an admitted capability use.
pub struct DatabaseTarget {
    cell: CellName,
    pool: PoolName,
    id: [u8; 16],
    birth_key: Vec<u8>,
    needed: RightSet,
    chain_digest: [u8; 32],
    roots: Arc<TrustRootFreshness>,
    positions: RootVersions,
    fresh_until: Tick,
    visibility: DecisionVisibility,
}

/// A checked grant for one target and one observation.
pub struct Authorized<Target> {
    target: Target,
}

impl Authorized<DatabaseTarget> {
    /// Re-admits the same use at the current root observation.
    pub fn advance(
        &self, capability: &AdmittedCapability, pool: &str, id: [u8; 16], birth_key: &[u8], now: WallTime,
    ) -> Result<Self> {
        let current = capability.observed_roots(now)?;
        let same_target = self.target.cell == *capability.cell() && self.target.pool.as_str() == pool
            && self.target.id == id && self.target.birth_key.as_slice() == birth_key;
        let same_source = Arc::ptr_eq(&self.target.roots, capability.root_source());
        if !decision::advance(
            same_target && same_source && self.target.chain_digest == capability.chain_digest(),
            (self.target.positions.cell, self.target.positions.signer),
            (current.versions().cell, current.versions().signer),
        ) {
            return Err(invalid_grant());
        }
        authorize(current, pool, id, birth_key, self.target.needed)
    }

    pub fn reader_scope(&self) -> &ReaderScope {
        self.target.visibility.read_scope()
    }

    pub fn into_reader_scope(self) -> ReaderScope {
        self.target.visibility.read_scope().clone()
    }

    /// Consumes the exact read permit into its exclusive local release deadline.
    pub fn into_read_release_deadline(self) -> Result<Tick> {
        if !self.target.needed.contains(Right::Read) {
            return Err(invalid_grant());
        }
        Ok(self.target.fresh_until)
    }

    /// Projects the admitted grant's row scope into a decision with an admitted write or erasure effect.
    pub fn into_write_visibility(self) -> Result<DecisionVisibility> {
        if !self.target.needed.contains(Right::Write) && !self.target.needed.contains(Right::Erase) {
            return Err(invalid_grant());
        }
        Ok(self.target.visibility)
    }

    pub fn fresh_until(&self) -> Tick {
        self.target.fresh_until
    }

    pub fn observed_cell_version(&self) -> u64 { self.target.positions.cell }

    /// Consumes the source permit into a publication record after the placement authority supplies the active stream.
    pub fn record_copy_export(self, actor: TenantSelector, position: AuthorityPosition) -> Result<PermitProvenance> {
        let target = self.target;
        let needed = RightSet::only(Right::Read).with(Right::ReadProtected).with(Right::Export);
        if target.needed != needed || *target.visibility.read_scope() != ReaderScope::Unrestricted
            || position.version() != target.positions.cell
        {
            return Err(invalid_grant());
        }
        PermitProvenance::recorded(&target.cell, PermitProvenance::VERSION, position,
            PermitOrigin::Capability { actor, member: target.chain_digest })
    }
}

pub(crate) fn authorize(
    observation: CapabilityRootObservation<'_>, pool: &str, id: [u8; 16], birth_key: &[u8], needed: RightSet,
) -> Result<Authorized<DatabaseTarget>> {
    let capability = observation.capability();
    let labels = capability.label_coverage();
    let target = AccessTarget::Database { id, birth_key, labels };
    let rights = capability.rights();
    if needed.contains(Right::Export) && (!capability.access().is_some_and(crate::access::Access::admits_copy_export)
        || labels != &crate::capability::LabelCoverage::All)
    {
        return Err(invalid_grant());
    }
    if !decision::authorize(
        capability.pool().as_str() == pool, capability.leaf().pool_ceiling.admits(capability.pool()),
        id != [0; 16] && !birth_key.is_empty(),
        capability.coverage().admits(target), rights.bits(), needed.bits(),
    ) {
        return Err(invalid_grant());
    }
    Ok(Authorized {
        target: DatabaseTarget {
            cell: capability.cell().clone(), pool: capability.pool().clone(), id, birth_key: birth_key.to_vec(), needed,
            chain_digest: capability.chain_digest(),
            roots: Arc::clone(capability.root_source()),
            positions: observation.versions(),
            fresh_until: observation.fresh_until(),
            visibility: labels.decision_visibility(rights),
        },
    })
}
