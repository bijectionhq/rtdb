//! Decisions over verified capability and database facts.

use std::sync::Arc;

use logkeeper_effects::{SuspendSample, Tick, WallTime};
use rtdb_effects::HeldSince;
use {rtdb_value::error::Result, rtdb_domain::scope::{DecisionScope, ScopeFilter}};
use rtdb_domain::admission::{AuthorityPosition, PermitOrigin, PermitProvenance};
use rtdb_domain::{names::{CellName, PoolName}, tenant::{TenantMember, TenantSelector}};

use crate::{
    capability::{AccessTarget, RootVersions},
    release::{AnswerRelease, ReleaseWindow},
    rights::{Right, RightSet},
    trust_roots::{AdmittedCapability, CapabilityRootObservation, TrustRootFreshness, invalid_grant},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod decision;

/// Exact database scope and requested rights of an admitted capability use.
pub struct DatabaseTarget {
    cell: CellName,
    pool: PoolName,
    id: [u8; 16],
    birth_key: Vec<u8>,
    /// The exact birth's explicit ceilings, under which a birth-gated right was admitted; an advance keeps them.
    ceilings: rtdb_domain::tenant::ExplicitCeilings,
    needed: RightSet,
    chain_digest: [u8; 32],
    member_key: Option<[u8; 32]>,
    roots: Arc<TrustRootFreshness>,
    positions: RootVersions,
    position: Option<AuthorityPosition>,
    fresh_until: FreshUntil,
    visibility: DecisionScope,
}

/// A checked grant for one target and one observation.
pub struct Authorized<Target> {
    target: Target,
}

/// One whole database footprint admitted at the chain's current root observation.
pub struct FootprintTarget {
    fresh_until: FreshUntil,
    expires_at: WallTime,
}

/// One page of a family member's answer, admitted under the chain that reads the family, at one root observation.
pub struct MemberPageTarget {
    member: [u8; 16],
    fresh_until: FreshUntil,
    expires_at: WallTime,
}

/// The coverage of one cell directory page. Deadline discovery filters individual births
/// and may return an empty page with a continuation even under a single-database grant.
pub enum DirectoryRead<'a> {
    Feed { pool: &'a str, ranges: &'a [rtdb_value::key_range::KeyRange] },
    Deadlines { pool: &'a str, births: &'a [([u8; 16], Vec<u8>)] },
    Route { pool: &'a PoolName, id: [u8; 16], birth_key: &'a [u8] },
    Journal,
}

pub struct DirectoryPageTarget {
    fresh_until: FreshUntil,
    expires_at: WallTime,
}

impl Authorized<DirectoryPageTarget> {
    pub fn into_answer_release(self, sampled: Tick, wall: WallTime) -> Result<AnswerRelease> {
        let DirectoryPageTarget { fresh_until, expires_at } = self.target;
        bounded_release(fresh_until, expires_at, sampled, wall)
    }
}

impl DirectoryRead<'_> {
    fn facts(self, observation: &CapabilityRootObservation<'_>) -> decision::DirectoryFacts {
        use crate::capability::{LabelCoverage, PoolCeiling};
        use decision::DirectoryFacts;

        let capability = observation.capability();
        let reads = |target| observation.rights_on(target).contains(Right::Read);
        match self {
            DirectoryRead::Feed { pool, ranges } => DirectoryFacts::Feed {
                same_pool: pool == capability.pool().as_str(), ranges: ranges.len(), readable: reads(AccessTarget::Feed(ranges)),
            },
            DirectoryRead::Deadlines { pool, births } => DirectoryFacts::Deadlines {
                same_pool: pool == capability.pool().as_str(),
                unrestricted: capability.reader_scope() == ScopeFilter::Unrestricted,
                read: capability.rights().contains(Right::Read),
                births_readable: births.iter().all(|(id, key)| decision::deadline_birth_admitted(
                    key.len(), reads(AccessTarget::FeedOf { id: *id, birth_key: key }),
                )),
            },
            DirectoryRead::Route { pool, id, birth_key } => DirectoryFacts::Route {
                pool_allowed: capability.leaf().pool_ceiling.admits(pool), key_len: birth_key.len(),
                readable: reads(AccessTarget::Database { id, birth_key, labels: &LabelCoverage::All }),
            },
            DirectoryRead::Journal => DirectoryFacts::Journal {
                cell_wide: matches!(capability.leaf().pool_ceiling, PoolCeiling::CellWide), readable: reads(AccessTarget::Cell),
            },
        }
    }
}

pub(crate) fn authorize_directory_page(
    observation: CapabilityRootObservation<'_>, cell: &str, page: DirectoryRead<'_>,
) -> Result<Authorized<DirectoryPageTarget>> {
    let capability = observation.capability();
    let facts = page.facts(&observation);
    if !decision::directory_admitted(cell == capability.cell().as_str(), facts) {
        return Err(invalid_grant());
    }
    Ok(Authorized { target: DirectoryPageTarget {
        fresh_until: observation.fresh_until(), expires_at: capability.expires_at(),
    } })
}

/// Complete source export with the actor selected at admission.
pub struct CopyExportTarget {
    database: DatabaseTarget,
    actor: TenantSelector,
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
        authorize(current, pool, id, birth_key, &self.target.ceilings, self.target.needed)
    }

    pub fn reader_scope(&self) -> &ScopeFilter {
        self.target.visibility.read_scope()
    }

    pub fn into_reader_scope(self) -> ScopeFilter {
        self.target.visibility.read_scope().clone()
    }

    /// Consumes the exact read permit, just advanced, into the release of one answer page, bounded by the earlier of
    /// its own freshness and the expiry of `capability`, the admitted chain it was advanced for, from one clock sample.
    pub fn into_answer_release(self, capability: &AdmittedCapability, sampled: Tick, wall: WallTime) -> Result<AnswerRelease> {
        if !self.target.needed.contains(Right::Read) || self.target.chain_digest != capability.chain_digest() {
            return Err(invalid_grant());
        }
        bounded_release(self.target.fresh_until, capability.expires_at(), sampled, wall)
    }

    /// Consumes a write or erasure permit into the decision's row scope and the provenance the writer records with
    /// each event it commits. `actor` is the principal's proved identity; a key-only actor must be the chain's stable
    /// assigned key. The position is the grant-root stream version that admitted the chain, so a permit observed
    /// outside the active authority epoch admits no write.
    pub fn into_write_admission(self, actor: TenantSelector) -> Result<(DecisionScope, PermitProvenance)> {
        let target = self.target;
        let position = target.position.ok_or_else(invalid_grant)?;
        let exact_actor = match actor.member_in(&target.cell) {
            Some(TenantMember::CapabilityKey { key_digest, .. }) => target.member_key == Some(key_digest),
            Some(TenantMember::Local { .. } | TenantMember::Oidc { .. }) => true,
            None => false,
        };
        if !decision::write_admission(
            target.needed.contains(Right::Write) || target.needed.contains(Right::Erase),
            exact_actor, position.version(), target.positions.cell,
        ) {
            return Err(invalid_grant());
        }
        let actor = actor.actor_key(&target.cell).ok_or_else(invalid_grant)?;
        let provenance = PermitProvenance::recorded(&target.cell, PermitProvenance::VERSION, position,
            PermitOrigin::Capability { actor, member: target.chain_digest })?;
        Ok((target.visibility, provenance))
    }

    pub fn fresh_until(&self) -> FreshUntil {
        self.target.fresh_until
    }

    pub(crate) fn bind_copy_actor(self, actor: TenantSelector, verified_member: [u8; 32]) -> Result<Authorized<CopyExportTarget>> {
        let database = self.target;
        let needed = RightSet::only(Right::Read).with(Right::ReadProtected).with(Right::Export);
        let member = actor.member_in(&database.cell).ok_or_else(invalid_grant)?;
        let key_mismatch = matches!(member, TenantMember::CapabilityKey { key_digest, .. } if key_digest != verified_member);
        if !decision::copy_actor_bound(
            database.needed.bits(), needed.bits(), *database.visibility.read_scope() == ScopeFilter::Unrestricted, !key_mismatch,
        ) {
            return Err(invalid_grant());
        }
        Ok(Authorized { target: CopyExportTarget { database, actor } })
    }
}

impl Authorized<CopyExportTarget> {
    pub fn fresh_until(&self) -> Tick { self.target.database.fresh_until.tick() }

    /// Records the sealed export actor at the grant-root stream position that admitted the source.
    /// An observation outside the active authority epoch records nothing.
    pub fn record_copy_export(self) -> Result<PermitProvenance> {
        let CopyExportTarget { database, actor } = self.target;
        let position = database.position.ok_or_else(invalid_grant)?;
        if position.version() != database.positions.cell { return Err(invalid_grant()); }
        let actor = actor.actor_key(&database.cell).ok_or_else(invalid_grant)?;
        PermitProvenance::recorded(&database.cell, PermitProvenance::VERSION, position,
            PermitOrigin::Capability { actor, member: database.chain_digest })
    }
}

impl Authorized<FootprintTarget> {
    /// Consumes the permit for one footprint observation, including a change feed's floor advance.
    pub fn into_answer_release(self, sampled: Tick, wall: WallTime) -> Result<AnswerRelease> {
        let FootprintTarget { fresh_until, expires_at } = self.target;
        bounded_release(fresh_until, expires_at, sampled, wall)
    }
}

impl Authorized<MemberPageTarget> {
    pub fn member(&self) -> [u8; 16] {
        self.target.member
    }

    /// Consumes the member page permit into the release of that page, bounded by the earlier of its root observation's
    /// freshness and its chain's expiry, from one clock sample.
    pub fn into_answer_release(self, sampled: Tick, wall: WallTime) -> Result<AnswerRelease> {
        bounded_release(self.target.fresh_until, self.target.expires_at, sampled, wall)
    }
}

/// Where the freshness of one root observation ends: the tick it ends at, and both clocks as they stood before the
/// observation was judged. The ticks stop while the host is suspended, so the tick alone would let a root removed
/// during a suspend go on releasing answers.
#[derive(Clone, Copy, Debug)]
pub struct FreshUntil {
    judged: HeldSince,
    tick: Tick,
}

impl FreshUntil {
    pub(crate) fn new(judged: HeldSince, tick: Tick) -> Self { Self { judged, tick } }

    pub fn tick(self) -> Tick { self.tick }

    /// The freshness left at the judgment, counted from there through any suspend. `None` on a port that keeps no count.
    fn window(self) -> Option<ReleaseWindow> {
        Some(ReleaseWindow {
            sampled: self.judged.tick(), clock: SuspendSample::ThroughSuspend(self.judged.counted()?),
            allowance: self.tick.checked_duration_since(self.judged.tick())?, relay_owner: None,
        })
    }
}

/// The release of one answer page from one clock sample, bounded by the earlier of its permit's root freshness and its
/// chain's expiry; a permit with neither left releases nothing. The freshness is also counted through a host suspend
/// from the root observation, where the sampled wall clock may have been stepped back over one.
fn bounded_release(fresh_until: FreshUntil, expires_at: WallTime, sampled: Tick, wall: WallTime) -> Result<AnswerRelease> {
    let allowance = fresh_until.tick().checked_duration_since(sampled).ok_or_else(invalid_grant)?
        .min(expires_at.duration_since(wall).ok_or_else(invalid_grant)?);
    if allowance.is_zero() {
        return Err(invalid_grant());
    }
    let through_suspend = fresh_until.window().ok_or_else(invalid_grant)?;
    Ok(AnswerRelease::bounded(ReleaseWindow { sampled, clock: SuspendSample::Wall(wall), allowance, relay_owner: None })
        .and(AnswerRelease::bounded(through_suspend)))
}

pub(crate) fn authorize_footprint(
    observation: CapabilityRootObservation<'_>, pool: &str, id: [u8; 16], birth_key: &[u8],
) -> Result<Authorized<FootprintTarget>> {
    let capability = observation.capability();
    if capability.label_coverage() != &crate::capability::LabelCoverage::All {
        return Err(invalid_grant());
    }
    let expires_at = capability.expires_at();
    let permit = authorize(observation, pool, id, birth_key, &rtdb_domain::tenant::ExplicitCeilings::NONE,
        RightSet::only(Right::ReadFootprint))?;
    Ok(Authorized { target: FootprintTarget { fresh_until: permit.fresh_until(), expires_at } })
}

pub(crate) fn authorize_member_page(
    observation: CapabilityRootObservation<'_>, member: [u8; 16], now: WallTime,
) -> Result<Authorized<MemberPageTarget>> {
    let capability = observation.capability();
    if !decision::member_page_admitted(&member, now.as_micros(), capability.expires_at().as_micros()) {
        return Err(invalid_grant());
    }
    Ok(Authorized {
        target: MemberPageTarget {
            member, fresh_until: observation.fresh_until(),
            expires_at: capability.expires_at(),
        },
    })
}

pub(crate) fn authorize(
    observation: CapabilityRootObservation<'_>, pool: &str, id: [u8; 16], birth_key: &[u8],
    ceilings: &rtdb_domain::tenant::ExplicitCeilings, needed: RightSet,
) -> Result<Authorized<DatabaseTarget>> {
    let capability = observation.capability();
    let labels = capability.label_coverage();
    let target = AccessTarget::Database { id, birth_key, labels };
    let rights = capability.rights_at_birth(ceilings);
    let admits_export = capability.access().is_some_and(crate::access::Access::admits_copy_export);
    if !decision::export_admitted(needed.contains(Right::Export), admits_export, labels == &crate::capability::LabelCoverage::All) {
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
            cell: capability.cell().clone(), pool: capability.pool().clone(), id, birth_key: birth_key.to_vec(),
            ceilings: ceilings.clone(), needed,
            chain_digest: capability.chain_digest(),
            member_key: capability.tenant_member_key(),
            roots: Arc::clone(capability.root_source()),
            positions: observation.versions(),
            position: observation.position(),
            fresh_until: observation.fresh_until(),
            visibility: labels.decision_visibility(rights),
        },
    })
}
