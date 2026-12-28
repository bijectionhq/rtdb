//! Decisions over verified role and database facts.

use std::sync::Arc;

use bijection_effects::{Tick, WallTime};
use {rtdb_value::error::Result, rtdb_domain::scope::{DecisionScope, ScopeFilter}};
use rtdb_domain::{names::{CellName, PoolName}, tenant::{TenantMember, PrincipalIdentity}};

use crate::{
    acl::AccessTarget,
    policy::PolicyVersions,
    rights::{Right, RightSet},
    session::{DatabaseSession, RoleObservation, RoleLease, invalid_grant},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod authorization_w46_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod decision;

/// Exact database scope and requested rights of an admitted role use.
pub struct DatabaseTarget {
    cell: CellName,
    pool: PoolName,
    id: [u8; 16],
    birth_key: Vec<u8>,
    /// The exact birth's explicit ceilings, under which a birth-gated right was admitted; an advance keeps them.
    ceilings: rtdb_domain::tenant::KeyGrants,
    needed: RightSet,
    token_digest: [u8; 32],
    roots: Arc<dyn RoleLease>,
    positions: PolicyVersions,
    fresh_until: FreshUntil,
    visibility: DecisionScope,
}

/// A checked grant for one target and one observation.
pub struct Authorized<Target> {
    target: Target,
}

/// One whole database footprint admitted at the role's current root observation.
pub struct FootprintTarget {
    fresh_until: FreshUntil,
    expires_at: WallTime,
}

/// One page of a family member's answer, admitted under the role that reads the family, at one root observation.
pub struct MemberPageTarget {
    member: [u8; 16],
    fresh_until: FreshUntil,
    expires_at: WallTime,
}

/// The coverage of one cell directory page. Deadline discovery filters individual births
/// and may return an empty page with a continuation even under a single-database grant.
pub enum DirectoryRead<'a> {
    Feed { pool: &'a str, ranges: &'a [rtdb_value::key_range::KeyRange] },
    Route { pool: &'a PoolName, id: [u8; 16], birth_key: &'a [u8] },
    Journal,
}

pub struct DirectoryPageTarget {
    fresh_until: FreshUntil,
    expires_at: WallTime,
}

impl Authorized<DirectoryPageTarget> {
    pub fn check_page(self, sampled: Tick, wall: WallTime) -> Result<()> {
        let DirectoryPageTarget { fresh_until, expires_at } = self.target;
        check_freshness(fresh_until, expires_at, sampled, wall)
    }
}

impl DirectoryRead<'_> {
    fn facts(self, observation: &RoleObservation<'_>) -> decision::DirectoryFacts {
        use crate::acl::{LabelCoverage, PoolCeiling};
        use decision::DirectoryFacts;

        let role = observation.role_session();
        let reads = |target| observation.rights_on(target).contains(Right::Read);
        match self {
            DirectoryRead::Feed { pool, ranges } => DirectoryFacts::Feed {
                same_pool: pool == role.pool().as_str(), ranges: ranges.len(), readable: reads(AccessTarget::Feed(ranges)),
            },
            DirectoryRead::Route { pool, id, birth_key } => DirectoryFacts::Route {
                pool_allowed: role.pool_ceiling().admits(pool), key_len: birth_key.len(),
                readable: reads(AccessTarget::Database { id, birth_key, labels: &LabelCoverage::All }),
            },
            DirectoryRead::Journal => DirectoryFacts::Journal {
                cell_wide: matches!(role.pool_ceiling(), PoolCeiling::CellWide), readable: reads(AccessTarget::Cell),
            },
        }
    }
}

pub(crate) fn authorize_directory_page(
    observation: RoleObservation<'_>, cell: &str, page: DirectoryRead<'_>,
) -> Result<Authorized<DirectoryPageTarget>> {
    let role = observation.role_session();
    let facts = page.facts(&observation);
    if !decision::directory_admitted(cell == role.cell().as_str(), facts) {
        return Err(invalid_grant());
    }
    Ok(Authorized { target: DirectoryPageTarget {
        fresh_until: observation.fresh_until(), expires_at: role.expires_at(),
    } })
}

/// Complete source export with the actor selected at admission.
pub struct CopyExportTarget {
    database: DatabaseTarget,
    actor: PrincipalIdentity,
}

impl Authorized<DatabaseTarget> {
    /// Re-admits the same use at the current root observation.
    pub fn advance(
        &self, role: &DatabaseSession, pool: &str, id: [u8; 16], birth_key: &[u8], now: WallTime,
    ) -> Result<Self> {
        let current = role.observation(now)?;
        let same_target = self.target.cell == *role.cell() && self.target.pool.as_str() == pool
            && self.target.id == id && self.target.birth_key.as_slice() == birth_key;
        let same_source = Arc::ptr_eq(&self.target.roots, role.source());
        if !decision::advance(
            same_target && same_source && self.target.token_digest == role.token_digest(),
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

    /// Requires a current Read permit for this exact token.
    pub fn check_page(self, role: &DatabaseSession, sampled: Tick, wall: WallTime) -> Result<()> {
        if !authorization_w46_step::read_bound(
            self.target.needed.contains(Right::Read), self.target.token_digest == role.token_digest(),
        ) {
            return Err(invalid_grant());
        }
        check_freshness(self.target.fresh_until, role.expires_at(), sampled, wall)
    }


    pub fn fresh_until(&self) -> FreshUntil {
        self.target.fresh_until
    }

    pub(crate) fn bind_copy_actor(self, actor: PrincipalIdentity, verified_member: [u8; 32]) -> Result<Authorized<CopyExportTarget>> {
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

}

impl Authorized<FootprintTarget> {
    /// Consumes the permit for one footprint observation, including a change feed's floor advance.
    pub fn check_page(self, sampled: Tick, wall: WallTime) -> Result<()> {
        let FootprintTarget { fresh_until, expires_at } = self.target;
        check_freshness(fresh_until, expires_at, sampled, wall)
    }
}

impl Authorized<MemberPageTarget> {
    pub fn member(&self) -> [u8; 16] {
        self.target.member
    }

    pub fn check_page(self, sampled: Tick, wall: WallTime) -> Result<()> {
        check_freshness(self.target.fresh_until, self.target.expires_at, sampled, wall)
    }
}

/// The end of the current root observation.
#[derive(Clone, Copy, Debug)]
pub struct FreshUntil(Tick);

impl FreshUntil {
    pub(crate) fn new(tick: Tick) -> Self { Self(tick) }

    pub fn tick(self) -> Tick { self.0 }
}

fn check_freshness(fresh_until: FreshUntil, expires_at: WallTime, sampled: Tick, wall: WallTime) -> Result<()> {
    if !authorization_w46_step::page_fresh(sampled < fresh_until.tick(), wall.as_micros(), expires_at.as_micros()) {
        return Err(invalid_grant());
    }
    Ok(())
}

pub(crate) fn authorize_footprint(
    observation: RoleObservation<'_>, pool: &str, id: [u8; 16], birth_key: &[u8],
) -> Result<Authorized<FootprintTarget>> {
    let role = observation.role_session();
    if role.label_coverage() != &crate::acl::LabelCoverage::All {
        return Err(invalid_grant());
    }
    let expires_at = role.expires_at();
    let permit = authorize(observation, pool, id, birth_key, &rtdb_domain::tenant::KeyGrants::NONE,
        RightSet::only(Right::ReadFootprint))?;
    Ok(Authorized { target: FootprintTarget { fresh_until: permit.fresh_until(), expires_at } })
}

pub(crate) fn authorize_member_page(
    observation: RoleObservation<'_>, member: [u8; 16], now: WallTime,
) -> Result<Authorized<MemberPageTarget>> {
    let role = observation.role_session();
    if !decision::member_page_admitted(&member, now.as_micros(), role.expires_at().as_micros()) {
        return Err(invalid_grant());
    }
    Ok(Authorized {
        target: MemberPageTarget {
            member, fresh_until: observation.fresh_until(),
            expires_at: role.expires_at(),
        },
    })
}

pub(crate) fn authorize(
    observation: RoleObservation<'_>, pool: &str, id: [u8; 16], birth_key: &[u8],
    ceilings: &rtdb_domain::tenant::KeyGrants, needed: RightSet,
) -> Result<Authorized<DatabaseTarget>> {
    let role = observation.role_session();
    let labels = role.label_coverage();
    let target = AccessTarget::Database { id, birth_key, labels };
    let rights = role.rights_at_birth(ceilings);
    let admits_export = role.access().is_some_and(crate::access::Access::admits_copy_export);
    if !decision::export_admitted(needed.contains(Right::Export), admits_export, labels == &crate::acl::LabelCoverage::All) {
        return Err(invalid_grant());
    }
    if !decision::authorize(
        role.pool().as_str() == pool, role.pool_ceiling().admits(role.pool()),
        id != [0; 16] && !birth_key.is_empty(),
        role.coverage().admits(target), rights.bits(), needed.bits(),
    ) {
        return Err(invalid_grant());
    }
    Ok(Authorized {
        target: DatabaseTarget {
            cell: role.cell().clone(), pool: role.pool().clone(), id, birth_key: birth_key.to_vec(),
            ceilings: ceilings.clone(), needed,
            token_digest: role.token_digest(),
            roots: Arc::clone(role.source()),
            positions: observation.versions(),
            fresh_until: observation.fresh_until(),
            visibility: labels.decision_visibility(rights),
        },
    })
}
