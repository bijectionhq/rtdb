//! A database role already authenticated by the listener.
use std::sync::Arc;
use bijection_effects::{Tick, WallTime};
use rtdb_crypto::{KeyDigest, evidence::PoolSigner};
use rtdb_domain::names::{CellName, PoolName};
use rtdb_value::error::{Anomaly, Result};
use crate::{
    access::{Access, AccessVerb, Asked, RoleRights},
    acl::{AccessTarget, Coverage, DatabaseRole},
    authorization::{self, Authorized, DatabaseTarget, FootprintTarget, FreshUntil, MemberPageTarget},
    policy::{PolicyVersions, unavailable},
    rights::{Right, RightSet},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod floor;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod name;

/// A listener bounds each use and supplies evidence signing separately from role admission.
pub trait RoleLease: Send + Sync {
    fn observe(&self, now: WallTime, expires: WallTime, deadline: Tick) -> Result<(PolicyVersions, Tick)>;
    fn signer(&self) -> Option<Arc<PoolSigner>>;
    fn signer_installed(&self) -> Result<bool>;
}

#[derive(Clone)]
pub struct DatabaseSession {
    source: Arc<dyn RoleLease>,
    pool: PoolName,
    role: DatabaseRole,
    signed_token: Arc<[u8]>,
    token_digest: [u8; 32],
    fresh_until: Tick,
    proof_until: Tick,
}

/// Current authorization for one page.
#[derive(Debug)]
pub struct RoleObservation<'a> {
    session: &'a DatabaseSession,
    versions: PolicyVersions,
    fresh_until: FreshUntil,
}

impl RoleObservation<'_> {
    pub(crate) fn rights_on(&self, target: AccessTarget<'_>) -> RightSet {
        // A birth-gated right applies only at an exact birth's authorization, never to a target named here.
        self.session.role_rights().on(match target {
            _ if !self.session.coverage().admits(target) => Asked::Beyond,
            AccessTarget::Feed(_) | AccessTarget::FeedOf { .. } => Asked::Feed,
            AccessTarget::Pool | AccessTarget::Cell | AccessTarget::Database { .. } => Asked::Other,
        })
    }

    pub fn role_session(&self) -> &DatabaseSession { self.session }

    pub fn versions(&self) -> PolicyVersions { self.versions }

    pub fn fresh_until(&self) -> FreshUntil { self.fresh_until }
}

impl DatabaseSession {
    pub fn authenticated(
        source: Arc<dyn RoleLease>, pool: PoolName, role: DatabaseRole, signed_token: Arc<[u8]>,
        fresh_until: Tick, proof_until: Tick,
    ) -> Self {
        use sha2::{Digest, Sha256};
        let token_digest = Sha256::digest(&signed_token).into();
        Self { source, pool, role, signed_token, token_digest, fresh_until, proof_until }
    }

    pub(crate) fn source(&self) -> &Arc<dyn RoleLease> { &self.source }

    pub fn cell(&self) -> &CellName {
        &self.role.cell
    }

    /// The pool whose nodes admitted this role.
    pub fn pool(&self) -> &PoolName {
        &self.pool
    }

    pub fn subject_key(&self) -> KeyDigest {
        self.role.subject_key
    }

    pub fn coverage(&self) -> &Coverage {
        &self.role.coverage
    }

    /// The role's rights on a database, narrowed by its access. A birth-gated right is absent: it applies only at a
    /// birth that extends it ([`Self::rights_at_birth`]).
    pub fn rights(&self) -> RightSet {
        self.rights_at_birth(&rtdb_domain::tenant::KeyGrants::NONE)
    }

    /// Every right the role holds at some birth, birth-gated ones included: an actor check before the exact target's
    /// authorization ([`Self::rights_at_birth`]), never a grant.
    pub fn held_rights(&self) -> RightSet {
        self.role_rights().at_some_birth()
    }

    fn role_rights(&self) -> RoleRights {
        self.role.held(RightSet::only(Right::Erase).with(Right::Export))
    }

    /// The role's rights at a database birth with explicit `ceilings`, narrowed by its access: a birth-gated right
    /// applies only where the birth names this role's stable assigned key for it.
    pub fn rights_at_birth(&self, ceilings: &rtdb_domain::tenant::KeyGrants) -> RightSet {
        let extended = ceilings.rights_of(self.cell(), self.subject_key());
        self.role_rights().at_birth(extended.erase, extended.export)
    }

    pub fn label_coverage(&self) -> &crate::acl::LabelCoverage {
        match self.coverage() {
            Coverage::Database { labels, .. } => labels,
            Coverage::Cell | Coverage::KeyRanges { .. } => &crate::acl::LabelCoverage::All,
        }
    }

    pub fn reader_scope(&self) -> rtdb_domain::scope::ScopeFilter {
        self.label_coverage().reader_scope(self.rights())
    }

    /// The access field of an assigned role.
    pub fn access(&self) -> Option<Access> {
        self.role.access
    }

    /// Whether this role may order the lifecycle `verb` at all. Only an assigned role does, over the cell or over one
    /// database, and with another right than the retirement of pools. This does not say which database: the caller compares it
    /// with [`Self::covers_database`].
    pub fn admits_lifecycle(&self, verb: AccessVerb, now: WallTime) -> Result<bool> {
        self.check(now)?;
        Ok(self.orders_lifecycle(verb))
    }

    /// Whether the role orders the lifecycle `verb` over what it covers. This tells a caller what it holds. An order is judged by
    /// [`Self::admits_lifecycle`], which also asks whether the role still stands.
    pub fn orders_lifecycle(&self, verb: AccessVerb) -> bool {
        self.role.access.is_some_and(|access| access.admits_lifecycle(self.role.coverage.reach(), self.role.rights, verb))
    }

    /// A floor request needs its own signed act over this database, in addition to
    /// unrestricted row authority. The ordinary writer binding still authenticates
    /// its pool, audience and exact birth key against the serving attachment.
    pub fn admits_floor_request(&self, database: [u8; 16], now: WallTime) -> Result<bool> {
        use crate::rights::Right;
        let rights = self.rights();
        Ok(floor::raises_floor(
            self.admits_lifecycle(AccessVerb::RaiseFloor, now)?,
            self.may_cover_database(database),
            self.reader_scope() == rtdb_domain::scope::ScopeFilter::Unrestricted,
            rights.contains(Right::Read),
            rights.contains(Right::Write),
        ))
    }

    /// Whether this role holds the access of the lifecycle `verb`, over whatever it covers. This admits nothing alone.
    pub fn holds_lifecycle(&self, verb: AccessVerb) -> bool {
        self.role.access.is_some_and(|access| access.holds_lifecycle(self.role.rights, verb))
    }

    /// Whether the role covers the whole database `id` that was born with `birth_key`. The name of a database is never
    /// compared, since a later database can take it.
    pub fn covers_database(&self, id: [u8; 16], birth_key: &[u8]) -> bool {
        self.role.coverage.admits(AccessTarget::Database { id, birth_key, labels: &crate::acl::LabelCoverage::All })
    }

    /// The pools that this role covers.
    pub fn pool_ceiling(&self) -> &crate::acl::PoolCeiling { &self.role.pool_ceiling }

    /// Whether the role can cover the database `id` under some birth key. An id is never used again, so this is all that can
    /// be compared once disposal has deleted the birth record.
    pub fn may_cover_database(&self, id: [u8; 16]) -> bool {
        let covered = match &self.role.coverage {
            Coverage::Database { id: covered, .. } => Some(covered),
            Coverage::Cell | Coverage::KeyRanges { .. } => None,
        };
        covered.is_none_or(|value| *value == id)
    }

    /// Whether an order under this role may bind the new name `name`. Names belong to the whole cell, so a role over one
    /// database binds only names that begin with that database's id, and takes none that another tenant could want.
    pub fn binds_name(&self, name: &str) -> bool {
        let under = match &self.role.coverage {
            Coverage::Database { id, .. } => {
                Some(crate::access_step::is_name_under(uuid::Uuid::from_bytes(*id).simple().to_string().as_bytes(), name.as_bytes()))
            }
            Coverage::Cell | Coverage::KeyRanges { .. } => None,
        };
        name::binds(matches!(self.role.coverage, Coverage::Cell), under)
    }

    pub fn token_digest(&self) -> [u8; 32] {
        self.token_digest
    }

    /// Carries the signed evidence to a placement owner that must verify it independently.
    pub fn signed_token(&self) -> &[u8] { &self.signed_token }

    /// The pool signer of the roots this role was admitted under, while they are fresh and it is open here.
    pub fn pool_signer(&self) -> Option<Arc<PoolSigner>> {
        self.source.signer()
    }

    /// The signer to state an answer with. `None` while the pool has no signer at all, so that nobody could check a statement.
    /// Unavailable, to retry, while the pool has one that is not open here.
    pub fn stating_signer(&self) -> Result<Option<Arc<PoolSigner>>> {
        let has_signer = self.source.signer_installed()?;
        floor::stating(has_signer, self.pool_signer()).ok_or_else(unavailable)
    }

    pub fn expires_at(&self) -> WallTime {
        WallTime::from_micros(self.role.expires_at.0)
    }

    pub fn fresh_until(&self) -> Tick {
        self.fresh_until
    }

    pub fn check(&self, now: WallTime) -> Result<()> {
        self.observation(now).map(drop)
    }

    pub fn observation(&self, now: WallTime) -> Result<RoleObservation<'_>> {
        let (versions, until) = self.source.observe(now, self.expires_at(), self.proof_until)?;
        Ok(RoleObservation { session: self, versions, fresh_until: FreshUntil::new(until) })
    }

    pub fn rights_on(&self, target: AccessTarget<'_>, now: WallTime) -> Result<RightSet> {
        Ok(self.observation(now)?.rights_on(target))
    }

    /// Admits export of a complete source birth under the same signed assignment as the inherited-history effects.
    pub fn authorize_copy_export(
        &self, pool: &str, id: [u8; 16], birth_key: &[u8], ceilings: &rtdb_domain::tenant::KeyGrants,
        actor: rtdb_domain::tenant::PrincipalIdentity, now: WallTime,
    ) -> Result<Authorized<authorization::CopyExportTarget>> {
        use crate::{acl::LabelCoverage, rights::Right};

        let current = self.observation(now)?;
        if !self.access().is_some_and(Access::admits_copy_export) || self.label_coverage() != &LabelCoverage::All {
            return Err(invalid_grant());
        }
        let needed = RightSet::only(Right::Read).with(Right::ReadProtected).with(Right::Export);
        authorization::authorize(current, pool, id, birth_key, ceilings, needed)?
            .bind_copy_actor(actor, self.subject_key())
    }

    /// Admits the exact database birth, with its explicit `ceilings`, in its current logical pool under the verified
    /// role.
    pub fn authorize_database(
        &self, pool: &str, id: [u8; 16], birth_key: &[u8], ceilings: &rtdb_domain::tenant::KeyGrants,
        needed: RightSet, now: WallTime,
    ) -> Result<Authorized<DatabaseTarget>> {
        authorization::authorize(self.observation(now)?, pool, id, birth_key, ceilings, needed)
    }

    /// Admits one whole footprint of the exact birth in its current logical pool.
    pub fn authorize_footprint(
        &self, pool: &str, id: [u8; 16], birth_key: &[u8], now: WallTime,
    ) -> Result<Authorized<FootprintTarget>> {
        authorization::authorize_footprint(self.observation(now)?, pool, id, birth_key)
    }

    /// Rechecks the entire selection of a directory answer at one current root observation.
    pub fn authorize_directory_page(
        &self, cell: &str, page: authorization::DirectoryRead<'_>, now: WallTime,
    ) -> Result<Authorized<authorization::DirectoryPageTarget>> {
        authorization::authorize_directory_page(self.observation(now)?, cell, page)
    }

    /// Admits one page of family `member`'s answer under this role, observed current at `now`, once its caller has
    /// admitted the member under it.
    pub fn authorize_member_page(&self, member: [u8; 16], now: WallTime) -> Result<Authorized<MemberPageTarget>> {
        authorization::authorize_member_page(self.observation(now)?, member, now)
    }
}

impl std::fmt::Debug for DatabaseSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatabaseSession")
            .field("expires_at", &self.expires_at())
            .field("fresh_until", &self.fresh_until)
            .finish()
    }
}

pub(crate) fn invalid_grant() -> Anomaly {
    Anomaly::from_code(crate::errors::WORKLOAD_GRANT, "The database role does not admit this operation")
}

