use std::sync::Arc;

use subtle::ConstantTimeEq;

use rtdb_fold_persisted::custody_release::CustodyCarrierAuthority;
use rtdb_trust::capability::{Chain, Confirmation, RootSet, Target};

use rtdb_trust::trust_roots::{CapabilityAdmission, TrustRootFreshness};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_log::feed_key::{FeedInterval, MAX_FEED_INTERVALS}};
use rtdb_tx::transaction_api::workload::{Authority, FundedAppointmentScope, Point, bounded};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use rtdb_store::scope::StoreScope;
use crate::{Clock, Method, MethodRule, Principal, forbidden};

pub(super) const CLAIM: &str = "rtdb_workload_grant";
pub(super) const MAX_LIFETIME_MICROS: i64 = 300_000_000;
pub const CAPABILITY_CHAIN_HEADER: &str = "x-rtdb-capability-chain";
pub const MAX_CAPABILITY_CHAIN_HEADER_BYTES: usize = 7168;

#[derive(Clone, Debug)]
pub struct WorkloadGrantConfig {
    audience: String,
    client_id_prefix: String,
    assignment: Option<Point>,
    funded_appointment_client_prefix: Option<String>,
    feed_client_prefix: Option<String>,
}

impl WorkloadGrantConfig {
    pub fn new(audience: String, client_id_prefix: String) -> Result<Self> {
        if !valid_identity(&audience) || !valid_client_id_prefix(&client_id_prefix) {
            return Err(Anomaly::incorrect(
                "rtdb.auth/workload-grant-config",
                "Workload grants require a bounded audience and a nonempty client ID prefix",
            ));
        }
        Ok(Self {
            audience,
            client_id_prefix,
            assignment: None,
            funded_appointment_client_prefix: None,
            feed_client_prefix: None,
        })
    }

    pub fn with_assignment(mut self, point: Point) -> Self {
        self.assignment = Some(point);
        self
    }

    pub fn assignment(&self) -> Option<&Point> { self.assignment.as_ref() }

    pub fn with_funded_appointment_client_prefix(mut self, prefix: String) -> Result<Self> {
        if self.assignment.is_none() || !valid_client_id_prefix(&prefix)
            || !prefix.starts_with(self.client_id_prefix.as_str()) || prefix == self.client_id_prefix
        {
            return Err(Anomaly::incorrect("rtdb.auth/workload-grant-config",
                "Funded appointments require a dedicated client ID sub-prefix of the assignment issuer"));
        }
        self.funded_appointment_client_prefix = Some(prefix);
        Ok(self)
    }

    pub(crate) fn funded_appointment_client(&self, client_id: &str) -> bool {
        self.funded_appointment_client_prefix.as_deref().is_some_and(|prefix| client_id.starts_with(prefix))
    }

    pub fn with_feed_client_prefix(mut self, prefix: String) -> Result<Self> {
        if self.assignment.is_none() || !valid_client_id_prefix(&prefix)
            || !prefix.starts_with(self.client_id_prefix.as_str()) || prefix == self.client_id_prefix
            || self.funded_appointment_client_prefix.as_ref().is_some_and(|other| other.starts_with(&prefix) || prefix.starts_with(other))
        {
            return Err(Anomaly::incorrect("rtdb.auth/workload-grant-config", "Feed grants require a dedicated cell client ID sub-prefix"));
        }
        self.feed_client_prefix = Some(prefix);
        Ok(self)
    }

    pub(crate) fn feed_client(&self, client_id: &str) -> bool {
        self.feed_client_prefix.as_deref().is_some_and(|prefix| client_id.starts_with(prefix))
    }

    pub fn validate_rules(&self, rules: &[MethodRule]) -> Result<()> {
        if self.assignment.is_some()
            && (rules.is_empty() || rules.iter().any(|rule| rule.method != Method::ClientCredentials))
        {
            return Err(Anomaly::incorrect("rtdb.auth/workload-grant-config",
                "Managed assignment requires a dedicated client-credentials authentication profile"));
        }
        Ok(())
    }

    pub fn audience(&self) -> &str {
        &self.audience
    }
    pub fn client_id_prefix(&self) -> &str {
        &self.client_id_prefix
    }
}

pub(super) fn valid_client_id_prefix(prefix: &str) -> bool {
    (1..=128).contains(&prefix.len())
        && prefix.bytes().all(|byte| byte.is_ascii_graphic() && byte != b':')
}

#[derive(Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum WorkloadOperation {
    CreateDeployment,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum OriginalCustodyOperation {
    Release,
    Dispose,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OriginalCustodyControl {
    operation: OriginalCustodyOperation,
    authority: CustodyCarrierAuthority,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Claim<'a> {
    version: u32,
    audience: &'a str,
    #[serde(default)]
    database: &'a str,
    #[serde(default)]
    database_id: [u8; 16],
    grant_id: [u8; 16],
    expires_at_micros: i64,
    operations: Option<[WorkloadOperation; 1]>,
    authority: Option<Authority>,
    original_custody: Option<OriginalCustodyControl>,
    store_fence: Option<StoreFence>,
    store_provisioning: Option<StoreProvisioning>,
    placement_fence: Option<PlacementFence>,
    scope: Option<GrantScope>,
    cnf: Option<Confirmation>,
    capability_chain: Option<Chain>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "role", rename_all = "kebab-case", deny_unknown_fields)]
pub enum PlacementFence {
    Close { epoch: u64 },
    Claim { epoch: u64, assignment: [u8; 16] },
    Handoff { operation: [u8; 16], predecessor: Option<[u8; 16]>, successor: Option<[u8; 16]> },
}

impl PlacementFence {
    fn valid(self) -> bool {
        match self {
            Self::Close { epoch } => epoch > 0,
            Self::Claim { epoch, assignment } => epoch > 0 && assignment != [0; 16],
            Self::Handoff { operation, predecessor, successor } => operation != [0; 16]
                && predecessor != Some([0; 16])
                && predecessor != Some(operation)
                && successor != Some([0; 16]),
        }
    }
}

/// Bijection's managed placement fence (grant version 6): `rtdb.store.v1`
/// calls on the database, for closing its writer row at one placement epoch,
/// confined to the scope's keys (the writer row and the controls its close
/// reads). Bijection owns the epoch's meaning; RTDB admits each store call
/// only inside the scope.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "role", rename_all = "kebab-case", deny_unknown_fields)]
pub enum StoreFence {
    FencePlacement { epoch: u64, scope: StoreScope },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "role", rename_all = "kebab-case", deny_unknown_fields)]
enum StoreProvisioning {
    InstallDeclarations { database_id: [u8; 16], writer_epoch: u64, scope: StoreScope },
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum GrantScope { Serving(ServingClaim), Feed(FeedClaim) }

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FeedClaim {
    audience: String,
    cell: String,
    pool: String,
    ops: [FeedOperation; 1],
    intervals: Vec<FeedInterval>,
    expiry: i64,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum FeedOperation { Feed }

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ServingClaim {
    audience: String,
    pool: String,
    database_id: [u8; 16],
    writer_epoch: u64,
    ops: Vec<ServingOperation>,
    expiry: i64,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
enum ServingOperation { Read, Submit }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServingGrantRoute { AdapterRead, AdapterChanges, AdapterSubmit, StoreRead, StoreAppend }

impl ServingGrantRoute {
    fn operation(self) -> ServingOperation {
        match self {
            Self::AdapterRead | Self::AdapterChanges | Self::StoreRead => ServingOperation::Read,
            Self::AdapterSubmit | Self::StoreAppend => ServingOperation::Submit,
        }
    }

    fn provisioning(self) -> bool { matches!(self, Self::StoreRead | Self::StoreAppend) }
}

#[derive(Debug)]
pub struct CurrentWorkloadScope {
    pub pool: String,
    pub database_id: [u8; 16],
    pub writer_epoch: u64,
    pub feed_key: Vec<u8>,
}

/// Reads the serving coordinates even when the database has no local attachment.
#[async_trait::async_trait]
pub trait WorkloadScopeLookup: std::fmt::Debug + Send + Sync {
    async fn current(&self, principal: &Principal, database: &str, database_id: [u8; 16]) -> Result<CurrentWorkloadScope>;

    async fn current_named(&self, _principal: &Principal, _database: &str) -> Result<CurrentWorkloadScope> {
        Err(invalid_grant())
    }

    async fn capability_roots(&self, _cell: &str, _pool: &str, _version: u64) -> Result<Arc<TrustRootFreshness>> {
        Err(invalid_grant())
    }
}

#[derive(Debug)]
pub struct ServingAdmission {
    pool: Arc<str>,
    database_id: [u8; 16],
    writer_epoch: u64,
    expires_at: Timestamp,
    declarations: Option<Arc<StoreScope>>,
    capability: CapabilityAdmission,
}

impl ServingAdmission {
    pub fn pool(&self) -> &str { &self.pool }
    pub fn writer_epoch(&self) -> u64 { self.writer_epoch }
    pub fn expires_at(&self) -> Timestamp { self.expires_at }
    pub fn declaration_keys(&self) -> Option<&StoreScope> { self.declarations.as_deref() }

    pub fn check(&self, database_id: [u8; 16], now: Timestamp) -> Result<()> {
        if self.database_id != database_id || now >= self.expires_at {
            return Err(invalid_grant());
        }
        self.capability.check(now)
    }
}

struct ServingGrant {
    pool: Arc<str>,
    writer_epoch: u64,
    ops: Vec<ServingOperation>,
    declarations: Option<Arc<StoreScope>>,
}

pub struct VerifiedWorkloadGrant {
    database: String,
    database_id: [u8; 16],
    permission: Permission,
    receipt_namespace: [u8; 32],
    expires_at: Timestamp,
    client_certificate: Option<[u8; 32]>,
    capability_chain: Option<Chain>,
}

enum Permission {
    Direct,
    Footprint,
    Feed(Box<FeedClaim>),
    Create(WorkloadOperation),
    Assignment { authority: Box<Authority>, point: Point },
    OriginalCustody(OriginalCustodyControl),
    FundedAppointment { scope: Box<FundedAppointmentScope>, point: Point },
    Store(Box<StoreFence>),
    Serving(Box<ServingGrant>),
    PlacementFence(PlacementFence),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GrantKind {
    Direct,
    Footprint,
    Feed,
    Create,
    Assignment,
    RootReader,
    CustodyReader,
    OriginalCustody,
    FundedAppointment,
    Store,
    Serving,
    Provisioning,
    PlacementFence(PlacementFence),
}

pub struct FundedAppointment<'a> {
    pub point: &'a Point,
    pub scope: &'a FundedAppointmentScope,
    pub namespace: [u8; 32],
    pub expires_at: Timestamp,
}

impl VerifiedWorkloadGrant {
    pub(super) fn from_capability_chain(raw: &[u8], presented: Option<[u8; 32]>, now: Timestamp) -> Result<Self> {
        if raw.len() > MAX_CAPABILITY_CHAIN_HEADER_BYTES { return Err(invalid_grant()); }
        let chain: Chain = serde_json::from_slice(raw).map_err(|_| invalid_grant())?;
        if !chain.valid() { return Err(invalid_grant()); }
        let leaf = chain.links.last().filter(|leaf| leaf.delegate.is_none()).ok_or_else(invalid_grant)?;
        let expires_at = Timestamp(leaf.expires_at_micros);
        if !expires_at.0.checked_sub(now.0).is_some_and(|remaining| (1..=MAX_LIFETIME_MICROS).contains(&remaining)) {
            return Err(invalid_grant());
        }
        let certificate = leaf.cnf.as_ref().and_then(Confirmation::certificate).ok_or_else(invalid_grant)?;
        let mut hash = Sha256::new();
        hash.update(b"rtdb.v1/direct-capability\0");
        hash.update(chain.signing_bytes(chain.links.len() - 1).ok_or_else(invalid_grant)?);
        let grant = Self {
            database: String::new(),
            database_id: [0; 16],
            permission: if matches!(leaf.scope, rtdb_trust::capability::Scope::Footprint { .. }) {
                Permission::Footprint
            } else {
                Permission::Direct
            },
            receipt_namespace: hash.finalize().into(),
            expires_at,
            client_certificate: Some(certificate),
            capability_chain: Some(chain),
        };
        grant.check_client_certificate(presented)?;
        Ok(grant)
    }

    pub(super) fn from_userinfo(
        raw: &serde_json::Value,
        issuer: &str,
        config: &WorkloadGrantConfig,
        subject: &str,
        token_expiry: Timestamp,
        now: Timestamp,
    ) -> Result<Self> {
        let claim = Claim::deserialize(raw).map_err(|_| invalid_grant())?;
        let lifetime = claim.expires_at_micros.checked_sub(now.0);
        let audience = config.audience();
        let feed = matches!(&claim.scope, Some(GrantScope::Feed(_)));
        if claim.audience != audience
            || !valid_identity(subject)
            || (!feed && (!valid_identity(claim.database) || claim.database == "*" || claim.database_id == [0; 16]))
            || claim.grant_id == [0; 16]
            || !lifetime.is_some_and(|micros| (1..=MAX_LIFETIME_MICROS).contains(&micros))
            || token_expiry <= now
        {
            return Err(invalid_grant());
        }
        let client_certificate = match (claim.version, claim.cnf, &claim.capability_chain) {
            (8, Some(confirmation), Some(chain)) if chain.valid() =>
                Some(confirmation.certificate().ok_or_else(invalid_grant)?),
            (8, _, _) => return Err(invalid_grant()),
            (_, None, None) if claim_field_absent(raw, "capability_chain") => None,
            _ => return Err(invalid_grant()),
        };
        let store_grant_fields = ["operations", "authority", "original_custody"];
        let permission = if claim.version == 8 && !claim_field_absent(raw, "scope") {
            match claim.scope.ok_or_else(invalid_grant)? {
            GrantScope::Feed(scope) => {
                if config.feed_client_prefix.is_none()
                    || !["database", "database_id", "store_provisioning", "store_fence", "placement_fence"]
                        .iter().chain(store_grant_fields.iter()).all(|field| claim_field_absent(raw, field))
                    || scope.audience != audience || !valid_identity(&scope.cell) || scope.cell == "*"
                    || !valid_identity(&scope.pool) || scope.pool == "*" || scope.expiry != claim.expires_at_micros
                    || !matches!(scope.ops, [FeedOperation::Feed])
                    || !(1..=MAX_FEED_INTERVALS).contains(&scope.intervals.len())
                    || !scope.intervals.iter().all(FeedInterval::valid)
                {
                    return Err(invalid_grant());
                }
                Permission::Feed(Box::new(scope))
            }
            GrantScope::Serving(scope) => {
            if config.assignment().is_none()
                || !store_grant_fields.iter().chain(["store_fence", "placement_fence"].iter())
                    .all(|field| claim_field_absent(raw, field))
                || scope.audience != audience || !valid_identity(&scope.pool) || scope.pool == "*"
                || scope.database_id != claim.database_id || scope.writer_epoch == 0
                || scope.expiry != claim.expires_at_micros
                || !matches!(scope.ops.as_slice(), [_] | [ServingOperation::Read, ServingOperation::Submit]
                    | [ServingOperation::Submit, ServingOperation::Read])
            {
                return Err(invalid_grant());
            }
            let declarations = match claim.store_provisioning {
                Some(StoreProvisioning::InstallDeclarations { database_id, writer_epoch, scope: keys })
                    if database_id == scope.database_id && writer_epoch == scope.writer_epoch && keys.valid() => Some(Arc::new(keys)),
                None if claim_field_absent(raw, "store_provisioning") => None,
                _ => return Err(invalid_grant()),
            };
            Permission::Serving(Box::new(ServingGrant {
                pool: scope.pool.into(), writer_epoch: scope.writer_epoch, ops: scope.ops, declarations,
            }))
            }
            }
        } else if !claim_field_absent(raw, "scope") || !claim_field_absent(raw, "store_provisioning") {
            return Err(invalid_grant());
        } else if claim.version == 8 {
            let fence = claim.placement_fence.filter(|fence| fence.valid()).ok_or_else(invalid_grant)?;
            if config.assignment().is_none()
                || !store_grant_fields.iter().chain(["store_fence"].iter())
                    .all(|field| claim_field_absent(raw, field))
            {
                return Err(invalid_grant());
            }
            Permission::PlacementFence(fence)
        } else if !claim_field_absent(raw, "placement_fence") {
            return Err(invalid_grant());
        } else if claim.version == 6 {
            let Some(StoreFence::FencePlacement { epoch, scope }) = claim.store_fence else { return Err(invalid_grant()) };
            if config.assignment().is_none() || epoch == 0 || !scope.valid()
                || !store_grant_fields.iter().all(|field| claim_field_absent(raw, field))
            {
                return Err(invalid_grant());
            }
            Permission::Store(Box::new(StoreFence::FencePlacement { epoch, scope }))
        } else if !claim_field_absent(raw, "store_fence") {
            return Err(invalid_grant());
        } else {
            match (claim.version, claim.operations, claim.authority, claim.original_custody, config.assignment()) {
            (1, Some([operation]), None, None, _) if claim_field_absent(raw, "authority")
                && claim_field_absent(raw, "original_custody") => Permission::Create(operation),
            (2, None, Some(Authority::FundedAppointment(scope)), None, Some(point))
                if config.funded_appointment_client_prefix.is_some()
                    && claim_field_absent(raw, "operations") && claim_field_absent(raw, "original_custody")
                    && point.table != scope.receipt.table
                    && Authority::FundedAppointment(scope.clone()).valid(claim.database_id) =>
                Permission::FundedAppointment { scope: Box::new(scope), point: point.clone() },
            (2, None, Some(authority), None, Some(point)) if claim_field_absent(raw, "operations")
                && claim_field_absent(raw, "original_custody") && authority.valid(claim.database_id)
                && !matches!(authority, Authority::FundedAppointment(_)) =>
                Permission::Assignment { authority: Box::new(authority), point: point.clone() },
            (3, None, None, Some(control), Some(_)) if claim_field_absent(raw, "operations")
                && claim_field_absent(raw, "authority") && control.authority.database_id == claim.database_id
                && control.authority.installation != [0; 16] && control.authority.source_history != [0; 32]
                && control.authority.registry != [0; 32] && control.authority.original_writer != [0; 32] =>
                Permission::OriginalCustody(control),
            _ => return Err(invalid_grant()),
            }
        };
        let mut hash = Sha256::new();
        hash.update(b"rtdb.v1/workload-receipt\0");
        hash.update(claim.database_id);
        hash.update(claim.grant_id);
        for identity in [issuer, audience, subject, claim.database] {
            hash.update((identity.len() as u64).to_be_bytes());
            hash.update(identity.as_bytes());
        }
        if let Permission::FundedAppointment { scope, point } = &permission {
            hash.update(b"rtdb.v1/managed-funded-appointment\0");
            hash.update(serde_json::to_vec(&(scope, point)).map_err(|_| invalid_grant())?);
        }
        Ok(Self {
            database: claim.database.into(),
            database_id: claim.database_id,
            permission,
            receipt_namespace: hash.finalize().into(),
            expires_at: Timestamp(claim.expires_at_micros).min(token_expiry),
            client_certificate,
            capability_chain: claim.capability_chain,
        })
    }

    pub fn check_client_certificate(&self, presented: Option<[u8; 32]>) -> Result<()> {
        if let Some(expected) = self.client_certificate
            && !presented.is_some_and(|presented| bool::from(expected.ct_eq(&presented)))
        {
            return Err(invalid_grant());
        }
        Ok(())
    }

    pub fn client_certificate(&self) -> Option<[u8; 32]> { self.client_certificate }

    pub async fn admit_capability(
        &self, lookup: &dyn WorkloadScopeLookup, pool: &str, target: Target<'_>, clock: &dyn Clock,
    ) -> Result<CapabilityAdmission> {
        let chain = self.capability_chain.as_ref().filter(|chain| chain.pool == pool).ok_or_else(invalid_grant)?;
        let certificate = self.client_certificate.ok_or_else(invalid_grant)?;
        let roots = lookup.capability_roots(&chain.cell, pool, chain.root_version).await?;
        let now = clock.now();
        self.revalidate(now)?;
        roots.admit(chain, target, certificate, now)
    }

    pub fn footprint_root(&self, cell: &str) -> Option<(&str, &str, u64)> {
        let chain = self.capability_chain.as_ref().filter(|chain| chain.cell == cell)?;
        matches!(self.permission, Permission::Footprint)
            .then_some((chain.pool.as_str(), chain.root_id.as_str(), chain.root_version))
    }

    pub fn admit_footprint(
        &self, roots: &Arc<TrustRootFreshness>, cell: &str, pool: &str, target: Target<'_>, now: Timestamp,
    ) -> Result<CapabilityAdmission> {
        if !matches!(target, Target::Footprint(..)) || self.footprint_root(cell).is_none_or(|(own, _, _)| own != pool) {
            return Err(invalid_grant());
        }
        let chain = self.capability_chain.as_ref().ok_or_else(invalid_grant)?;
        let certificate = self.client_certificate.ok_or_else(invalid_grant)?;
        self.revalidate(now)?;
        roots.admit(chain, target, certificate, now)
    }

    pub(super) fn read_grant_roots(
        &self, cache: &Arc<TrustRootFreshness>, cell: &str, pool: &str, now: Timestamp,
    ) -> Result<Arc<RootSet>> {
        let chain = self.capability_chain.as_ref().filter(|chain| chain.cell == cell && chain.pool == pool).ok_or_else(invalid_grant)?;
        let certificate = self.client_certificate.ok_or_else(invalid_grant)?;
        self.revalidate(now)?;
        cache.admit(chain, Target::GrantRoots, certificate, now)?.observed_roots(now)
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    pub(super) fn check_database_id(&self, database_id: [u8; 16]) -> Result<()> {
        if self.database_id == database_id { Ok(()) } else { Err(invalid_grant()) }
    }

    pub fn kind(&self) -> GrantKind {
        match &self.permission {
            Permission::Direct => GrantKind::Direct,
            Permission::Footprint => GrantKind::Footprint,
            Permission::Feed(_) => GrantKind::Feed,
            Permission::Create(_) => GrantKind::Create,
            Permission::Assignment { authority, .. } => match authority.as_ref() {
                Authority::ReadRoot { .. } => GrantKind::RootReader,
                Authority::ReadCustody { .. } => GrantKind::CustodyReader,
                _ => GrantKind::Assignment,
            },
            Permission::OriginalCustody(_) => GrantKind::OriginalCustody,
            Permission::FundedAppointment { .. } => GrantKind::FundedAppointment,
            Permission::Store(_) => GrantKind::Store,
            Permission::Serving(grant) if grant.declarations.is_some() => GrantKind::Provisioning,
            Permission::Serving(_) => GrantKind::Serving,
            Permission::PlacementFence(fence) => GrantKind::PlacementFence(*fence),
        }
    }

    pub(super) fn admit_route(&self, verb: super::Verb, database: Option<&str>) -> Result<()> {
        let kind = self.kind();
        if kind.allows(verb) && (matches!(kind, GrantKind::Direct | GrantKind::Footprint) || database.is_none_or(|name| name == self.database))
        {
            return Ok(());
        }
        Err(invalid_grant())
    }

    pub fn admit_placement_fence(
        &self, database: &str, database_id: [u8; 16], requested: PlacementFence, now: Timestamp,
    ) -> Result<()> {
        if !matches!(self.permission, Permission::PlacementFence(fence) if fence == requested)
            || self.database != database || self.database_id != database_id
        {
            return Err(invalid_grant());
        }
        self.revalidate(now)
    }

    pub fn serving_pool(&self) -> Option<&str> {
        match &self.permission {
            Permission::Serving(grant) => Some(grant.pool.as_ref()),
            _ => None,
        }
    }

    pub fn admits_scope_confirmation(&self, database_id: &[u8], pool: &str) -> bool {
        matches!(&self.permission, Permission::Serving(grant) if database_id == self.database_id && pool == grant.pool.as_ref())
    }

    pub async fn admit_serving(
        principal: &Principal, lookup: Option<&dyn WorkloadScopeLookup>,
        database: &str, writer_epoch: u64, route: ServingGrantRoute, clock: &dyn Clock,
    ) -> Result<ServingAdmission> {
        let grant = principal.workload_grant().ok_or_else(invalid_grant)?;
        let lookup = lookup.ok_or_else(invalid_grant)?;
        grant.revalidate(clock.now())?;
        let (current, declarations) = match &grant.permission {
            Permission::Serving(scope) if grant.database == database && writer_epoch == scope.writer_epoch
                && scope.declarations.is_some() == route.provisioning() && scope.ops.contains(&route.operation()) => {
                let current = lookup.current(principal, database, grant.database_id).await?;
                if current.pool.as_str() != scope.pool.as_ref() { return Err(invalid_grant()); }
                (current, scope.declarations.clone())
            }
            Permission::Direct if !route.provisioning() => (lookup.current_named(principal, database).await?, None),
            _ => return Err(invalid_grant()),
        };
        if writer_epoch == 0 || current.writer_epoch != writer_epoch {
            return Err(invalid_grant());
        }
        let capability = grant.admit_capability(lookup, &current.pool, Target::Database(current.database_id, &current.feed_key), clock).await?;
        let admitted = ServingAdmission {
            pool: current.pool.into(), database_id: current.database_id, writer_epoch,
            expires_at: grant.expires_at.min(capability.expires_at()), declarations, capability,
        };
        admitted.check(current.database_id, clock.now())?;
        Ok(admitted)
    }

    pub fn admit_feed(&self, cell: &str, pool: &str, requested: &[FeedInterval], now: Timestamp) -> Result<()> {
        if requested.is_empty() { return Err(invalid_grant()); }
        match &self.permission {
            Permission::Feed(scope) if scope.cell == cell && scope.pool == pool
                && requested.iter().all(|range| scope.intervals.iter().any(|grant| grant.covers(range))) => {}
            Permission::Direct if self.capability_chain.as_ref().is_some_and(|chain| chain.cell == cell && chain.pool == pool) => {}
            _ => return Err(invalid_grant()),
        }
        self.revalidate(now)
    }

    pub fn admit_feed_change(&self, key: &[u8], now: Timestamp) -> Result<()> {
        match &self.permission {
            Permission::Feed(scope) if scope.intervals.iter().any(|grant| grant.contains(key)) => {}
            Permission::Direct => {}
            _ => return Err(invalid_grant()),
        }
        self.revalidate(now)
    }

    pub fn admit_store(&self, database: &str, database_id: [u8; 16], now: Timestamp) -> Result<&StoreScope> {
        let Permission::Store(grant) = &self.permission else { return Err(invalid_grant()) };
        if self.database != database || self.database_id != database_id {
            return Err(invalid_grant());
        }
        self.revalidate(now)?;
        let StoreFence::FencePlacement { scope, .. } = grant.as_ref();
        Ok(scope)
    }

    pub fn funded_appointment(&self, database: &str, database_id: [u8; 16], now: Timestamp) -> Result<FundedAppointment<'_>> {
        self.revalidate(now)?;
        match &self.permission {
            Permission::FundedAppointment { scope, point } if self.database == database && self.database_id == database_id =>
                Ok(FundedAppointment { point, scope, namespace: self.receipt_namespace, expires_at: self.expires_at }),
            _ => Err(invalid_grant()),
        }
    }

    pub fn admit_original_custody(
        &self, database: &str, authority: CustodyCarrierAuthority, operation: OriginalCustodyOperation,
        now: Timestamp,
    ) -> Result<Timestamp> {
        if self.database != database || self.database_id != authority.database_id
            || !matches!(&self.permission, Permission::OriginalCustody(control)
                if control.operation == operation && control.authority == authority)
        {
            return Err(invalid_grant());
        }
        self.revalidate(now)?;
        Ok(self.expires_at)
    }

    pub fn receipt_namespace(&self) -> [u8; 32] {
        self.receipt_namespace
    }

    pub fn admit(
        &self,
        operation: WorkloadOperation,
        database: &str,
        database_id: [u8; 16],
        now: Timestamp,
    ) -> Result<()> {
        if !matches!(self.permission, Permission::Create(granted) if granted == operation)
            || self.database != database
            || self.database_id != database_id
        {
            return Err(invalid_grant());
        }
        self.revalidate(now)
    }

    pub fn assignment(&self, database: &str, database_id: [u8; 16], now: Timestamp)
        -> Result<(&Authority, &Point, Timestamp)>
    {
        if self.database != database || self.database_id != database_id {
            return Err(invalid_grant());
        }
        self.revalidate(now)?;
        match &self.permission {
            Permission::Assignment { authority, point } => Ok((authority, point, self.expires_at)),
            _ => Err(invalid_grant()),
        }
    }

    pub(super) fn revalidate(&self, now: Timestamp) -> Result<()> {
        if now >= self.expires_at {
            return Err(invalid_grant());
        }
        Ok(())
    }

    pub(super) fn memory_bytes(&self) -> usize {
        self.database.capacity() + self.capability_chain.as_ref().map_or(0, |chain| chain.links.len() * 8192) + match &self.permission {
            Permission::Direct | Permission::Footprint | Permission::Create(_) | Permission::OriginalCustody(_) | Permission::PlacementFence(_) => 0,
            Permission::Feed(scope) => scope.cell.capacity() + scope.pool.capacity() + scope.audience.capacity()
                + scope.intervals.iter().map(|range| range.start.capacity() + range.end.as_ref().map_or(0, Vec::capacity)).sum::<usize>(),
            Permission::Store(grant) => {
                let StoreFence::FencePlacement { scope, .. } = grant.as_ref();
                scope.memory_bytes()
            }
            Permission::Serving(grant) => grant.pool.len() + grant.ops.capacity()
                + grant.declarations.as_deref().map_or(0, StoreScope::memory_bytes),
            Permission::Assignment { .. } | Permission::FundedAppointment { .. } => 8192,
        }
    }
}

fn valid_identity(value: &str) -> bool { bounded(value) }

fn claim_field_absent(raw: &serde_json::Value, key: &str) -> bool { raw.get(key).is_none() }

pub(super) fn invalid_grant() -> Anomaly {
    forbidden(
        "rtdb.auth/workload-grant",
        "The credential cannot be admitted for managed workload access",
    )
}

#[cfg(test)]
mod tests {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use rtdb_tx::transaction_api::workload::{Applied, Fence, Writer, Placement};
    use rtdb_value::coord::Cut as Basis;
    use serde_json::json;

    use super::*;

    fn due_chain(cell: &str, pool: &str, database_id: [u8; 16]) -> Chain {
        rtdb_trust::capability::PoolSigner::new(1, &[5; 32])
            .issue(cell, pool, database_id, [7; 32], Timestamp(0)).unwrap()
    }

    #[test]
    fn feed_grants_admit_only_enrolled_cell_intervals_and_unexpired_changes() {
        let config = WorkloadGrantConfig::new("assignment".into(), "assignment-".into()).unwrap()
            .with_assignment(Point::new("public.authority", "feed".into(), Timestamp(0)).unwrap());
        let claim = serde_json::json!({
            "version": 8, "audience": "assignment", "grant_id": ([7u8; 16].to_vec()), "expires_at_micros": 10,
            "cnf": { "x5t#S256": URL_SAFE_NO_PAD.encode([7; 32]) },
            "capability_chain": due_chain("c", "p", [1; 16]),
            "scope": { "audience": "assignment", "cell": "c", "pool": "p", "ops": ["feed"], "expiry": 10,
                "intervals": [{ "start": [1], "end": [3] }] },
        });
        let verify = |config: &WorkloadGrantConfig| VerifiedWorkloadGrant::from_userinfo(
            &claim, "issuer", config, "subject", Timestamp(12), Timestamp(0),
        );
        assert!(verify(&config).is_err());
        let config = config.with_feed_client_prefix("assignment-feed-".into()).unwrap();
        assert!(config.feed_client("assignment-feed-custody"));
        assert!(!config.feed_client("assignment-tenant"));
        let grant = verify(&config).unwrap();
        let wanted = FeedInterval { start: vec![2], end: Some(vec![3]) };
        let wider = FeedInterval { start: vec![1], end: None };
        assert!(grant.admit_feed("c", "p", std::slice::from_ref(&wanted), Timestamp(1)).is_ok());
        assert!(grant.admit_feed("other", "p", &[wanted], Timestamp(1)).is_err());
        assert!(grant.admit_feed("c", "p", &[wider], Timestamp(1)).is_err());
        assert!(grant.admit_feed_change(&[2], Timestamp(1)).is_ok());
        assert!(grant.admit_feed_change(&[3], Timestamp(1)).is_err());
        assert!(grant.admit_feed_change(&[2], Timestamp(10)).is_err());
    }

    #[test]
    fn funded_appointment_v2_requires_enrollment_and_preserves_the_exact_scope_on_renewal() {
        let database_id = [1; 16];
        let point = Point::new("public.writer", "authority".into(), Timestamp(0)).unwrap();
        let assignment = WorkloadGrantConfig::new("assignment".into(), "assignment-".into())
            .unwrap().with_assignment(point);
        let enrolled = assignment.clone().with_funded_appointment_client_prefix("assignment-funded-".into()).unwrap();
        assert!(enrolled.funded_appointment_client("assignment-funded-booking"));
        assert!(!enrolled.funded_appointment_client("assignment-writer"));
        let applied = |namespace, position| Applied {
            namespace, key: vec![position as u8; 16], basis: Basis::new(database_id, position).to_bytes(),
            system_time_micros: position as i64,
        };
        let scope = FundedAppointmentScope {
            fence: Fence { applied: applied([2; 32], 1), placement: Placement { epoch: 1,
                assignment: Some(Writer { assignment_id: [3; 16], db_writer: "writer".into() }),
            } },
            writer: applied([4; 32], 2), key: [5; 32],
            receipt: Point::new("public.receipts", "receipt".into(), Timestamp(0)).unwrap(),
            intent_sha256: [6; 32], funding_policy_sha256: [7; 32],
        };
        let authority = json!(Authority::FundedAppointment(scope));
        assert_eq!(authority["role"], "funded-appointment");
        let raw = |expires_at_micros| json!({
            "version": 2, "audience": "assignment", "database": "exact", "database_id": database_id,
            "grant_id": ([8; 16]), "expires_at_micros": expires_at_micros, "authority": authority,
        });
        let verify = |raw: &serde_json::Value, config: &WorkloadGrantConfig| VerifiedWorkloadGrant::from_userinfo(
            raw, "https://assignment.example.invalid/", config, "funded", Timestamp(100), Timestamp(0),
        );
        assert!(verify(&raw(80), &assignment).is_err());
        let first = verify(&raw(80), &enrolled).unwrap();
        let renewed = verify(&raw(90), &enrolled).unwrap();
        assert_eq!(first.receipt_namespace(), renewed.receipt_namespace());
        assert!(first.assignment("exact", database_id, Timestamp(0)).is_err());
        assert!(first.funded_appointment("other", database_id, Timestamp(0)).is_err());
        assert!(first.funded_appointment("exact", [9; 16], Timestamp(0)).is_err());
        assert!(first.funded_appointment("exact", database_id, Timestamp(80)).is_err());
        let context = first.funded_appointment("exact", database_id, Timestamp(0)).unwrap();
        assert_eq!(context.scope.key.as_slice(), &[5; 32]);
        let mut changed = raw(90);
        changed["authority"]["writer"]["namespace"] = json!(([9; 32]));
        assert_ne!(first.receipt_namespace(), verify(&changed, &enrolled).unwrap().receipt_namespace());
    }

    #[test]
    fn placement_fence_grants_admit_only_the_named_close_or_assignment_claim() {
        let database_id = [1; 16];
        let assignment = [3; 16];
        let epoch = 2;
        let identity = WorkloadGrantConfig::new("assignment".into(), "assignment-".into()).unwrap();
        let issuer = identity.clone().with_assignment(
            Point::new("public.writer", "authority".into(), Timestamp(0)).unwrap(),
        );
        let verify = |raw: &serde_json::Value, config: &WorkloadGrantConfig| VerifiedWorkloadGrant::from_userinfo(
            raw, "https://assignment.example.invalid/", config, "controller", Timestamp(100), Timestamp(0),
        );
        let mut raw = json!({
            "version": 8, "audience": "assignment", "database": "exact",
            "cnf": { "x5t#S256": URL_SAFE_NO_PAD.encode([7; 32]) }, "database_id": database_id,
            "grant_id": ([2; 16]), "expires_at_micros": 80,
            "capability_chain": due_chain("cell", "pool", database_id),
            "placement_fence": { "role": "claim", "epoch": epoch, "assignment": assignment }
        });
        let claim = PlacementFence::Claim { epoch, assignment };
        let close = PlacementFence::Close { epoch };
        let grant = verify(&raw, &issuer).unwrap();
        assert!(matches!(grant.kind(), GrantKind::PlacementFence(_)));
        assert!(grant.admit_store("exact", database_id, Timestamp(0)).is_err());
        assert!(grant.admit_placement_fence("exact", database_id, claim, Timestamp(0)).is_ok());
        assert!(grant.admit_placement_fence("exact", database_id, close, Timestamp(0)).is_err());
        assert!(grant.admit_placement_fence("other", database_id, claim, Timestamp(0)).is_err());
        assert!(grant.admit_placement_fence("exact", [8; 16], claim, Timestamp(0)).is_err());
        assert!(grant.admit_placement_fence("exact", database_id, claim, Timestamp(80)).is_err());
        assert!(grant.admit_placement_fence("exact", database_id, PlacementFence::Claim { epoch, assignment: [9; 16] }, Timestamp(0)).is_err());
        assert!(verify(&raw, &identity).is_err());

        raw["placement_fence"] = json!({ "role": "close", "epoch": epoch });
        let grant = verify(&raw, &issuer).unwrap();
        assert!(grant.admit_placement_fence("exact", database_id, close, Timestamp(0)).is_ok());
        assert!(grant.admit_placement_fence("exact", database_id, claim, Timestamp(0)).is_err());
        let operation = [5; 16];
        let predecessor = Some([6; 16]);
        let successor = Some(assignment);
        raw["placement_fence"] = json!({ "role": "handoff", "operation": operation, "predecessor": predecessor, "successor": successor });
        let owner = verify(&raw, &issuer).unwrap();
        let exact = PlacementFence::Handoff { operation, predecessor, successor };
        assert!(owner.admit_placement_fence("exact", database_id, exact, Timestamp(0)).is_ok());
        assert!(owner.admit_placement_fence("exact", database_id, PlacementFence::Handoff { operation, predecessor, successor: None }, Timestamp(0)).is_err());
        assert!(owner.admit_placement_fence("exact", database_id, close, Timestamp(0)).is_err());
        raw["store_provisioning"] = serde_json::Value::Null;
        assert!(verify(&raw, &issuer).is_err());
    }

    #[test]
    fn version_six_fences_keep_their_key_scope() {
        let config = serving_config();
        let raw = json!({
            "version": 6, "audience": "assignment", "database": "exact",
            "database_id": DATABASE_ID, "grant_id": ([2u8; 16]), "expires_at_micros": 80,
            "capability_chain": due_chain("cell", "pool", DATABASE_ID),
            "store_fence": { "role": "fence-placement", "epoch": 2, "scope": declaration_keys() },
        });
        let grant = verify_serving(&raw, &config).unwrap();
        assert_eq!(grant.kind(), GrantKind::Store);
        let keys = grant.admit_store("exact", DATABASE_ID, Timestamp(0)).unwrap();
        assert!(keys.admits_write(b"\0\x01d/one", None));
        assert!(!keys.admits_write(b"\0\x01p/one", None));
        assert!(grant.admit_store("other", DATABASE_ID, Timestamp(0)).is_err());
        assert!(grant.admit_store("exact", [3; 16], Timestamp(0)).is_err());
        assert!(grant.admit_store("exact", DATABASE_ID, Timestamp(80)).is_err());
    }

    const DATABASE_ID: [u8; 16] = [1; 16];

    fn declaration_keys() -> serde_json::Value {
        let prefix = [0, 1, b'd', b'/'];
        json!({ "reads": [prefix], "writes": [prefix] })
    }

    fn serving_config() -> WorkloadGrantConfig {
        WorkloadGrantConfig::new("assignment".into(), "assignment-".into()).unwrap()
            .with_assignment(Point::new("public.writer", "authority".into(), Timestamp(0)).unwrap())
    }

    fn serving_claim(provisioning: bool, ops: &[&str]) -> serde_json::Value {
        let mut raw = json!({
            "version": 8, "audience": "assignment", "database": "exact",
            "cnf": { "x5t#S256": URL_SAFE_NO_PAD.encode([7; 32]) },
            "capability_chain": due_chain("cell", "pool", DATABASE_ID),
            "database_id": DATABASE_ID, "grant_id": ([2u8; 16]), "expires_at_micros": 80,
            "scope": {
                "audience": "assignment", "pool": "pool", "database_id": DATABASE_ID,
                "writer_epoch": 9, "ops": ops, "expiry": 80,
            },
        });
        if provisioning {
            raw["store_provisioning"] = json!({
                "role": "install-declarations", "database_id": DATABASE_ID,
                "writer_epoch": 9, "scope": declaration_keys(),
            });
        }
        raw
    }

    fn verify_serving(raw: &serde_json::Value, config: &WorkloadGrantConfig) -> Result<VerifiedWorkloadGrant> {
        VerifiedWorkloadGrant::from_userinfo(raw, "https://assignment.example.invalid/", config, "worker", Timestamp(60), Timestamp(0))
    }

    #[test]
    fn v8_grant_requires_the_confirmed_client_certificate() {
        let config = serving_config();
        let mut claim = serving_claim(false, &["read"]);
        let grant = verify_serving(&claim, &config).unwrap();
        assert!(grant.check_client_certificate(Some([7; 32])).is_ok());
        assert!(grant.check_client_certificate(Some([8; 32])).is_err());
        assert!(grant.check_client_certificate(None).is_err());
        let mut no_chain = claim.clone();
        no_chain.as_object_mut().unwrap().remove("capability_chain");
        assert!(verify_serving(&no_chain, &config).is_err());
        claim.as_object_mut().unwrap().remove("cnf");
        assert!(verify_serving(&claim, &config).is_err());
    }

    #[test]
    fn version_eight_provisioning_refuses_version_seven_and_torn_claims() {
        let config = serving_config();
        let valid = serving_claim(true, &["read", "submit"]);
        assert_eq!(verify_serving(&valid, &config).unwrap().kind(), GrantKind::Provisioning);
        let mut v7 = valid.clone();
        v7["version"] = json!(7);
        assert!(verify_serving(&v7, &config).is_err());
        v7.as_object_mut().unwrap().remove("scope");
        v7["store_provisioning"] = json!({ "role": "install-declarations", "scope": declaration_keys() });
        assert!(verify_serving(&v7, &config).is_err());

        for (field, value) in [
            ("audience", json!("other")), ("database_id", json!(([3u8; 16]))), ("pool", json!("*")),
            ("writer_epoch", json!(0)), ("ops", json!([])), ("ops", json!(["submit", "submit"])),
            ("ops", json!(["watch"])), ("expiry", json!(81)),
        ] {
            let mut torn = valid.clone();
            torn["scope"][field] = value;
            assert!(verify_serving(&torn, &config).is_err(), "{field}");
        }
        for (field, value) in [
            ("database_id", json!(([8u8; 16]))), ("writer_epoch", json!(10)),
            ("scope", json!({ "reads": [[0, 16, 3]], "writes": [] })),
        ] {
            let mut torn = valid.clone();
            torn["store_provisioning"][field] = value;
            assert!(verify_serving(&torn, &config).is_err(), "{field}");
        }
        let mut mixed = valid.clone();
        mixed["placement_fence"] = json!({ "role": "close", "epoch": 9 });
        assert!(verify_serving(&mixed, &config).is_err());
        let ordinary = WorkloadGrantConfig::new("assignment".into(), "assignment-".into()).unwrap();
        assert!(verify_serving(&valid, &ordinary).is_err());
    }

    #[derive(Debug)]
    struct ObservedScope(CurrentWorkloadScope);

    struct HostTime;
    impl rtdb_budget::runtime::HostClock for HostTime {
        fn runtime_now(&self) -> std::time::Instant { self.steady_now() }
        fn steady_now(&self) -> std::time::Instant { std::time::Instant::now() }
        fn wall_now(&self) -> std::time::SystemTime { std::time::SystemTime::now() }
    }

    #[async_trait::async_trait]
    impl WorkloadScopeLookup for ObservedScope {
        async fn current_named(&self, principal: &Principal, name: &str) -> Result<CurrentWorkloadScope> {
            if name != "exact" { return Err(invalid_grant()); }
            self.current(principal, name, self.0.database_id).await
        }

        async fn current(&self, _: &Principal, _: &str, _: [u8; 16]) -> Result<CurrentWorkloadScope> {
            Ok(CurrentWorkloadScope {
                pool: self.0.pool.clone(), database_id: self.0.database_id,
                writer_epoch: self.0.writer_epoch, feed_key: self.0.feed_key.clone(),
            })
        }

        async fn capability_roots(&self, cell: &str, pool: &str, version: u64) -> Result<Arc<TrustRootFreshness>> {
            let clock = &HostTime;
            assert_eq!((cell, pool, version), ("cell", "pool", 1));
            let signer = rtdb_trust::capability::PoolSigner::new(1, &[5; 32]);
            let roots = TrustRootFreshness::new(clock);
            roots.install(rtdb_trust::capability::RootSet {
                version: 1, roots: [(rtdb_trust::capability::DUE_ROOT_ID.into(), signer.root())].into(),
            }, std::time::Instant::now());
            Ok(Arc::new(roots))
        }
    }

    struct Now(Timestamp);
    impl Clock for Now {
        fn now(&self) -> Timestamp { self.0 }
    }

    fn serving_principal(provisioning: bool, ops: &[&str]) -> Arc<Principal> {
        Principal::admit(
            crate::Authority::Scoped {
                bearer: crate::ScopedBearer::Account(crate::AccountIdentity::Oidc {
                    issuer: "https://issuer.example".parse().unwrap(),
                    sub: crate::OidcSub::new("worker").unwrap(),
                }),
                scope: crate::Scope::Workload(
                    verify_serving(&serving_claim(provisioning, ops), &serving_config()).unwrap(),
                ),
            },
            &rtdb_budget::memory::MemoryBudget::new(1 << 20),
        ).unwrap()
    }

    #[tokio::test]
    async fn direct_mtls_and_userinfo_grants_use_the_same_serving_verification() {
        let current = ObservedScope(CurrentWorkloadScope {
            pool: "pool".into(), database_id: DATABASE_ID, writer_epoch: 9, feed_key: vec![1],
        });
        let now = Now(Timestamp(59));
        let raw = serde_json::to_vec(&due_chain("cell", "pool", DATABASE_ID)).unwrap();
        let authenticator = crate::Authenticator {
            authentication: crate::Authentication::SingleRootUser { password: None },
            memory: rtdb_budget::memory::MemoryBudget::new(1 << 20),
        };
        let authenticate = |raw: &[u8], certificate| authenticator.authenticate_capability_chain(raw, certificate, now.now());
        let direct = authenticate(&raw, Some([7; 32])).unwrap();
        let subject = format!("mtls:sha256:{}", URL_SAFE_NO_PAD.encode([7; 32]));
        assert_eq!(direct.user_id(), Some(subject.as_str()));
        assert!(direct.configured_account().is_none());
        assert!(authenticate(&raw, Some([8; 32])).is_err());
        assert!(authenticate(&raw, None).is_err());
        let mut oversized = raw.clone();
        oversized.resize(MAX_CAPABILITY_CHAIN_HEADER_BYTES + 1, b' ');
        assert!(authenticate(&oversized, Some([7; 32])).is_err());

        let oidc = serving_principal(false, &["read"]);
        for principal in [direct.as_ref(), oidc.as_ref()] {
            let admit = |epoch| VerifiedWorkloadGrant::admit_serving(
                principal, Some(&current), "exact", epoch, ServingGrantRoute::AdapterRead, &now,
            );
            assert!(admit(9).await.unwrap().check(DATABASE_ID, now.now()).is_ok());
            assert!(admit(10).await.is_err());
        }
        let mut forged = due_chain("cell", "pool", DATABASE_ID);
        forged.links[0].signatures[0].signature[0] ^= 1;
        let raw = serde_json::to_vec(&forged).unwrap();
        let direct = authenticate(&raw, Some([7; 32])).unwrap();
        assert!(VerifiedWorkloadGrant::admit_serving(
            &direct, Some(&current), "exact", 9, ServingGrantRoute::AdapterRead, &now,
        ).await.is_err());
    }

    #[tokio::test]
    async fn issuer_provisioning_grants_can_discover_pool_roots() {
        let current = ObservedScope(CurrentWorkloadScope {
            pool: "pool".into(), database_id: DATABASE_ID, writer_epoch: 9, feed_key: vec![1],
        });
        let roots = current.capability_roots("cell", "pool", 1).await.unwrap();
        let principal = serving_principal(true, &["submit"]);
        let grant = principal.workload_grant().unwrap();
        assert_eq!(grant.read_grant_roots(&roots, "cell", "pool", Timestamp(1)).unwrap().version, 1);
        assert!(grant.read_grant_roots(&roots, "cell", "elsewhere", Timestamp(1)).is_err());
    }

    #[tokio::test]
    async fn serving_grant_rechecks_the_exact_scope_for_each_read_submit_and_replay() {
        use ServingGrantRoute::*;

        for (provisioning, allowed, denied) in [
            (false, AdapterRead, StoreRead),
            (false, AdapterChanges, StoreRead),
            (false, AdapterSubmit, StoreAppend),
            (true, StoreRead, AdapterRead),
            (true, StoreAppend, AdapterSubmit),
        ] {
            let principal = serving_principal(provisioning, &["read", "submit"]);
            let mut current = ObservedScope(CurrentWorkloadScope { pool: "pool".into(), database_id: DATABASE_ID, writer_epoch: 9, feed_key: vec![1] });
            let now = Now(Timestamp(59));
            let original = VerifiedWorkloadGrant::admit_serving(&principal, Some(&current), "exact", 9, allowed, &now).await.unwrap();
            assert!(original.check(DATABASE_ID, now.now()).is_ok());
            assert!(original.check([7; 16], now.now()).is_err());
            assert!(original.check(DATABASE_ID, Timestamp(60)).is_err());
            for (name, epoch, route, time) in [
                ("other", 9, allowed, 59), ("exact", 10, allowed, 59),
                ("exact", 9, denied, 59), ("exact", 9, allowed, 60),
            ] {
                assert!(VerifiedWorkloadGrant::admit_serving(
                    &principal, Some(&current), name, epoch, route, &Now(Timestamp(time)),
                ).await.is_err());
            }
            assert!(VerifiedWorkloadGrant::admit_serving(&principal, None, "exact", 9, allowed, &now).await.is_err());
            for (pool, database_id, writer_epoch) in [
                ("pool", [7; 16], 9), ("other", DATABASE_ID, 9), ("pool", DATABASE_ID, 10),
            ] {
                current.0 = CurrentWorkloadScope { pool: pool.into(), database_id, writer_epoch, feed_key: vec![1] };
                assert!(VerifiedWorkloadGrant::admit_serving(&principal, Some(&current), "exact", 9, allowed, &now).await.is_err());
            }
        }

        let principal = serving_principal(true, &["read"]);
        let current = ObservedScope(CurrentWorkloadScope { pool: "pool".into(), database_id: DATABASE_ID, writer_epoch: 9, feed_key: vec![1] });
        assert!(VerifiedWorkloadGrant::admit_serving(
            &principal, Some(&current), "exact", 9, StoreAppend, &Now(Timestamp(0)),
        ).await.is_err());
    }

    #[test]
    fn retired_original_family_and_private_replay_grants_refuse() {
        let point = Point::new("public.writer", "authority".into(), Timestamp(0)).unwrap();
        let assignment = WorkloadGrantConfig::new("assignment".into(), "assignment-".into()).unwrap().with_assignment(point);
        let verify = |raw: serde_json::Value| VerifiedWorkloadGrant::from_userinfo(
            &raw, "https://assignment.example.invalid/", &assignment, "owner", Timestamp(100), Timestamp(0),
        );
        let raw = |version: u32, field: &str, grant: serde_json::Value| {
            let mut raw = json!({
                "version": version, "audience": "assignment", "database": "exact", "database_id": ([1u8; 16]),
                "grant_id": ([2u8; 16]), "expires_at_micros": 80,
            });
            raw[field] = grant;
            raw
        };
        assert!(verify(raw(4, "original_family", json!({}))).is_err());
        assert!(verify(raw(5, "original_family_readback", json!({}))).is_err());
        let authority = CustodyCarrierAuthority {
            database_id: [1; 16], installation: [2; 16], source_history: [3; 32], registry: [4; 32], original_writer: [5; 32],
        };
        assert!(verify(raw(3, "original_custody", json!({ "operation": "release", "authority": authority }))).is_ok());
        assert!(verify(raw(3, "original_custody", json!({ "operation": "private-replay", "authority": authority }))).is_err());
    }
}
