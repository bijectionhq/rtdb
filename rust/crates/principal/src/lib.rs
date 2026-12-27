//! Who acts, and what the actor may do to a database.
//!
//! A [`Principal`] is an account that a configuration names, or a capability that the trust roots admit. This crate decides
//! its rights, its labels, its stable actor and the retry-key space it owns. It proves nobody: `rtdb-auth` checks passwords,
//! asks identity providers and reads login rules, and gives the proved account here. So a database that has no listener and
//! no network links this crate alone.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod policy_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod principal_step;
pub mod receipt_owner;
pub mod errors;

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use bijection_effects::WallTime;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_crypto::KeyDigest;
use rtdb_domain::tenant::AccountIncarnation;
use rtdb_trust::{
    capability::{Coverage, LabelCoverage, RootVersions},
    receipt_namespace::ReceiptNamespace,
    release::AnswerRelease,
    rights::{Grant, Right, RightSet},
    trust_roots::{AdmittedCapability, TrustRootFreshness},
};
use rtdb_value::{
    error::{Anomaly, Result},
    scope::{ScopeFilter, ScopeGrant},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};

pub const ROOT_USERNAME: &str = "rtdb";

/// A configured account's admitted read of one database, which only its authenticated [`Principal`] produces.
pub struct ConfiguredRead {
    scope: ScopeFilter,
}

impl ConfiguredRead {
    pub fn reader_scope(&self) -> &ScopeFilter {
        &self.scope
    }

    /// Consumes the admitted read into the release of one answer page.
    pub fn into_answer_release(self) -> AnswerRelease {
        AnswerRelease::for_configured_read()
    }
}

/// The authenticated actor's own enrollment listing, including each enrolled database's disposal status.
pub struct FenceEnrollmentRead {
    capability: Option<AdmittedCapability>,
}

impl FenceEnrollmentRead {
    pub fn into_answer_release(self, sampled: bijection_effects::Tick, wall: WallTime) -> Result<AnswerRelease> {
        match self.capability {
            Some(chain) => AnswerRelease::for_fence_enrollments(chain.observed_roots(wall)?, sampled, wall),
            None => Ok(AnswerRelease::for_configured_read()),
        }
    }
}

/// One whole footprint admitted by a configured account's current grant.
pub struct ConfiguredFootprint {
    _private: (),
}

impl ConfiguredFootprint {
    pub fn into_answer_release(self) -> AnswerRelease {
        AnswerRelease::for_configured_read()
    }
}

pub const ROW_VISIBILITY: &str = "row-visibility";

/// Admits a read projection that has no row visibility filter.
pub fn require_unrestricted_read(scope: &ScopeFilter) -> Result<()> {
    if *scope == ScopeFilter::Unrestricted {
        return Ok(());
    }
    Err(hides_rows())
}

/// The refusal of an operation on the whole database to a caller that sees only some of its rows.
pub fn hides_rows() -> Anomaly {
    Anomaly::from_code(errors::RESTRICTED_READ_PROJECTION, "This operation requires unrestricted row visibility")
        .with_context("feature", ROW_VISIBILITY.into())
}

#[async_trait]
pub trait TrustRootLookup: std::fmt::Debug + Send + Sync {
    /// The serving pool's roots once they reach `versions`, for a chain of `cell`: a chain names no pool, so a node
    /// admits it under the cell's grant roots and its own pool signer.
    async fn roots_for(&self, cell: &str, versions: RootVersions) -> Result<Arc<TrustRootFreshness>>;

    /// The grant-root stream position at which `cell` recorded `digest` as its latest configured access policy
    /// revision, as this node observes it. A node whose policy differs is refused with the definite configuration-drift
    /// refusal; a node that observes no revision is refused as the grant roots are unavailable.
    fn configured_position(&self, cell: &str, digest: &[u8; 32]) -> Result<rtdb_domain::admission::AuthorityPosition>;
}

/// A cell node's configured access policy: the realm it serves, the digest of the configured policy this node
/// enforces, and the node's observation of the cell's recorded revisions. Every configured decision on the node holds
/// only while that digest is the cell's latest recorded revision.
pub struct CellPolicy {
    realm: rtdb_domain::names::CellName,
    digest: [u8; 32],
    roots: Arc<dyn TrustRootLookup>,
}

impl CellPolicy {
    /// The policy of a node that serves `realm` and enforces the configured policy `digest`, as `roots` observes the cell.
    pub fn new(realm: rtdb_domain::names::CellName, digest: [u8; 32], roots: Arc<dyn TrustRootLookup>) -> Self {
        Self { realm, digest, roots }
    }

    /// The position of the node's configured policy in the cell's grant-root stream, or the drift refusal.
    fn position(&self) -> Result<rtdb_domain::admission::AuthorityPosition> {
        self.roots.configured_position(self.realm.as_str(), &self.digest)
    }
}

/// The method by which a login proves its account.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Method {
    Trust,
    Password,
    DeviceAuth,
    ClientCredentials,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicyGrant {
    pub rights: RightSet,
    pub labels: LabelCoverage,
    control: DatabaseControl,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DatabaseControl {
    Denied,
    Granted,
}

impl PolicyGrant {
    pub fn rights(rights: RightSet) -> Self {
        Self { rights, labels: LabelCoverage::All, control: DatabaseControl::Denied }
    }

    pub fn scoped(rights: RightSet, labels: ScopeGrant) -> Self {
        Self { rights, labels: LabelCoverage::Only(labels), control: DatabaseControl::Denied }
    }

    /// Control authorizes whole-database operator actions.
    pub fn with_control(mut self) -> Result<Self> {
        if self.labels != LabelCoverage::All {
            return Err(Anomaly::from_code(crate::errors::DATABASE_NOT_GRANTED, "Control requires all database labels"));
        }
        self.control = DatabaseControl::Granted;
        Ok(self)
    }

    fn memory_bytes(&self) -> usize {
        match &self.labels {
            LabelCoverage::All => 0,
            LabelCoverage::Only(scope) => scope
                .read
                .iter()
                .chain(scope.write.iter())
                .fold(0usize, |bytes, label| bytes.saturating_add(label.capacity()).saturating_add(32)),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccessPolicy {
    default: PolicyGrant,
    overrides: BTreeMap<String, PolicyGrant>,
}

impl AccessPolicy {
    pub fn new(default: RightSet, overrides: BTreeMap<String, RightSet>) -> Self {
        Self {
            default: PolicyGrant::rights(default),
            overrides: overrides.into_iter().map(|(db, rights)| (db, PolicyGrant::rights(rights))).collect(),
        }
    }

    pub fn with_labels(default: PolicyGrant, overrides: BTreeMap<String, PolicyGrant>) -> Self {
        Self { default, overrides }
    }

    /// The fixed policy of the single root account.
    pub fn superuser() -> Result<Self> {
        let grant = PolicyGrant::rights(RightSet::ALL).with_control()?;
        Ok(Self::with_labels(grant, BTreeMap::new()))
    }

    /// The stable identity of every configured entry of this policy for `actor`: its `*` default and each database.
    pub fn grant_ids(&self, actor: &rtdb_domain::tenant::TenantSelector) -> Vec<[u8; 32]> {
        std::iter::once(("*", &self.default)).chain(self.overrides.iter().map(|(database, grant)| (database.as_str(), grant))).map(|(database, grant)| {
            rtdb_trust::actor::configured_grant(actor, database, grant.rights, &grant.labels, grant.control == DatabaseControl::Granted)
        }).collect()
    }

    /// The policy that `grants` gives one account: no right at all where they name neither a database nor the default `*`.
    pub fn for_account(grants: Option<&BTreeMap<String, PolicyGrant>>) -> Self {
        let mut overrides = grants.cloned().unwrap_or_default();
        let default = overrides.remove("*").unwrap_or_else(|| PolicyGrant::scoped(RightSet::NONE, ScopeGrant::default()));
        Self::with_labels(default, overrides)
    }

    pub fn grant_on(&self, database: &str) -> &PolicyGrant {
        self.deciding(database).1
    }

    /// The entry that decides `database`, with the name that it stands under in the configuration.
    fn deciding<'n>(&self, database: &'n str) -> (&'n str, &PolicyGrant) {
        policy_step::deciding(&self.overrides, &self.default, database)
    }

    pub fn rights_on(&self, database: &str) -> RightSet {
        self.grant_on(database).rights
    }

    /// Whether the default or any named database grants the read of a whole footprint.
    fn grants_some_footprint(&self) -> bool {
        std::iter::once(&self.default).chain(self.overrides.values()).any(|grant| {
            matches!(grant.rights.grant(RightSet::only(Right::ReadFootprint)), Grant::Whole)
                && grant.labels.reader_scope(grant.rights) == ScopeFilter::Unrestricted
        })
    }

    /// The stable identity of the configured entry that decides `database` for the proved `actor`.
    pub fn grant_id_on(&self, actor: &rtdb_domain::tenant::TenantSelector, database: &str) -> [u8; 32] {
        let (key, grant) = self.deciding(database);
        rtdb_trust::actor::configured_grant(actor, key, grant.rights, &grant.labels, grant.control == DatabaseControl::Granted)
    }

    pub fn labels_on(&self, database: &str) -> &LabelCoverage {
        &self.grant_on(database).labels
    }

    fn memory_bytes(&self) -> usize {
        self.overrides.iter().fold(self.default.memory_bytes(), |bytes, (name, grant)| {
            bytes
                .saturating_add(name.capacity())
                .saturating_add(grant.memory_bytes())
                .saturating_add(64)
        })
    }
}

/// The one fence actor derivation: the `rtdb.fence/actor/v1` digest of a stable actor, or the typed
/// `rtdb.auth/no-stable-actor` refusal when there is none. [`Principal::fence_actor`] passes the principal's own
/// [`Principal::stable_actor`]; nothing else computes a fence actor.
pub fn fence_actor_digest(actor: Option<rtdb_domain::tenant::TenantSelector>) -> Result<rtdb_value::hash::Digest> {
    let actor = actor
        .ok_or_else(|| Anomaly::from_code(errors::NO_STABLE_ACTOR, "Fence lineages belong to an authenticated, stable actor"))?;
    Ok(rtdb_trust::actor::digest(rtdb_trust::actor::Purpose::FenceActor, &actor))
}

/// The stable actor that `selector` names in `realm`, exactly as [`Principal::stable_actor`] derives it for a principal
/// proving that identity there; none when the selector is malformed or belongs to another realm (a Local account of
/// another realm, a capability key of another cell). Naming a selector proves nothing: the result only feeds reads.
pub fn named_stable_actor(
    realm: &rtdb_domain::names::CellName, selector: &rtdb_domain::tenant::TenantSelector,
) -> Option<rtdb_domain::tenant::TenantSelector> {
    rtdb_domain::tenant::TenantSelector::from_member(realm, selector.member_in(realm)?)
}

/// Refuses a client admission tag on a write whose admitting authority has no ordered position to record with it.
pub fn unrecorded_write_admission() -> Anomaly {
    rtdb_trust::trust_roots::unavailable()
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct UserName(String);

impl UserName {
    pub fn new(name: &str) -> Result<Self> {
        if name.is_empty() || name.contains('\0') {
            return Err(Anomaly::from_code(crate::errors::USER_NAME, "A user name must be nonempty and contain no NUL"));
        }
        Ok(Self(name.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct OidcSub(String);

impl OidcSub {
    pub fn new(subject: &str) -> Result<Self> {
        if subject.is_empty() {
            return Err(Anomaly::from_code(crate::errors::OIDC_SUBJECT, "The OIDC subject must be nonempty"));
        }
        Ok(Self(subject.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub enum AccountIdentity {
    Oidc { issuer: String, sub: OidcSub },
    /// A local account of the node's configuration: its name, by which the same configuration lists its grants, and its
    /// incarnation, which separates the people a name was given to. A proved account always carries the incarnation
    /// its configuration lists; only a name trusted without proof that the configuration does not list has none. Such
    /// a name is no tenant member and no stable actor, and on a cell node it holds no grant
    /// (the configured policy digest refuses it).
    Local { name: UserName, incarnation: Option<AccountIncarnation> },
}

impl AccountIdentity {
    /// The single root account.
    pub fn root() -> Result<Self> {
        Ok(Self::Local { name: UserName::new(ROOT_USERNAME)?, incarnation: Some(AccountIncarnation::ROOT) })
    }

    pub fn subject(&self) -> &str {
        match self {
            Self::Oidc { sub, .. } => sub.as_str(),
            Self::Local { name, .. } => name.as_str(),
        }
    }

    fn memory_bytes(&self) -> usize {
        match self {
            Self::Oidc { issuer, sub } => issuer.as_str().len().saturating_add(sub.0.capacity()),
            Self::Local { name, .. } => name.0.capacity(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum Identity {
    Account(AccountIdentity),
    Key(KeyDigest),
}

/// The provider's proof of one account. It ends, and the provider alone can renew it.
#[async_trait]
pub trait CredentialRefresh: Send + Sync {
    /// Renews the proof once it has ended, and refuses unless the provider still names `subject`.
    async fn revalidate(&self, subject: &str) -> Result<()>;
}

/// An account returned by credential verification, with its provider proof lifetime.
#[derive(Clone)]
pub struct ProvedAccount {
    pub identity: AccountIdentity,
    /// What renews the proof with its provider, or none for an account that the node's own configuration proves.
    pub refresh: Option<Arc<dyn CredentialRefresh>>,
    /// The login that the rules let in, or none before they did.
    pub entry: Option<Entry>,
}

/// By which method a login was made and the name it was asked for: what the login rules are read for.
#[derive(Clone, Debug)]
pub struct Entry {
    pub by: Method,
    pub asked: Option<String>,
}

impl Entry {
    fn memory_bytes(&self) -> usize { self.asked.as_ref().map_or(0, String::capacity) }
}

impl std::fmt::Debug for ProvedAccount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProvedAccount").field("identity", &self.identity).finish_non_exhaustive()
    }
}

impl ProvedAccount {
    pub fn subject(&self) -> &str { self.identity.subject() }
}

#[derive(Clone, Debug)]
pub enum ChainBearer {
    Account(ProvedAccount),
    KeyOnly,
}

enum Authority {
    Configured {
        account: AccountIdentity,
        policy: AccessPolicy,
        proof: AccountProof,
        refresh: Option<Arc<dyn CredentialRefresh>>,
        cell: Option<Arc<CellPolicy>>,
        entry: Option<Entry>,
    },
    Capability {
        bearer: ChainBearer,
        capability: AdmittedCapability,
    },
}

/// How a configured account came to be this one.
#[derive(Clone, Copy)]
pub enum AccountProof {
    /// By its name alone, which a login rule trusts.
    Named,
    /// By a credential.
    Proved,
    /// By being in the process of the application that owns the database.
    EmbeddedOwner,
}

/// What a node's configuration admits for one account. The code that proves accounts forms it, and nothing else.
pub struct ConfiguredAuthority {
    pub account: AccountIdentity,
    pub policy: AccessPolicy,
    pub proof: AccountProof,
    pub refresh: Option<Arc<dyn CredentialRefresh>>,
    /// The recorded policy that every decision is read against, or none outside any cell.
    pub cell: Option<Arc<CellPolicy>>,
    pub entry: Option<Entry>,
}

impl Authority {
    /// The namespace this authority's keyed writes are decided under: its stable actor's (a local account's name and
    /// incarnation, an issuer-qualified OIDC subject, a capability's stable member key in its cell; a configured account
    /// named without proof is that account), or, for a capability that names no stable member, its root and subject
    /// key. No right, label, grant, credential or database enters it.
    fn receipt_namespace(&self) -> ReceiptNamespace {
        use receipt_owner::{Owner, owner_id};

        let owner = match self {
            Self::Configured { account, .. }
            | Self::Capability { bearer: ChainBearer::Account(ProvedAccount { identity: account, .. }), .. } => match account {
                AccountIdentity::Local { name, incarnation } =>
                    Owner::LocalAccount { name: name.as_str(), incarnation: incarnation.as_ref().map(AccountIncarnation::as_bytes) },
                AccountIdentity::Oidc { issuer, sub } => Owner::Oidc { issuer: issuer.as_str(), subject: sub.as_str() },
            },
            Self::Capability { bearer: ChainBearer::KeyOnly, capability } => match capability.tenant_member_key() {
                Some(key_digest) => Owner::CapabilityKey { cell: capability.cell(), key_digest },
                None => Owner::Credential { root: capability.root(), subject_key: capability.subject_key() },
            },
        };
        ReceiptNamespace::of(owner_id(owner))
    }
}

/// The tenant identity `account` names; none for a local name without an incarnation.
fn account_member(account: &AccountIdentity) -> Option<rtdb_domain::tenant::TenantMember<'_>> {
    use rtdb_domain::tenant::TenantMember;
    match account {
        AccountIdentity::Local { name, incarnation } =>
            incarnation.map(|incarnation| TenantMember::Local { subject: name.as_str(), incarnation }),
        AccountIdentity::Oidc { issuer, sub } => Some(TenantMember::Oidc { issuer: issuer.as_str(), subject: sub.as_str() }),
    }
}

pub struct Principal {
    authority: Authority,
    namespace: ReceiptNamespace,
    _reservation: Arc<MemoryReservation>,
}

impl Principal {
    /// The principal of an account that a node's configuration names.
    pub fn configured(authority: ConfiguredAuthority, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let ConfiguredAuthority { account, policy, proof, refresh, cell, entry } = authority;
        Self::admit(Authority::Configured { account, policy, proof, refresh, cell, entry }, memory)
    }

    /// The root account of a database that an application holds in its own process: it is in no cell, no login rule let it
    /// in, and no credential proves it.
    pub fn embedded_owner(memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::configured(ConfiguredAuthority {
            account: AccountIdentity::root()?, policy: AccessPolicy::superuser()?, proof: AccountProof::EmbeddedOwner,
            refresh: None, cell: None, entry: None,
        }, memory)
    }

    pub fn account_capability(
        account: ProvedAccount,
        capability: AdmittedCapability,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        Self::admit(Authority::Capability { bearer: ChainBearer::Account(account), capability }, memory)
    }

    pub fn keyed(capability: AdmittedCapability, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::admit(Authority::Capability { bearer: ChainBearer::KeyOnly, capability }, memory)
    }

    fn coverage_memory_bytes(coverage: &Coverage) -> usize {
        match coverage {
            Coverage::Cell => 0,
            Coverage::KeyRanges { ranges } => ranges.iter().fold(0usize, |bytes, range| {
                let entry = principal_step::key_range_memory_bytes(range.start().len(), range.end().map_or(0, <[u8]>::len));
                bytes.saturating_add(entry)
            }),
            Coverage::Database { birth_key, labels, .. } => {
                let label_bytes = match labels {
                    LabelCoverage::All => 0,
                    LabelCoverage::Only(scope) => scope
                        .read
                        .iter()
                        .chain(scope.write.iter())
                        .fold(0usize, |bytes, label| bytes.saturating_add(principal_step::label_entry_memory_bytes(label.capacity()))),
                };
                birth_key.capacity().saturating_add(label_bytes)
            }
        }
    }

    fn authority_heap_bytes(authority: &Authority) -> usize {
        match authority {
            Authority::Configured { account, policy, entry, .. } => principal_step::configured_heap_bytes(
                account.memory_bytes(),
                policy.memory_bytes(),
                entry.as_ref().map_or(0, Entry::memory_bytes),
            ),
            Authority::Capability { bearer, capability } => {
                let bearer_bytes = match bearer {
                    ChainBearer::Account(account) => principal_step::configured_heap_bytes(
                        account.identity.memory_bytes(),
                        0,
                        account.entry.as_ref().map_or(0, Entry::memory_bytes),
                    ),
                    ChainBearer::KeyOnly => 0,
                };
                principal_step::capability_heap_bytes(
                    bearer_bytes,
                    Self::coverage_memory_bytes(capability.coverage()),
                    capability.signed_chain().len(),
                )
            }
        }
    }

    fn admit(authority: Authority, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let heap = Self::authority_heap_bytes(&authority);
        let bytes = principal_step::principal_allocation_bytes(heap, std::mem::size_of::<Self>()).ok_or_else(|| {
            Anomaly::from_code(crate::errors::PRINCIPAL_ALLOCATION, "Principal allocation exceeds addressable memory")
        })?;
        let reservation = memory.reserve(bytes)?;
        let namespace = authority.receipt_namespace();
        Ok(Arc::new(Self { authority, namespace, _reservation: reservation }))
    }

    pub fn identity(&self) -> Identity {
        match &self.authority {
            Authority::Configured { account, .. }
            | Authority::Capability { bearer: ChainBearer::Account(ProvedAccount { identity: account, .. }), .. } => {
                Identity::Account(account.clone())
            }
            Authority::Capability { bearer: ChainBearer::KeyOnly, capability } => {
                Identity::Key(capability.subject_key())
            }
        }
    }

    pub fn account(&self) -> Option<&AccountIdentity> {
        match &self.authority {
            Authority::Configured { account, .. }
            | Authority::Capability { bearer: ChainBearer::Account(ProvedAccount { identity: account, .. }), .. } => Some(account),
            Authority::Capability { bearer: ChainBearer::KeyOnly, .. } => None,
        }
    }

    pub fn user_id(&self) -> Option<&str> {
        self.account().map(AccountIdentity::subject)
    }

    /// The tenant identity of this principal, independent of its operation rights.
    pub fn tenant_member(&self) -> Option<rtdb_domain::tenant::TenantMember<'_>> {
        use rtdb_domain::tenant::TenantMember;

        match &self.authority {
            Authority::Configured { proof: AccountProof::Named, .. } => None,
            Authority::Configured { account, proof: AccountProof::Proved | AccountProof::EmbeddedOwner, .. }
            | Authority::Capability { bearer: ChainBearer::Account(ProvedAccount { identity: account, .. }), .. } =>
                account_member(account),
            Authority::Capability { bearer: ChainBearer::KeyOnly, capability } =>
                capability.tenant_member_key().map(|key_digest| TenantMember::CapabilityKey {
                    cell: capability.cell(),
                    key_digest,
                }),
        }
    }

    /// The proved actor a capability Permit records with a write, qualified by the capability's cell: the bearer's
    /// proved account, or the chain's stable assigned key for a key-only bearer.
    pub fn capability_actor(&self) -> Option<rtdb_domain::tenant::TenantSelector> {
        self.stable_actor(self.capability()?.cell())
    }

    /// The authenticated, stable actor of this principal in `realm`: the one derivation every actor-keyed structure
    /// (permit provenance, fence lineages) uses. A key-only chain names `CapabilityKey { cell, first-delegated key }`;
    /// a proved local account names its realm, name and incarnation, and an OIDC account its issuer-qualified identity.
    /// No grant, receipt-namespace input or label
    /// enters it. A named configured account, a pool-signed ticket and a chain for another cell have none.
    pub fn stable_actor(&self, realm: &rtdb_domain::names::CellName) -> Option<rtdb_domain::tenant::TenantSelector> {
        rtdb_domain::tenant::TenantSelector::from_member(realm, self.tenant_member()?)
    }

    /// The digest of [`Self::stable_actor`] that owns this principal's fence lineages in `realm`, so the actor survives
    /// a regranted chain, a narrower grant and a rotated leaf key, and no request field can name it.
    pub fn fence_actor(&self, realm: &rtdb_domain::names::CellName) -> Result<rtdb_value::hash::Digest> {
        fence_actor_digest(self.stable_actor(realm))
    }

    pub fn fence_enrollment_read(
        &self, realm: &rtdb_domain::names::CellName, actor: rtdb_value::hash::Digest,
    ) -> Result<FenceEnrollmentRead> {
        if self.fence_actor(realm)? != actor { return Err(authentication_required()); }
        Ok(FenceEnrollmentRead { capability: self.capability().cloned() })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn configured_account(&self) -> Option<&AccountIdentity> {
        match &self.authority {
            Authority::Configured { account, .. } => Some(account),
            Authority::Capability { .. } => None,
        }
    }

    pub fn proved_account(&self) -> Option<ProvedAccount> {
        match &self.authority {
            Authority::Configured { account, proof: AccountProof::Proved, refresh, entry, .. } =>
                Some(ProvedAccount { identity: account.clone(), refresh: refresh.clone(), entry: entry.clone() }),
            Authority::Capability { bearer: ChainBearer::Account(account), .. } => Some(account.clone()),
            Authority::Configured { proof: AccountProof::Named | AccountProof::EmbeddedOwner, .. }
            | Authority::Capability { bearer: ChainBearer::KeyOnly, .. } => None,
        }
    }

    /// The login that let this principal in, or none where it holds its rights by its key alone or the embedding owns it.
    pub fn entry(&self) -> Option<&Entry> {
        match &self.authority {
            Authority::Configured { entry, .. } => entry.as_ref(),
            Authority::Capability { bearer: ChainBearer::Account(account), .. } => account.entry.as_ref(),
            Authority::Capability { bearer: ChainBearer::KeyOnly, .. } => None,
        }
    }

    pub fn is_keyed_only(&self) -> bool {
        matches!(self.authority, Authority::Capability { bearer: ChainBearer::KeyOnly, .. })
    }

    pub fn capability(&self) -> Option<&AdmittedCapability> {
        match &self.authority {
            Authority::Capability { capability, .. } => Some(capability),
            Authority::Configured { .. } => None,
        }
    }

    pub fn is_capability(&self) -> bool {
        matches!(self.authority, Authority::Capability { .. })
    }

    /// The namespace every keyed write of this principal is decided under, on every surface (Native, SQL, Data
    /// adapter): a function of its stable actor alone, so it survives a narrowed or widened grant, a label change, a
    /// reissued chain, a rotated leaf key and a new credential of the same actor. A receipt found there is disclosed
    /// only under the current credential's authorization and reader scope.
    pub fn receipt_namespace(&self) -> ReceiptNamespace {
        self.namespace
    }

    pub fn rights_on(&self, database: &str) -> RightSet {
        match &self.authority {
            Authority::Configured { policy, .. } => policy.rights_on(database),
            Authority::Capability { .. } => RightSet::NONE,
        }
    }

    pub fn labels_on(&self, database: &str) -> &LabelCoverage {
        match &self.authority {
            Authority::Configured { policy, .. } => policy.labels_on(database),
            Authority::Capability { capability, .. } => capability.label_coverage(),
        }
    }

    /// The row visibility of this authority after admission to read the named database.
    /// A proved account beside a chain does not contribute any configured rights.
    pub fn reader_scope(&self, database: &str) -> ScopeFilter {
        match &self.authority {
            Authority::Configured { policy, .. } => {
                let grant = policy.grant_on(database);
                grant.labels.reader_scope(grant.rights)
            }
            Authority::Capability { capability, .. } => capability.reader_scope(),
        }
    }

    pub fn may_handoff_writer(&self, database: &str) -> bool {
        self.rights_on(database).contains(Right::HandoffWriter)
    }

    /// Checks the actor and raw label entitlement. Capability callers still admit the exact target, whose birth decides
    /// a birth-gated Erase.
    pub fn require_erasure(&self, database: &str) -> Result<()> {
        let rights = self.capability().map_or_else(|| self.rights_on(database), AdmittedCapability::held_rights);
        let all_labels = self.labels_on(database) == &LabelCoverage::All;
        if principal_step::over_whole_database(self.tenant_member().is_some(), rights.contains(Right::Erase), all_labels) {
            return Ok(());
        }
        Err(Anomaly::from_code(crate::errors::DATABASE_NOT_GRANTED, "Erasure requires authority over the whole database"))
    }

    pub fn decision_visibility(&self, database: &str) -> rtdb_value::scope::DecisionScope {
        let rights = self.capability().map_or_else(|| self.rights_on(database), AdmittedCapability::rights);
        self.labels_on(database).decision_visibility(rights)
    }

    /// Admits every right in `needed` under one configured grant, and returns the visibility the caller must enforce.
    /// An empty set admits nothing.
    pub fn authorize_scoped(&self, database: &str, needed: impl Into<RightSet>) -> Result<ScopeFilter> {
        let needed = needed.into();
        match &self.authority {
            Authority::Configured { account, policy, cell, .. } => {
                if let Some(cell) = cell {
                    cell.position()?;
                }
                let grant = policy.grant_on(database);
                let user = account.subject();
                match grant.rights.grant(needed) {
                    Grant::Whole => Ok(grant.labels.reader_scope(grant.rights)),
                    Grant::ReadOnly => Err(Anomaly::from_code(crate::errors::READ_ONLY_GRANT, format!("{user} may only read database '{database}'"))),
                    Grant::Refused => Err(Anomaly::from_code(crate::errors::DATABASE_NOT_GRANTED, format!("{user} has no access to database '{database}'"))),
                }
            }
            Authority::Capability { .. } => Err(Anomaly::from_code(crate::errors::CAPABILITY_TARGET, "A capability must be authorized against its target coordinates")),
        }
    }

    /// Admits a configured account's read of `database` against its current configured grant, for one answer page.
    pub fn configured_read(&self, database: &str) -> Result<ConfiguredRead> {
        Ok(ConfiguredRead { scope: self.authorize_scoped(database, Right::Read)? })
    }

    pub fn configured_footprint(&self, database: &str) -> Result<ConfiguredFootprint> {
        self.authorize_whole(database, Right::ReadFootprint)?;
        Ok(ConfiguredFootprint { _private: () })
    }

    /// Whether a configured account may read the footprint of any database at all. Each database is still judged by its name.
    pub fn reads_some_footprint(&self) -> Result<bool> {
        let Authority::Configured { policy, cell, .. } = &self.authority else { return Ok(false) };
        if let Some(cell) = cell {
            cell.position()?;
        }
        Ok(policy.grants_some_footprint())
    }

    pub fn authorize_control(&self, database: &str) -> Result<()> {
        if let Authority::Configured { policy, cell, .. } = &self.authority {
            if let Some(cell) = cell {
                cell.position()?;
            }
            let grant = policy.grant_on(database);
            if principal_step::over_whole_database(true, grant.control == DatabaseControl::Granted, grant.labels == LabelCoverage::All) {
                return Ok(());
            }
        }
        Err(Anomaly::from_code(crate::errors::DATABASE_NOT_GRANTED, "Database control is required"))
    }

    /// Admits a configured right for an operation with no row visibility filter.
    pub fn authorize_whole(&self, database: &str, right: Right) -> Result<()> {
        require_unrestricted_read(&self.authorize_scoped(database, right)?)
    }

    /// The provenance a configured write Permit on `database` records: the opaque key of the proved account (a named
    /// development account under its development origin) and the stable id of the configured entry deciding `database`, at the
    /// grant-root position where the cell recorded the node's configured policy. A drifted node is refused typed. A
    /// node outside any cell has no grant-root stream and records none; a capability authority records its own.
    pub fn configured_provenance(&self, database: &str) -> Result<Option<rtdb_domain::admission::PermitProvenance>> {
        use rtdb_domain::admission::{PermitOrigin, PermitProvenance};

        let Authority::Configured { account, policy, proof, cell, .. } = &self.authority else {
            return Err(Anomaly::from_code(crate::errors::CAPABILITY_TARGET, "A capability records the provenance of its own Permit"));
        };
        let Some(cell) = cell else { return Ok(None) };
        let position = cell.position()?;
        let origin = match proof {
            AccountProof::Proved | AccountProof::EmbeddedOwner => {
                let actor = self.stable_actor(&cell.realm).ok_or_else(authentication_required)?;
                let grant = policy.grant_id_on(&actor, database);
                let actor = actor.actor_key(&cell.realm).ok_or_else(authentication_required)?;
                PermitOrigin::Configured { actor, grant }
            }
            AccountProof::Named => {
                let AccountIdentity::Local { name, incarnation: Some(incarnation) } = account else {
                    return Err(authentication_required());
                };
                let named = rtdb_domain::tenant::TenantSelector::Local {
                    realm: cell.realm.clone(), subject: name.as_str().to_owned(), incarnation: *incarnation,
                };
                let rule = policy.grant_id_on(&named, database);
                let actor = named.actor_key(&cell.realm).ok_or_else(authentication_required)?;
                PermitOrigin::Development { actor, rule }
            }
        };
        PermitProvenance::recorded(&cell.realm, PermitProvenance::VERSION, position, origin).map(Some)
    }

    pub async fn revalidate(&self, now: Timestamp) -> Result<()> {
        match &self.authority {
            Authority::Configured { account, refresh, cell, .. } => {
                if let Some(cell) = cell {
                    cell.position()?;
                }
                if let Some(credentials) = refresh {
                    credentials.revalidate(account.subject()).await?;
                }
                Ok(())
            }
            Authority::Capability { bearer, capability } => {
                capability.check(WallTime::from_micros(now.0))?;
                if let ChainBearer::Account(ProvedAccount { identity, refresh: Some(credentials), .. }) = bearer {
                    credentials.revalidate(identity.subject()).await?;
                    capability.check(WallTime::from_micros(now.0))?;
                }
                Ok(())
            }
        }
    }
}

/// The refusal of a caller that nothing let in.
pub fn authentication_required() -> Anomaly {
    Anomaly::from_code(
        crate::errors::NO_MATCHING_RULE,
        "Authentication is required",
    )
}
