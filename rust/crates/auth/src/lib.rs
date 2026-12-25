//! Native authentication, rights-based authorization, and capability admission.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod auth_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod login_step;
mod oidc;
mod password;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod policy_step;
pub mod chain;
pub mod errors;
#[cfg(any(test, feature = "test-support"))]
pub mod test_issuer;

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_crypto::{ConnectionProof, KeyDigest};
use logkeeper_contract::effects::{Monotonic, WallTime};
use rtdb_trust::{
    capability::{Chain, RootVersions},
    receipt_namespace,
    rights::Grant,
    trust_roots::{AdmittedCapability, TrustRootFreshness},
};
use rtdb_value::{
    error::{Anomaly, Result},
    labels::{LabelScope, ReaderScope},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

pub use oidc::{DeviceAuthorization, OidcConfig, OidcTransport};
pub use password::PasswordHash;
pub use rtdb_domain::tenant::AccountIncarnation;
pub use rtdb_trust::{
    authorization::{Authorized, DatabaseTarget},
    capability::{AccessTarget, Coverage, LabelCoverage},
    receipt_namespace::ReceiptNamespace,
    release::AnswerRelease,
    rights::{Right, RightSet, WritePath, WriteUse},
};

pub const CAPABILITY_CHAIN_HEADER: &str = "x-rtdb-capability-chain";

/// A configured account's admitted read of one database, which only its authenticated [`Principal`] produces.
pub struct ConfiguredRead {
    scope: ReaderScope,
}

impl ConfiguredRead {
    pub fn reader_scope(&self) -> &ReaderScope {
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
    pub fn into_answer_release(self, sampled: logkeeper_contract::effects::Tick, wall: WallTime) -> Result<AnswerRelease> {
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

pub const MAX_CAPABILITY_CHAIN_HEADER_BYTES: usize = 7168;
/// What an HTTP/2 server takes as the headers of one request. It is well above the bound of a chain, so that a chain which is
/// too long, such as one with the most and the longest pool names, reaches the server and is refused as that.
pub const MAX_REQUEST_HEADER_LIST_BYTES: u32 = 16 * 1024;
pub const ROW_VISIBILITY: &str = "row-visibility";

/// Admits a read projection that has no row visibility filter.
pub fn require_unrestricted_read(scope: &ReaderScope) -> Result<()> {
    if *scope == ReaderScope::Unrestricted {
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
    /// The position of the node's configured policy in the cell's grant-root stream, or the drift refusal.
    fn position(&self) -> Result<rtdb_domain::admission::AuthorityPosition> {
        self.roots.configured_position(self.realm.as_str(), &self.digest)
    }
}

/// A credential as text: zeroed on drop, printed as `[REDACTED]`, and never serialized.
#[derive(Clone)]
pub struct Secret(Zeroizing<String>);

impl Secret {
    pub fn new(value: impl rtdb_value::error::Wording) -> Self {
        Self(Zeroizing::new(value.worded()))
    }

    pub fn expose(&self) -> &str {
        self.0.as_str()
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[REDACTED]")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Method {
    Trust,
    Password,
    DeviceAuth,
    ClientCredentials,
}

/// Transport established by the accept loop before selecting an authentication rule.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ListenerAuth {
    #[default]
    Plain,
    Tls,
}

impl ListenerAuth {
    pub fn from_tls(encrypted: bool) -> Self {
        if encrypted { Self::Tls } else { Self::Plain }
    }

    pub fn select(self, auth: &Authenticator, user: Option<&str>, peer: Option<&str>) -> Result<Option<Method>> {
        let method = auth.method_for(user, peer);
        if matches!(method, Some(Method::Password | Method::ClientCredentials)) {
            self.require_secret_transport()?;
        }
        Ok(method)
    }

    pub fn require_secret_transport(self) -> Result<()> {
        match self {
            Self::Tls => Ok(()),
            Self::Plain => Err(Anomaly::from_code(
                errors::PLAIN_LISTENER_SECRET,
                "Password and client-credentials authentication require a TLS listener",
            )),
        }
    }

    pub async fn client_credentials(
        self, auth: &Authenticator, id: &str, secret: &str, peer: Option<&str>,
    ) -> Result<MethodOutcome> {
        self.require_secret_transport()?;
        auth.resolve_client_credentials(id, secret, peer).await
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MethodRule {
    pub method: Method,
    pub user: Option<String>,
    pub remote_address: Option<AddressBlock>,
}

impl MethodRule {
    pub fn any(method: Method) -> Self {
        Self { method, user: None, remote_address: None }
    }

    /// The rule as it reads for a caller at `address`, which is none where it is not known.
    fn seen_from(&self, address: Option<IpAddr>) -> login_step::Rule<'_> {
        use login_step::Place;
        let contains = match (&self.remote_address, address) {
            (Some(block), Some(address)) => block.contains(address),
            _ => false,
        };
        let place = match auth_step::remote_place_kind(self.remote_address.is_some(), address.is_some(), contains) {
            auth_step::RemotePlaceKind::Anywhere => Place::Anywhere,
            auth_step::RemotePlaceKind::Unknown => Place::Unknown,
            auth_step::RemotePlaceKind::Inside => Place::Inside,
            auth_step::RemotePlaceKind::Outside => Place::Outside,
        };
        login_step::Rule { user: self.user.as_deref().map(str::as_bytes), place, gives: false }
    }
}

/// An IP address or CIDR block that a rule's `remoteAddress` names; a bare address is a full /32 or /128.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct AddressBlock {
    text: String,
    network: IpAddr,
    prefix_length: u8,
}

impl AddressBlock {
    pub fn parse(text: &str) -> Result<Self> {
        let malformed = || {
            Anomaly::from_code(crate::errors::INVALID_REMOTE_ADDRESS, format!("remoteAddress must be an IP address or CIDR block: {text}"))
        };
        let (address, prefix) = match text.split_once('/') {
            Some((address, prefix)) => (address, Some(prefix)),
            None => (text, None),
        };
        // Java turns IPv4-mapped IPv6 into plain IPv4, so `::ffff:10.0.0.0/8` is 10.0.0.0/8 and `::ffff:0:0/96` is malformed.
        let network = address.parse::<IpAddr>().map_err(|_| malformed())?.to_canonical();
        let prefix_length = auth_step::resolve_prefix_length(network.is_ipv4(), prefix.map(str::as_bytes))
            .ok_or_else(malformed)?;
        Ok(Self { text: text.to_owned(), network, prefix_length })
    }

    pub fn as_str(&self) -> &str {
        &self.text
    }

    pub fn contains(&self, address: IpAddr) -> bool {
        let canonical = address.to_canonical();
        if !auth_step::address_block_family_match(self.network.is_ipv4(), canonical.is_ipv4()) {
            return false;
        }
        let prefix = u128::from(self.prefix_length);
        match (self.network, canonical) {
            (IpAddr::V4(network), IpAddr::V4(address)) =>
                login_step::in_block(u32::from(network).into(), u32::from(address).into(), 32, prefix),
            (IpAddr::V6(network), IpAddr::V6(address)) => login_step::in_block(network.into(), address.into(), 128, prefix),
            _ => false,
        }
    }
}

impl TryFrom<String> for AddressBlock {
    type Error = Anomaly;

    fn try_from(text: String) -> Result<Self> {
        Self::parse(&text)
    }
}

impl From<AddressBlock> for String {
    fn from(block: AddressBlock) -> Self {
        block.text
    }
}

/// Matches in order; an address-constrained matching user rejects an unknown address immediately.
/// A remote address that isn't an IP literal is treated as unknown.
pub fn method_for(rules: &[MethodRule], user: Option<&str>, remote_address: Option<&str>) -> Option<Method> {
    chosen(&seen_from(rules, remote_address), user)
}

fn address_of(remote_address: Option<&str>) -> Option<IpAddr> {
    remote_address.and_then(|address| address.parse().ok())
}

fn seen_from<'a>(rules: &'a [MethodRule], remote_address: Option<&str>) -> Vec<(Method, login_step::Rule<'a>)> {
    let caller = address_of(remote_address);
    rules.iter().map(|rule| (rule.method, rule.seen_from(caller))).collect()
}

/// The method of the rule that decides for `user` ([`login_step::deciding_rule`]).
fn chosen(rules: &[(Method, login_step::Rule<'_>)], user: Option<&str>) -> Option<Method> {
    let seen: Vec<_> = rules.iter().map(|(_, rule)| *rule).collect();
    let at = login_step::deciding_rule(&seen, user.map(str::as_bytes))?;
    rules.get(at).map(|(method, _)| *method)
}

#[derive(Clone, Debug)]
pub enum AuthConfig {
    Disabled,
    SingleRootUser { password: Secret },
    InsecureLocalRoot,
    /// A named user's exact database rule takes priority over its `*` default.
    UserList { users: BTreeMap<String, LocalAccount>, rules: Vec<MethodRule>, grants: Grants },
    OpenIdConnect(OidcConfig),
}

pub type Grants = BTreeMap<String, BTreeMap<String, PolicyGrant>>;

/// A configured local account: its password hash, which may change, and its incarnation, which changes only when the
/// name is given to another person.
#[derive(Clone, Debug)]
pub struct LocalAccount {
    pub password: PasswordHash,
    pub incarnation: AccountIncarnation,
}

impl LocalAccount {
    pub fn new(password: PasswordHash, incarnation: AccountIncarnation) -> Self {
        Self { password, incarnation }
    }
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

    pub fn scoped(rights: RightSet, labels: LabelScope) -> Self {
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
    fn superuser() -> Result<Self> {
        let grant = PolicyGrant::rights(RightSet::only(Right::Read).with(Right::Write)).with_control()?;
        Ok(Self::with_labels(grant, BTreeMap::new()))
    }

    /// The stable identity of every configured entry of this policy for `actor`: its `*` default and each database.
    fn grant_ids(&self, actor: &rtdb_domain::tenant::TenantSelector) -> Vec<[u8; 32]> {
        std::iter::once(("*", &self.default)).chain(self.overrides.iter().map(|(database, grant)| (database.as_str(), grant))).map(|(database, grant)| {
            rtdb_trust::actor::configured_grant(actor, database, grant.rights, &grant.labels, grant.control == DatabaseControl::Granted)
        }).collect()
    }

    fn for_account(grants: Option<&BTreeMap<String, PolicyGrant>>) -> Self {
        let mut overrides = grants.cloned().unwrap_or_default();
        let default = overrides.remove("*").unwrap_or_else(|| PolicyGrant::scoped(RightSet::NONE, LabelScope::default()));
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
                && grant.labels.reader_scope(grant.rights) == ReaderScope::Unrestricted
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

impl AuthConfig {
    fn mode_kind(&self) -> auth_step::AuthModeKind {
        match self {
            Self::Disabled => auth_step::AuthModeKind::Disabled,
            Self::SingleRootUser { .. } => auth_step::AuthModeKind::SingleRoot,
            Self::InsecureLocalRoot => auth_step::AuthModeKind::InsecureLocalRoot,
            Self::UserList { .. } => auth_step::AuthModeKind::UserList,
            Self::OpenIdConnect(_) => auth_step::AuthModeKind::OpenIdConnect,
        }
    }

    fn collect_user_list_policy_ids(
        realm: &rtdb_domain::names::CellName,
        users: &BTreeMap<String, LocalAccount>,
        grants: &BTreeMap<String, BTreeMap<String, PolicyGrant>>,
        ids: &mut Vec<[u8; 32]>,
    ) -> Result<()> {
        use rtdb_domain::tenant::TenantSelector;

        for (user, grants) in grants {
            let account = users.get(user).ok_or_else(|| Anomaly::from_code(crate::errors::USER_NAME,
                format!("The grants name '{user}', which is no listed local account")))?;
            let actor = TenantSelector::Local { realm: realm.clone(), subject: user.clone(), incarnation: account.incarnation };
            ids.extend(AccessPolicy::for_account(Some(grants)).grant_ids(&actor));
        }
        ids.extend(users.iter().map(|(user, account)| local_incarnation_id(realm, user, account.incarnation)));
        Ok(())
    }

    fn collect_oidc_policy_ids(config: &OidcConfig, ids: &mut Vec<[u8; 32]>) {
        use rtdb_domain::tenant::TenantSelector;

        for (subject, grants) in &config.grants {
            let actor = TenantSelector::Oidc { issuer: config.issuer_url.clone(), subject: subject.clone() };
            ids.extend(AccessPolicy::for_account(Some(grants)).grant_ids(&actor));
        }
    }

    /// The canonical digest of the configured access policy this configuration grants in `realm`: the sorted
    /// configured grant ids of every configured account and the incarnation of every local account. Secrets, method
    /// rules and the node do not enter it, so every node of a cell with the same grants and accounts computes the same
    /// digest, and two nodes that disagree on an account's incarnation (and so on its identity) never both hold the
    /// recorded revision. A grant to a local name the configuration does not list is refused: it would belong to whoever
    /// next holds the name.
    pub fn policy_digest(&self, realm: &rtdb_domain::names::CellName) -> Result<[u8; 32]> {
        use rtdb_domain::tenant::TenantSelector;

        let mut ids = Vec::new();
        match (auth_step::policy_digest_route(self.mode_kind()), self) {
            (auth_step::PolicyDigestRoute::Empty, _) => {}
            (auth_step::PolicyDigestRoute::Superuser, _) => {
                let root = TenantSelector::Local { realm: realm.clone(), subject: ROOT_USERNAME.to_owned(), incarnation: AccountIncarnation::ROOT };
                ids.extend(AccessPolicy::superuser()?.grant_ids(&root));
            }
            (auth_step::PolicyDigestRoute::UserList, Self::UserList { users, grants, .. }) => {
                Self::collect_user_list_policy_ids(realm, users, grants, &mut ids)?;
            }
            (auth_step::PolicyDigestRoute::OpenIdConnect, Self::OpenIdConnect(config)) => {
                Self::collect_oidc_policy_ids(config, &mut ids);
            }
            _ => {}
        }
        ids.sort_unstable();
        Ok(hash_policy_ids(&ids))
    }

    /// The configured access policy of `actor` in `realm`, if this configuration names that account: for a local account,
    /// the same name at the same incarnation, so a name given to another person leaves nothing its predecessor recorded
    /// covered by the new grants.
    fn account_policy(&self, realm: &rtdb_domain::names::CellName, actor: &rtdb_domain::tenant::TenantSelector) -> Result<Option<AccessPolicy>> {
        use rtdb_domain::tenant::TenantSelector;

        let (actor_kind, realm_eq, subject_is_root, incarnation_is_root, user_match, issuer_eq) = match actor {
            TenantSelector::Local { realm: named, subject, incarnation } => {
                let user_match = match self {
                    Self::UserList { users, .. } => users.get(subject).is_some_and(|a| a.incarnation == *incarnation),
                    _ => false,
                };
                (auth_step::ActorKind::Local, named == realm, subject == ROOT_USERNAME, *incarnation == AccountIncarnation::ROOT, user_match, false)
            }
            TenantSelector::Oidc { issuer, .. } => {
                let issuer_eq = match self {
                    Self::OpenIdConnect(config) => *issuer == config.issuer_url,
                    _ => false,
                };
                (auth_step::ActorKind::Oidc, false, false, false, false, issuer_eq)
            }
            _ => (auth_step::ActorKind::Other, false, false, false, false, false),
        };
        let lookup = auth_step::account_policy_kind(
            self.mode_kind(), actor_kind, realm_eq, subject_is_root, incarnation_is_root, user_match, issuer_eq,
        );
        self.resolve_account_policy(lookup, actor)
    }

    fn resolve_account_policy(
        &self,
        lookup: auth_step::AccountPolicyLookup,
        actor: &rtdb_domain::tenant::TenantSelector,
    ) -> Result<Option<AccessPolicy>> {
        use rtdb_domain::tenant::TenantSelector;

        Ok(match (lookup, self, actor) {
            (auth_step::AccountPolicyLookup::Superuser, _, _) => Some(AccessPolicy::superuser()?),
            (auth_step::AccountPolicyLookup::UserGrant, Self::UserList { grants, .. }, TenantSelector::Local { subject, .. }) => {
                grants.get(subject).map(|grants| AccessPolicy::for_account(Some(grants)))
            }
            (auth_step::AccountPolicyLookup::OidcGrant, Self::OpenIdConnect(config), TenantSelector::Oidc { subject, .. }) => {
                config.grants.get(subject).map(|grants| AccessPolicy::for_account(Some(grants)))
            }
            _ => None,
        })
    }
}

fn hash_policy_ids(ids: &[[u8; 32]]) -> [u8; 32] {
    let mut hash = Sha256::new_with_prefix(b"rtdb.authz/configured-policy/v1\0");
    hash.update((ids.len() as u64).to_be_bytes());
    for id in ids {
        hash.update(id);
    }
    hash.finalize().into()
}

/// The cell's effective configured policy, admitted only as the verified preimage of the configured revision the
/// grant-root stream recorded: it decides whether a configured or development grant still gives Write on one database.
pub struct RecordedConfiguredPolicy {
    config: Arc<AuthConfig>,
    realm: rtdb_domain::names::CellName,
    database: String,
}

impl RecordedConfiguredPolicy {
    /// Refuses with the definite configuration drift identity unless `config` digests to the `recorded` revision.
    pub fn verified(config: Arc<AuthConfig>, realm: rtdb_domain::names::CellName, database: String, recorded: &[u8; 32]) -> Result<Self> {
        if config.policy_digest(&realm)? != *recorded {
            return Err(Anomaly::from_code(rtdb_trust::errors::CONFIGURATION_DRIFT,
                "The node's configured access policy differs from the cell's recorded revision"));
        }
        Ok(Self { config, realm, database })
    }
}

impl rtdb_trust::authorization::RecordedWriteCoverage for RecordedConfiguredPolicy {
    fn covers_write(&self, actor: &rtdb_domain::tenant::TenantSelector, labels: &[Vec<u8>]) -> bool {
        let Ok(Some(policy)) = self.config.account_policy(&self.realm, actor) else { return false };
        let grant = policy.grant_on(&self.database);
        let (all, each) = match &grant.labels {
            LabelCoverage::All => (true, true),
            LabelCoverage::Only(scope) => (false, labels.iter().all(|label| scope.write.contains(label))),
        };
        login_step::covers_write(grant.rights.contains(Right::Write), all, each)
    }
}

enum Authentication {
    Disabled,
    SingleRootUser {
        password: Secret,
    },
    InsecureLocalRoot,
    UserList {
        users: BTreeMap<String, LocalAccount>,
        rules: Vec<MethodRule>,
        grants: Grants,
        passwords: password::PasswordAdmission,
    },
    OpenIdConnect(Arc<oidc::Provider>),
}

pub struct Authenticator {
    authentication: Authentication,
    memory: Arc<MemoryBudget>,
    cell: Option<Arc<CellPolicy>>,
}

pub const ROOT_USERNAME: &str = "rtdb";

impl Authenticator {
    /// A node outside any cell, which only tests open: every serving node is placed in a cell
    /// ([`Self::open_in_cell`]). Discovery completes before returning; no task or runtime is started by this factory.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn open(
        config: AuthConfig,
        memory: Arc<MemoryBudget>,
        monotonic: Arc<dyn Monotonic>,
        oidc: Option<OidcTransport>,
    ) -> Result<Arc<Self>> {
        Self::open_with(config, memory, monotonic, oidc, None).await
    }

    /// The authenticator of a node serving `realm`: each configured decision holds only while the node's configured
    /// policy digest is the cell's latest revision recorded in the grant-root stream `roots` observes, and each
    /// configured write records its provenance at that revision's position.
    pub async fn open_in_cell(
        config: AuthConfig,
        memory: Arc<MemoryBudget>,
        monotonic: Arc<dyn Monotonic>,
        oidc: Option<OidcTransport>,
        realm: rtdb_domain::names::CellName,
        roots: Arc<dyn TrustRootLookup>,
    ) -> Result<Arc<Self>> {
        let digest = config.policy_digest(&realm)?;
        Self::open_with(config, memory, monotonic, oidc, Some(Arc::new(CellPolicy { realm, digest, roots }))).await
    }

    async fn open_with(
        config: AuthConfig,
        memory: Arc<MemoryBudget>,
        monotonic: Arc<dyn Monotonic>,
        oidc: Option<OidcTransport>,
        cell: Option<Arc<CellPolicy>>,
    ) -> Result<Arc<Self>> {
        let authentication = match config {
            AuthConfig::Disabled => Authentication::Disabled,
            AuthConfig::SingleRootUser { password } => Authentication::SingleRootUser { password },
            AuthConfig::InsecureLocalRoot => Authentication::InsecureLocalRoot,
            AuthConfig::UserList { users, rules, grants } => {
                let passwords = password::PasswordAdmission::new(users.values().map(|account| &account.password), monotonic)?;
                Authentication::UserList { users, rules, grants, passwords }
            }
            AuthConfig::OpenIdConnect(config) => {
                Authentication::OpenIdConnect(oidc::Provider::open(config, Arc::clone(&memory), monotonic, oidc).await?)
            }
        };
        Ok(Arc::new(Self { authentication, memory, cell }))
    }

    pub fn method_for(&self, user: Option<&str>, remote_address: Option<&str>) -> Option<Method> {
        chosen(&self.login_rules(remote_address), user)
    }

    /// The login rules in their order, as they read for a caller at this address. A form without rules of its own has at most one.
    fn login_rules(&self, remote_address: Option<&str>) -> Vec<(Method, login_step::Rule<'_>)> {
        use login_step::Place;
        let every = |method, place| vec![(method, login_step::Rule { user: None, place, gives: false })];
        match &self.authentication {
            Authentication::Disabled => Vec::new(),
            Authentication::SingleRootUser { .. } => every(Method::Password, Place::Anywhere),
            Authentication::InsecureLocalRoot => {
                let near = address_of(remote_address).is_some_and(|address| address.to_canonical().is_loopback());
                every(Method::Trust, if near { Place::Inside } else { Place::Outside })
            }
            Authentication::UserList { rules, .. } => seen_from(rules, remote_address),
            Authentication::OpenIdConnect(provider) => seen_from(&provider.rules, remote_address),
        }
    }

    /// Who a login lets in, asked last and in one place for every method ([`login_step::lets_in`]).
    fn let_in<T>(&self, login: Login<T>, name: fn(&T) -> &str) -> Result<(T, Entry)> {
        let Login { who, entry, from } = login;
        if self.lets_in(&entry, name(&who), from.as_deref()) {
            return Ok((who, entry));
        }
        if entry.by != Method::Trust {
            tracing::warn!(
                account = name(&who), method = ?entry.by,
                "A login was proved and refused: the first login rule for this account, and that for the name that was typed, must \
                 give this method. For an OIDC account the `user` of a rule is the `sub` of the provider",
            );
        }
        let asked = entry.asked.as_deref().unwrap_or_default();
        Err(match entry.by {
            Method::Password => password_failed(asked),
            Method::ClientCredentials => client_failed(asked),
            Method::Trust | Method::DeviceAuth => authentication_required(),
        })
    }

    fn lets_in(&self, entry: &Entry, who: &str, from: Option<&str>) -> bool {
        let rules: Vec<_> = self.login_rules(from).into_iter()
            .map(|(method, rule)| login_step::Rule { gives: method == entry.by, ..rule })
            .collect();
        // A client is known by its id, which is no user name that a rule could be for.
        let typed = entry.asked.as_deref().filter(|_| entry.by != Method::ClientCredentials);
        login_step::lets_in(&rules, typed.map(str::as_bytes), who.as_bytes())
    }

    /// Whether a session of `principal` may be taken up from `remote_address`: the login rules let the same login in from there.
    /// A principal that holds its rights by its key alone, or that the embedding owns, came in by no login rule.
    pub fn admits_from(&self, principal: &Principal, remote_address: Option<&str>) -> Result<()> {
        let entry = match &principal.authority {
            Authority::Configured { entry, .. } => entry.as_ref(),
            Authority::Capability { bearer: ChainBearer::Account(account), .. } => account.entry.as_ref(),
            Authority::Capability { bearer: ChainBearer::KeyOnly, .. } => None,
        };
        match (entry, principal.user_id()) {
            (Some(entry), Some(who)) if !self.lets_in(entry, who, remote_address) => Err(authentication_required()),
            _ => Ok(()),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    fn configured_user_names(&self) -> impl Iterator<Item = &str> {
        let (root, users) = match &self.authentication {
            Authentication::Disabled | Authentication::OpenIdConnect(_) => (None, None),
            Authentication::UserList { users, .. } => (None, Some(users)),
            Authentication::SingleRootUser { .. } | Authentication::InsecureLocalRoot => (Some(ROOT_USERNAME), None),
        };
        root.into_iter().chain(users.into_iter().flat_map(|users| users.keys().map(String::as_str)))
    }

    /// Whether the configured accounts are one, and only its password names it. A capability chain can still name
    /// another caller, so a listener that admits chains never serves one caller alone.
    pub fn has_one_account(&self) -> bool {
        match &self.authentication {
            Authentication::SingleRootUser { .. } => true,
            Authentication::UserList { users, rules, .. } =>
                users.len() == 1 && rules.iter().all(|rule| rule.method != Method::Trust),
            Authentication::Disabled | Authentication::InsecureLocalRoot | Authentication::OpenIdConnect(_) => false,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn known_users(&self) -> Vec<String> {
        self.configured_user_names().map(str::to_owned).collect()
    }

    pub fn is_superuser(&self, user: &str) -> bool {
        let root_alone = matches!(self.authentication, Authentication::SingleRootUser { .. } | Authentication::InsecureLocalRoot);
        policy_step::is_root(root_alone, user, ROOT_USERNAME)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn trust_outcome(&self, user: Option<&str>, remote_address: Option<&str>) -> Result<MethodOutcome> {
        match self.method_for(user, remote_address) {
            Some(Method::Trust) => self.name_trusted(user, remote_address),
            None => Ok(MethodOutcome::NoRule),
            Some(_) => Err(authentication_required()),
        }
    }

    /// Produces the account name after a listener has selected Trust.
    pub fn name_trusted(&self, user: Option<&str>, remote_address: Option<&str>) -> Result<MethodOutcome> {
        let name = match (user, &self.authentication) {
            (Some(user), _) => user,
            (None, Authentication::InsecureLocalRoot) => ROOT_USERNAME,
            (None, _) => return Err(authentication_required()),
        };
        Ok(MethodOutcome::Named(Login::new(UserName::new(name)?, Method::Trust, user, remote_address)))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn resolve_password(
        &self,
        user: &str,
        password: &str,
        remote_address: Option<&str>,
    ) -> Result<MethodOutcome> {
        match self.method_for(Some(user), remote_address) {
            Some(Method::Trust) => self.name_trusted(Some(user), remote_address),
            Some(Method::Password) => self.password_login(user, password, remote_address).await,
            Some(_) => Err(authentication_required()),
            None => Ok(MethodOutcome::NoRule),
        }
    }

    /// Proves the account `user` by its password, for a listener that selected this method for that name.
    pub async fn password_login(&self, user: &str, password: &str, remote_address: Option<&str>) -> Result<MethodOutcome> {
        let account = self.prove_password(user, password).await?;
        Ok(MethodOutcome::Proved(Login::new(account, Method::Password, Some(user), remote_address)))
    }

    pub async fn resolve_client_credentials(
        &self,
        id: &str,
        secret: &str,
        remote_address: Option<&str>,
    ) -> Result<MethodOutcome> {
        match &self.authentication {
            Authentication::OpenIdConnect(provider) => {
                let account = provider.authenticate_client_credentials(id, secret).await?;
                Ok(MethodOutcome::Proved(Login::new(account, Method::ClientCredentials, Some(id), remote_address)))
            }
            _ => Err(Anomaly::from_code(crate::errors::CLIENT_CREDENTIALS_UNSUPPORTED, "Authenticator does not support client credentials")),
        }
    }

    /// The fixed owner made available to the embedding by explicit development configuration.
    pub fn authenticate_default_trust(&self) -> Result<Arc<Principal>> {
        match self.authentication {
            Authentication::InsecureLocalRoot => self.configured_with_proof(
                AccountIdentity::root()?, AccountProof::EmbeddedOwner, None, None,
            ),
            _ => Err(authentication_required()),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn configured(&self, account: ProvedAccount) -> Result<Arc<Principal>> { self.configured_proved(account) }

    #[cfg(any(test, feature = "test-support"))]
    pub fn configured_named(&self, name: UserName) -> Result<Arc<Principal>> { self.configured_trusted(name, None) }

    fn configured_proved(&self, account: ProvedAccount) -> Result<Arc<Principal>> {
        self.configured_with_proof(account.identity, AccountProof::Proved, account.refresh, account.entry)
    }

    fn configured_trusted(&self, name: UserName, entry: Option<Entry>) -> Result<Arc<Principal>> {
        let incarnation = self.local_incarnation(name.as_str());
        self.configured_with_proof(AccountIdentity::Local { name, incarnation }, AccountProof::Named, None, entry)
    }

    /// The incarnation the node's configuration gives the local account `name`, if it lists it.
    fn local_incarnation(&self, name: &str) -> Option<AccountIncarnation> {
        match &self.authentication {
            Authentication::SingleRootUser { .. } | Authentication::InsecureLocalRoot if name == ROOT_USERNAME =>
                Some(AccountIncarnation::ROOT),
            Authentication::UserList { users, .. } => users.get(name).map(|account| account.incarnation),
            _ => None,
        }
    }

    fn configured_with_proof(
        &self, account: AccountIdentity, proof: AccountProof, refresh: Option<Arc<oidc::Credentials>>, entry: Option<Entry>,
    ) -> Result<Arc<Principal>> {
        let policy = match (&self.authentication, &account) {
            (Authentication::SingleRootUser { .. } | Authentication::InsecureLocalRoot, AccountIdentity::Local { name: user, .. })
                if self.is_superuser(user.as_str()) => AccessPolicy::superuser()?,
            (Authentication::UserList { grants, .. }, AccountIdentity::Local { name: user, .. }) => {
                AccessPolicy::for_account(grants.get(user.as_str()))
            }
            (Authentication::OpenIdConnect(provider), account) => provider.configured_policy(account),
            _ => AccessPolicy::for_account(None),
        };
        Principal::admit(Authority::Configured { account, policy, proof, refresh, cell: self.cell.clone(), entry }, &self.memory)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn admit_capability_chain(
        &self,
        raw: &[u8],
        proof: ConnectionProof,
        bearer: ChainBearer,
        roots: &Arc<TrustRootFreshness>,
        now: WallTime,
    ) -> Result<Arc<Principal>> {
        let proved_key = proof.key().ok_or_else(invalid_capability)?;
        let chain = decode_chain(raw)?;
        let admitted = roots.admit(&chain, proved_key, now)?;
        self.build_capability_principal(bearer, admitted)
    }

    pub async fn admit_capability_chain_with_lookup(
        &self,
        raw: &[u8],
        proof: ConnectionProof,
        bearer: ChainBearer,
        lookup: &dyn TrustRootLookup,
        now: WallTime,
    ) -> Result<Arc<Principal>> {
        let proved_key = proof.key().ok_or_else(invalid_capability)?;
        let chain = decode_chain(raw)?;
        let roots = lookup.roots_for(chain.cell().as_str(), RootVersions::naming(chain.root(), chain.root_version())).await?;
        if let ChainBearer::Account(ProvedAccount { identity, refresh: Some(credentials), .. }) = &bearer {
            credentials.revalidate(identity.subject()).await?;
        }
        let admitted = roots.admit(&chain, proved_key, now)?;
        self.build_capability_principal(bearer, admitted)
    }

    /// Admits a login from the matched rule's [`MethodOutcome`], an optional capability chain,
    /// and the transport's non-optional [`ConnectionProof`] (N-7). The login rules must let in the name that was proved.
    ///
    /// A chain on `ConnectionProof::Anonymous` is refused before the verifier runs.
    /// `Proved` + chain yields account-capability authority; `Named | NoRule` + chain yields
    /// key-only authority; no chain yields configured authority for `Proved | Named` and
    /// refuses `NoRule` with `ForbiddenKind::NoMatchingRule`.
    pub async fn admit_login(
        &self,
        outcome: MethodOutcome,
        chain: Option<&[u8]>,
        proof: ConnectionProof,
        roots: Option<&dyn TrustRootLookup>,
        now: Timestamp,
    ) -> Result<Arc<Principal>> {
        use login_step::Admitted;
        let bearer = match login_step::admitted(outcome.shown(), chain.is_some(), proof.is_keyed(), roots.is_some()) {
            Admitted::Configured => return self.admit_configured(outcome),
            Admitted::ChainOfAccount => match outcome {
                MethodOutcome::Proved(login) => ChainBearer::Account(self.let_account_in(login)?),
                MethodOutcome::Named(_) | MethodOutcome::NoRule => return Err(authentication_required()),
            },
            Admitted::ChainOfKey => ChainBearer::KeyOnly,
            Admitted::NoKey => return Err(chain_requires_key()),
            Admitted::NoRoots => return Err(invalid_capability()),
            Admitted::Nobody => return Err(authentication_required()),
        };
        let (Some(raw), Some(roots)) = (chain, roots) else { return Err(invalid_capability()) };
        self.admit_capability_chain_with_lookup(raw, proof, bearer, roots, WallTime::from_micros(now.0)).await
    }

    pub fn admit_configured(&self, outcome: MethodOutcome) -> Result<Arc<Principal>> {
        match outcome {
            MethodOutcome::Proved(login) => self.configured_proved(self.let_account_in(login)?),
            MethodOutcome::Named(login) => {
                let (name, entry) = self.let_in(login, UserName::as_str)?;
                self.configured_trusted(name, Some(entry))
            }
            MethodOutcome::NoRule => Err(authentication_required()),
        }
    }

    fn let_account_in(&self, login: Login<ProvedAccount>) -> Result<ProvedAccount> {
        let (account, entry) = self.let_in(login, ProvedAccount::subject)?;
        Ok(ProvedAccount { entry: Some(entry), ..account })
    }

    fn build_capability_principal(
        &self,
        bearer: ChainBearer,
        capability: AdmittedCapability,
    ) -> Result<Arc<Principal>> {
        match bearer {
            ChainBearer::Account(account) => Principal::account_capability(account, capability, &self.memory),
            ChainBearer::KeyOnly => Principal::keyed(capability, &self.memory),
        }
    }

    fn auth_mode_kind(&self) -> auth_step::AuthModeKind {
        match &self.authentication {
            Authentication::Disabled => auth_step::AuthModeKind::Disabled,
            Authentication::SingleRootUser { .. } => auth_step::AuthModeKind::SingleRoot,
            Authentication::InsecureLocalRoot => auth_step::AuthModeKind::InsecureLocalRoot,
            Authentication::UserList { .. } => auth_step::AuthModeKind::UserList,
            Authentication::OpenIdConnect(_) => auth_step::AuthModeKind::OpenIdConnect,
        }
    }

    async fn prove_user_list_password(
        users: &BTreeMap<String, LocalAccount>,
        passwords: &password::PasswordAdmission,
        user: &str,
        password: &str,
    ) -> Result<ProvedAccount> {
        let listed = users.get(user);
        // A name that is not listed costs a check too, so the time of the answer does not tell which names are.
        let Some(checked) = listed.or_else(|| users.values().next()) else { return Err(password_failed(user)) };
        let verified = passwords.verify(&checked.password, password).await?;
        if auth_step::user_list_password_admits(listed.is_some(), verified)
            && let Some(account) = listed
        {
            let identity = AccountIdentity::Local { name: UserName::new(user)?, incarnation: Some(account.incarnation) };
            return Ok(ProvedAccount { identity, refresh: None, entry: None });
        }
        Err(password_failed(user))
    }

    /// Checks a password and no login rule. A listener asks [`Self::password_login`].
    async fn prove_password(&self, user: &str, password: &str) -> Result<ProvedAccount> {
        match (auth_step::password_auth_route(self.auth_mode_kind()), &self.authentication) {
            (auth_step::PasswordAuthRoute::SingleRoot, Authentication::SingleRootUser { password: configured }) => {
                let expected = Sha256::digest(configured.expose().as_bytes());
                let supplied = Sha256::digest(password.as_bytes());
                if auth_step::single_root_password_admits(bool::from(expected.as_slice().ct_eq(supplied.as_slice())), user == ROOT_USERNAME) {
                    Ok(ProvedAccount { identity: AccountIdentity::root()?, refresh: None, entry: None })
                } else {
                    Err(password_failed(user))
                }
            }
            (auth_step::PasswordAuthRoute::UserList, Authentication::UserList { users, passwords, .. }) => {
                Self::prove_user_list_password(users, passwords, user, password).await
            }
            (auth_step::PasswordAuthRoute::OpenIdConnect, Authentication::OpenIdConnect(provider)) => {
                provider.authenticate_password(user, password).await
            }
            _ => Err(password_failed(user)),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn verify_password(&self, user: &str, password: &str) -> Result<Arc<Principal>> {
        self.configured_proved(self.prove_password(user, password).await?)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn verify_client_credentials(&self, client_id: &str, client_secret: &str) -> Result<Arc<Principal>> {
        match &self.authentication {
            Authentication::OpenIdConnect(provider) =>
                self.configured_proved(provider.authenticate_client_credentials(client_id, client_secret).await?),
            _ => Err(Anomaly::from_code(crate::errors::CLIENT_CREDENTIALS_UNSUPPORTED, "Authenticator does not support client credentials")),
        }
    }

    /// Starts a device authorization for a caller that typed `user`. Whoever answers the provider can be somebody else, so the
    /// login that comes of it is judged by the name that is proved then.
    pub async fn start_device_auth(&self, user: &str, remote_address: Option<&str>) -> Result<DeviceAuthorization> {
        match &self.authentication {
            Authentication::OpenIdConnect(provider) => provider.device(user, remote_address).await,
            _ => Err(Anomaly::from_code(crate::errors::DEVICE_AUTH_UNSUPPORTED, "Authenticator does not support device authorization")),
        }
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

pub fn require_chain_key(proof: ConnectionProof) -> Result<()> {
    if proof.is_keyed() {
        return Ok(());
    }
    Err(chain_requires_key())
}

fn client_failed(id: &str) -> Anomaly {
    Anomaly::from_code(errors::FAILED, format!("Client credentials authentication failed for client: {id}"))
}

fn chain_requires_key() -> Anomaly {
    Anomaly::from_code(errors::CHAIN_REQUIRES_KEY, "A capability chain requires a TLS client key proof")
}

fn decode_chain(raw: &[u8]) -> Result<Chain> {
    if raw.len() > MAX_CAPABILITY_CHAIN_HEADER_BYTES {
        return Err(invalid_capability());
    }
    Chain::decode_cbor(raw)
        .or_else(|_| Chain::decode_base64url(raw))
        .map_err(|_| invalid_capability())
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
    /// ([`AuthConfig::policy_digest`]).
    Local { name: UserName, incarnation: Option<AccountIncarnation> },
}

impl AccountIdentity {
    /// The single root account.
    fn root() -> Result<Self> {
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

/// An account returned by credential verification, with its provider proof lifetime.
#[derive(Clone)]
pub struct ProvedAccount {
    identity: AccountIdentity,
    refresh: Option<Arc<oidc::Credentials>>,
    /// The login that the rules let in, or none before they did.
    entry: Option<Entry>,
}

/// By which method a login was made and the name it was asked for: what the login rules are read for.
#[derive(Clone, Debug)]
struct Entry {
    by: Method,
    asked: Option<String>,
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
    fn subject(&self) -> &str { self.identity.subject() }
}

/// What one login showed: who, by which method, the name it was asked for and the address it came from. It lets nobody in by
/// itself: [`Authenticator::admit_login`] and [`Authenticator::admit_configured`] read the login rules over it, and nothing else
/// makes a principal of it.
#[derive(Clone, Debug)]
pub struct Login<T> {
    who: T,
    entry: Entry,
    from: Option<String>,
}

impl<T> Login<T> {
    fn new(who: T, by: Method, asked: Option<&str>, from: Option<&str>) -> Self {
        Self { who, entry: Entry { by, asked: asked.map(str::to_owned) }, from: from.map(str::to_owned) }
    }

    pub fn who(&self) -> &T { &self.who }
}

#[derive(Clone, Debug)]
pub enum MethodOutcome {
    Proved(Login<ProvedAccount>),
    Named(Login<UserName>),
    NoRule,
}

impl MethodOutcome {
    fn shown(&self) -> login_step::Shown {
        match self {
            Self::Proved(_) => login_step::Shown::Account,
            Self::Named(_) => login_step::Shown::Name,
            Self::NoRule => login_step::Shown::Nothing,
        }
    }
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
        refresh: Option<Arc<oidc::Credentials>>,
        cell: Option<Arc<CellPolicy>>,
        entry: Option<Entry>,
    },
    Capability {
        bearer: ChainBearer,
        capability: AdmittedCapability,
    },
}

#[derive(Clone, Copy)]
enum AccountProof {
    Named,
    Proved,
    EmbeddedOwner,
}

impl Authority {
    /// The namespace this authority's keyed writes are decided under: its stable actor's (a local account's name and
    /// incarnation, an issuer-qualified OIDC subject, a capability's stable member key in its cell; a configured account
    /// named without proof is that account), or, for a capability that names no stable member, its root and subject
    /// key. No right, label, grant, credential or database enters it.
    fn receipt_namespace(&self) -> ReceiptNamespace {
        use receipt_namespace::Owner;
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
        receipt_namespace::of(owner)
    }
}

/// The policy-digest entry binding local account `user` of `realm` to its incarnation.
fn local_incarnation_id(realm: &rtdb_domain::names::CellName, user: &str, incarnation: AccountIncarnation) -> [u8; 32] {
    let mut hash = Sha256::new_with_prefix(b"rtdb.authz/local-account-incarnation/v1\0");
    for text in [realm.as_str(), user] {
        hash.update((text.len() as u64).to_be_bytes());
        hash.update(text.as_bytes());
    }
    hash.update(incarnation.as_bytes());
    hash.finalize().into()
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
                let entry = auth_step::key_range_memory_bytes(range.start().len(), range.end().map_or(0, <[u8]>::len));
                bytes.saturating_add(entry)
            }),
            Coverage::Database { birth_key, labels, .. } => {
                let label_bytes = match labels {
                    LabelCoverage::All => 0,
                    LabelCoverage::Only(scope) => scope
                        .read
                        .iter()
                        .chain(scope.write.iter())
                        .fold(0usize, |bytes, label| bytes.saturating_add(auth_step::label_entry_memory_bytes(label.capacity()))),
                };
                birth_key.capacity().saturating_add(label_bytes)
            }
        }
    }

    fn authority_heap_bytes(authority: &Authority) -> usize {
        match authority {
            Authority::Configured { account, policy, entry, .. } => auth_step::configured_heap_bytes(
                account.memory_bytes(),
                policy.memory_bytes(),
                entry.as_ref().map_or(0, Entry::memory_bytes),
            ),
            Authority::Capability { bearer, capability } => {
                let bearer_bytes = match bearer {
                    ChainBearer::Account(account) => auth_step::configured_heap_bytes(
                        account.identity.memory_bytes(),
                        0,
                        account.entry.as_ref().map_or(0, Entry::memory_bytes),
                    ),
                    ChainBearer::KeyOnly => 0,
                };
                auth_step::capability_heap_bytes(
                    bearer_bytes,
                    Self::coverage_memory_bytes(capability.coverage()),
                    capability.signed_chain().len(),
                )
            }
        }
    }

    fn admit(authority: Authority, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let heap = Self::authority_heap_bytes(&authority);
        let bytes = auth_step::principal_allocation_bytes(heap, std::mem::size_of::<Self>()).ok_or_else(|| {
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
    pub fn reader_scope(&self, database: &str) -> ReaderScope {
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
        if login_step::over_whole_database(self.tenant_member().is_some(), rights.contains(Right::Erase), all_labels) {
            return Ok(());
        }
        Err(Anomaly::from_code(crate::errors::DATABASE_NOT_GRANTED, "Erasure requires authority over the whole database"))
    }

    pub fn decision_visibility(&self, database: &str) -> rtdb_value::labels::DecisionVisibility {
        let rights = self.capability().map_or_else(|| self.rights_on(database), AdmittedCapability::rights);
        self.labels_on(database).decision_visibility(rights)
    }

    /// Admits every right in `needed` under one configured grant, and returns the visibility the caller must enforce.
    /// An empty set admits nothing.
    pub fn authorize_scoped(&self, database: &str, needed: impl Into<RightSet>) -> Result<ReaderScope> {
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
            if login_step::over_whole_database(true, grant.control == DatabaseControl::Granted, grant.labels == LabelCoverage::All) {
                return Ok(());
            }
        }
        Err(Anomaly::from_code(crate::errors::DATABASE_NOT_GRANTED, "Database control is required"))
    }

    /// Admits a configured right for an operation with no row visibility filter.
    pub fn authorize_whole(&self, database: &str, right: Right) -> Result<()> {
        require_unrestricted_read(&self.authorize_scoped(database, right)?)
    }

    /// The provenance a configured write Permit on `database` records: the proved account (a named development
    /// account as its development origin) and the stable id of the configured entry deciding `database`, at the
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
                PermitOrigin::Configured { actor, grant }
            }
            AccountProof::Named => {
                let AccountIdentity::Local { name, incarnation: Some(incarnation) } = account else {
                    return Err(authentication_required());
                };
                let (name, incarnation) = (name.as_str().to_owned(), *incarnation);
                let named = rtdb_domain::tenant::TenantSelector::Local { realm: cell.realm.clone(), subject: name.clone(), incarnation };
                let rule = policy.grant_id_on(&named, database);
                PermitOrigin::Development { realm: cell.realm.clone(), name, incarnation, rule }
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

fn invalid_capability() -> Anomaly {
    Anomaly::from_code(crate::errors::CAPABILITY, "The capability cannot be admitted")
}

fn authentication_required() -> Anomaly {
    Anomaly::from_code(
        crate::errors::NO_MATCHING_RULE,
        "Authentication is required",
    )
}

fn password_failed(user: &str) -> Anomaly {
    Anomaly::from_code(
        crate::errors::FAILED,
        format!("password authentication failed for user: {user}"),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rtdb_crypto::{PublicKey, signed::Signed};
    use logkeeper_contract::effects::Monotonic;
    use rtdb_trust::{
        admin::{Held, RootRegisterWrite, SignerRegisterWrite, Successor, TrustRootAdmin},
        capability::{DUE_TICKET_MICROS, Leaf, PoolRoots, PoolSigner, PoolSignerSlot, RootCeiling, RootRule, RootSet, RootTransition, SignerCustody},
    };
    use rtdb_domain::names::{CellName, PoolName, RootId};

    use super::*;

    /// The listed local account `name` at `incarnation`.
    fn listed(name: &str, incarnation: u8) -> BTreeMap<String, LocalAccount> {
        let hash = PasswordHash::BCrypt("$2y$04$bZE2x3EFl5/PyaiWqtN86.5/DQFsDWoUnWAyEPpiT6oJDUpWxzhq.".into());
        [(name.to_owned(), LocalAccount::new(hash, AccountIncarnation::new([incarnation; 16]).unwrap()))].into()
    }

    #[test]
    fn a_configured_grant_id_names_the_deciding_entry() {
        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let alice = rtdb_domain::tenant::TenantSelector::Local { realm, subject: "alice".into(), incarnation: AccountIncarnation::from_bytes([1; 16]) };
        let read = PolicyGrant::rights(RightSet::only(Right::Read));
        let policy = AccessPolicy::with_labels(read.clone(), [("orders".to_owned(), read.clone().with_control().unwrap())].into());
        let default = policy.grant_id_on(&alice, "other");
        assert_eq!(default, policy.grant_id_on(&alice, "third"));
        assert_eq!(default, rtdb_trust::actor::configured_grant(&alice, "*", RightSet::only(Right::Read), &LabelCoverage::All, false));
        let orders = policy.grant_id_on(&alice, "orders");
        assert_ne!(orders, default);
        assert_eq!(orders, rtdb_trust::actor::configured_grant(&alice, "orders", RightSet::only(Right::Read), &LabelCoverage::All, true));
    }

    #[test]
    fn the_configured_policy_digest_names_every_grant_and_nothing_else() {
        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let read = PolicyGrant::rights(RightSet::only(Right::Read));
        let list = |grants: Grants, users: BTreeMap<String, LocalAccount>, rules: Vec<MethodRule>| AuthConfig::UserList { users, rules, grants };
        let grants = |rights: RightSet| -> Grants {
            [("alice".to_owned(), [("*".to_owned(), read.clone()), ("orders".to_owned(), PolicyGrant::rights(rights))].into())].into()
        };
        assert_eq!(list(grants(RightSet::only(Right::Read)), BTreeMap::new(), Vec::new()).policy_digest(&realm).unwrap_err().code, errors::USER_NAME,
            "a grant names a listed account, never a name someone may hold later");
        let base = list(grants(RightSet::only(Right::Read)), listed("alice", 1), Vec::new()).policy_digest(&realm).unwrap();
        assert_eq!(base, list(grants(RightSet::only(Right::Read)), listed("alice", 1), Vec::new()).policy_digest(&realm).unwrap());
        assert_ne!(base, list(grants(RightSet::only(Right::Read).with(Right::Write)), listed("alice", 1), Vec::new()).policy_digest(&realm).unwrap(),
            "a changed grant is a new revision");
        let other = CellName::try_from("other".to_owned()).unwrap();
        assert_ne!(base, list(grants(RightSet::only(Right::Read)), listed("alice", 1), Vec::new()).policy_digest(&other).unwrap(),
            "the digest is realm-scoped");
        let removed: Grants = [("alice".to_owned(), [("*".to_owned(), read.clone())].into())].into();
        assert_ne!(base, list(removed, listed("alice", 1), Vec::new()).policy_digest(&realm).unwrap(), "a removed grant is a new revision");
        assert_eq!(AuthConfig::Disabled.policy_digest(&realm).unwrap(), list(Grants::new(), BTreeMap::new(), Vec::new()).policy_digest(&realm).unwrap(),
            "no configured account grants nothing either way");
        assert_eq!(AuthConfig::InsecureLocalRoot.policy_digest(&realm).unwrap(),
            AuthConfig::SingleRootUser { password: Secret::new("one") }.policy_digest(&realm).unwrap(),
            "secrets do not enter the digest");
        let alice = |password: &str, incarnation: u8| -> BTreeMap<String, LocalAccount> {
            [("alice".to_owned(), LocalAccount::new(PasswordHash::bcrypt(password).unwrap(), AccountIncarnation::new([incarnation; 16]).unwrap()))].into()
        };
        let first = list(grants(RightSet::only(Right::Read)), alice("one", 1), Vec::new()).policy_digest(&realm).unwrap();
        assert_eq!(first, list(grants(RightSet::only(Right::Read)), alice("two", 1), Vec::new()).policy_digest(&realm).unwrap(),
            "a password change is no new revision");
        assert_ne!(first, list(grants(RightSet::only(Right::Read)), alice("one", 2), Vec::new()).policy_digest(&realm).unwrap(),
            "a reassigned account is a new revision, so nodes that disagree on an incarnation never share one");
    }

    #[derive(Debug)]
    struct RecordedPolicy(Mutex<[u8; 32]>);

    #[async_trait]
    impl TrustRootLookup for RecordedPolicy {
        async fn roots_for(&self, _: &str, _: RootVersions) -> Result<Arc<TrustRootFreshness>> {
            unreachable!("configured access reads no capability roots")
        }

        fn configured_position(&self, cell: &str, digest: &[u8; 32]) -> Result<rtdb_domain::admission::AuthorityPosition> {
            assert_eq!(cell, "cell");
            if *self.0.lock().unwrap() != *digest {
                return Err(Anomaly::from_code(rtdb_trust::errors::CONFIGURATION_DRIFT, "drift"));
            }
            rtdb_domain::admission::AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], 3)
        }
    }

    #[test]
    fn a_recorded_policy_withdraws_only_write_coverage_and_refuses_an_unrecorded_preimage() {
        use rtdb_trust::authorization::RecordedWriteCoverage;
        use rtdb_domain::tenant::TenantSelector;

        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let with = |rights: RightSet, labels: LabelCoverage| AuthConfig::UserList {
            users: listed("alice", 1), rules: Vec::new(),
            grants: [("alice".to_owned(), [("orders".to_owned(), PolicyGrant { rights, labels, control: DatabaseControl::Denied })].into())].into(),
        };
        let write = RightSet::only(Right::Write);
        let alice = TenantSelector::Local { realm: realm.clone(), subject: "alice".into(), incarnation: AccountIncarnation::from_bytes([1; 16]) };
        let decide = |config: AuthConfig, labels: &[Vec<u8>]| {
            let digest = config.policy_digest(&realm).unwrap();
            RecordedConfiguredPolicy::verified(Arc::new(config), realm.clone(), "orders".into(), &digest).unwrap()
                .covers_write(&alice, labels)
        };
        assert!(decide(with(write, LabelCoverage::All), &[]));
        assert!(decide(with(write.with(Right::Read), LabelCoverage::All), &[]), "adding Read keeps Write coverage");
        assert!(!decide(with(RightSet::only(Right::Read), LabelCoverage::All), &[]), "removing Write withdraws the grant");
        let scoped = LabelCoverage::Only(LabelScope { read: Default::default(), write: [b"eu".to_vec()].into() });
        assert!(decide(with(write, scoped.clone()), &[b"eu".to_vec()]));
        assert!(!decide(with(write, scoped), &[b"us".to_vec()]), "a narrowed write scope withdraws an uncovered label");
        let other = TenantSelector::Local { realm: CellName::try_from("other".to_owned()).unwrap(), subject: "alice".into(), incarnation: AccountIncarnation::from_bytes([1; 16]) };
        let config = with(write, LabelCoverage::All);
        let digest = config.policy_digest(&realm).unwrap();
        let policy = RecordedConfiguredPolicy::verified(Arc::new(config.clone()), realm.clone(), "orders".into(), &digest).unwrap();
        assert!(!policy.covers_write(&other, &[]), "an actor of another realm is never covered");
        assert!(policy.covers_write(&alice, &[]));
        let AuthConfig::UserList { rules, grants, .. } = config.clone() else { unreachable!() };
        let reassigned = AuthConfig::UserList { users: listed("alice", 2), rules, grants };
        let digest = reassigned.policy_digest(&realm).unwrap();
        let policy = RecordedConfiguredPolicy::verified(Arc::new(reassigned), realm.clone(), "orders".into(), &digest).unwrap();
        assert!(!policy.covers_write(&alice, &[]), "the same grant to a reassigned name covers nothing its predecessor recorded");
        let drift = RecordedConfiguredPolicy::verified(Arc::new(config), realm.clone(), "orders".into(), &[9; 32]).err().unwrap();
        assert_eq!(drift.kind, rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::ConfigurationDrift));
    }

    #[tokio::test]
    async fn a_configured_footprint_release_requires_current_whole_database_authority() {
        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let rights = RightSet::only(Right::ReadFootprint).with(Right::ReadProtected);
        let grants = [
            ("allowed".to_owned(), PolicyGrant::rights(rights)),
            ("partial".to_owned(), PolicyGrant::scoped(rights, LabelScope::default())),
            ("rows".to_owned(), PolicyGrant::rights(RightSet::only(Right::Read).with(Right::ReadProtected))),
        ];
        let config = AuthConfig::UserList {
            users: listed("alice", 1), rules: Vec::new(), grants: [("alice".to_owned(), grants.into())].into(),
        };
        let recorded = Arc::new(RecordedPolicy(Mutex::new(config.policy_digest(&realm).unwrap())));
        let auth = Authenticator::open_in_cell(
            config, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None, realm, recorded.clone(),
        ).await.unwrap();
        let alice = auth.configured_named(UserName::new("alice").unwrap()).unwrap();
        assert!(alice.configured_footprint("allowed").unwrap().into_answer_release().windows().is_empty());
        assert!(alice.configured_footprint("partial").is_err());
        assert!(alice.configured_footprint("rows").is_err());
        *recorded.0.lock().unwrap() = [9; 32];
        assert!(alice.configured_footprint("allowed").is_err());
    }

    #[tokio::test]
    async fn a_cell_node_decides_configured_access_only_at_the_recorded_policy_revision() {
        use rtdb_domain::admission::{AuthorityPosition, PermitOrigin};

        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let rights = RightSet::only(Right::Read).with(Right::Write);
        let config = AuthConfig::UserList {
            users: listed("alice", 1), rules: Vec::new(),
            grants: [("alice".to_owned(), [("orders".to_owned(), PolicyGrant::rights(rights))].into())].into(),
        };
        let recorded = Arc::new(RecordedPolicy(Mutex::new(config.policy_digest(&realm).unwrap())));
        let auth = Authenticator::open_in_cell(
            config.clone(), MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None, realm.clone(), recorded.clone(),
        ).await.unwrap();
        let account = || ProvedAccount {
            identity: AccountIdentity::Local { name: UserName::new("alice").unwrap(), incarnation: Some(AccountIncarnation::new([1; 16]).unwrap()) },
            refresh: None,
            entry: None,
        };
        let alice = auth.configured(account()).unwrap();
        alice.authorize_scoped("orders", Right::Write).unwrap();
        alice.revalidate(Timestamp(0)).await.unwrap();
        let provenance = alice.configured_provenance("orders").unwrap().unwrap();
        let actor = rtdb_domain::tenant::TenantSelector::Local { realm: realm.clone(), subject: "alice".into(), incarnation: AccountIncarnation::from_bytes([1; 16]) };
        assert_eq!(provenance.origin(), &PermitOrigin::Configured {
            grant: rtdb_trust::actor::configured_grant(&actor, "orders", rights, &LabelCoverage::All, false), actor,
        });
        assert_eq!(provenance.position(), AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], 3).unwrap());
        let named = auth.configured_named(UserName::new("alice").unwrap()).unwrap();
        assert!(matches!(named.configured_provenance("orders").unwrap().unwrap().origin(),
            PermitOrigin::Development { name, incarnation, .. } if name == "alice" && *incarnation == AccountIncarnation::from_bytes([1; 16])), "a named account records a development origin");

        *recorded.0.lock().unwrap() = [9; 32];
        let drift = rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::ConfigurationDrift);
        assert_eq!(alice.authorize_scoped("orders", Right::Read).unwrap_err().kind, drift, "a drifted node decides no configured read");
        assert_eq!(alice.authorize_scoped("orders", Right::Write).unwrap_err().kind, drift, "a drifted node decides no configured write");
        assert!(alice.revalidate(Timestamp(0)).await.is_err());
        assert!(alice.configured_provenance("orders").is_err());

        let outside = Authenticator::open(config, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None).await.unwrap();
        let alice = outside.configured(account()).unwrap();
        alice.authorize_scoped("orders", Right::Write).unwrap();
        assert!(alice.configured_provenance("orders").unwrap().is_none(), "a node outside any cell has no grant-root stream");
    }

    struct TestMonotonic;
    impl Monotonic for TestMonotonic {
        fn now(&self) -> logkeeper_contract::effects::Tick {
            logkeeper_contract::effects::Tick::from_std((tokio::time::Instant::now()).into_std())
        }
        fn sleep_until(&self, deadline: logkeeper_contract::effects::Tick) -> logkeeper_contract::effects::Pause<'_> {
            Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(deadline.into_std())))
        }
        fn yield_now(&self) -> logkeeper_contract::effects::Pause<'_> {
            Box::pin(tokio::task::yield_now())
        }
        fn cooperate(&self) -> logkeeper_contract::effects::Pause<'_> {
            Box::pin(tokio::task::consume_budget())
        }
        fn through_suspend(&self) -> Option<std::time::Duration> {
            static BOOT: std::sync::OnceLock<logkeeper_contract::effects::Tick> = std::sync::OnceLock::new();
            Some(self.now().saturating_duration_since(*BOOT.get_or_init(|| self.now())))
        }
    }

    #[derive(Clone, Default)]
    struct MemRegister(Arc<Mutex<(RootSet, Option<PoolSignerSlot>)>>);
    impl MemRegister {
        fn observed(&self) -> PoolRoots {
            let (roots, signer) = self.0.lock().unwrap().clone();
            PoolRoots::new(CellName::try_from("cell".to_owned()).unwrap(), PoolName::try_from("pool".to_owned()).unwrap(), roots, signer).in_stream(rtdb_trust::capability::RootStream::new([9; 32], [9; 16]).unwrap())
        }
    }
    impl RootRegisterWrite for MemRegister {
        type Tag = ();
        async fn current(&self) -> Result<Held<RootSet, ()>> {
            Ok(Held::new(self.0.lock().unwrap().0.clone(), ()))
        }
        async fn publish(&self, successor: Successor<RootSet, ()>) -> Result<()> {
            let (next, ()) = successor.into_parts();
            self.0.lock().unwrap().0 = next;
            Ok(())
        }
    }
    impl SignerRegisterWrite for MemRegister {
        type Tag = ();
        async fn current(&self) -> Result<Held<Option<PoolSignerSlot>, ()>> {
            Ok(Held::new(self.0.lock().unwrap().1.clone(), ()))
        }
        async fn publish(&self, successor: Successor<Option<PoolSignerSlot>, ()>) -> Result<()> {
            let (next, ()) = successor.into_parts();
            self.0.lock().unwrap().1 = next;
            Ok(())
        }
    }

    struct SeedCustody(u8);
    impl SignerCustody for SeedCustody {
        async fn stage(&self, version: u64) -> Result<PoolSigner> {
            Ok(PoolSigner::new(version, &[self.0; 32]))
        }
        async fn open(&self, version: u64) -> Result<PoolSigner> {
            Ok(PoolSigner::new(version, &[self.0; 32]))
        }
    }

    async fn verified_user(user: &str, grants: BTreeMap<String, PolicyGrant>) -> Arc<Principal> {
        verified_incarnation(user, 1, "fixture-password", grants).await
    }

    async fn verified_incarnation(user: &str, incarnation: u8, password: &str, grants: BTreeMap<String, PolicyGrant>) -> Arc<Principal> {
        let account = LocalAccount::new(PasswordHash::bcrypt(password).unwrap(), AccountIncarnation::new([incarnation; 16]).unwrap());
        let auth = Authenticator::open(AuthConfig::UserList {
            users: [(user.to_owned(), account)].into(),
            rules: vec![MethodRule::any(Method::Password)],
            grants: [(user.to_owned(), grants)].into(),
        }, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None).await.unwrap();
        auth.verify_password(user, password).await.unwrap()
    }

    /// 13 N-L: a local name given to another person (a new incarnation) owns a new retry-key space, so it is never
    /// answered its predecessor's receipts; a password change of the same person keeps the space.
    #[tokio::test]
    async fn a_reassigned_local_name_is_another_key_space_and_a_password_change_is_not() {
        let grants = || BTreeMap::from([("orders".to_owned(), PolicyGrant::rights(RightSet::ALL))]);
        let first = verified_incarnation("alice", 1, "one", grants()).await;
        let rotated = verified_incarnation("alice", 1, "two", grants()).await;
        let reassigned = verified_incarnation("alice", 2, "one", grants()).await;
        assert_eq!(first.receipt_namespace(), rotated.receipt_namespace(), "a password change keeps the key space");
        assert_ne!(first.receipt_namespace(), reassigned.receipt_namespace(), "a reassigned name is another key space");
    }

    /// N-L2 (I1, I2): the tenant member and the stable actor, which key audiences, fence lineages, permits and birth
    /// bindings, survive a password change and never pass to the next holder of the name.
    #[tokio::test]
    async fn a_reassigned_local_name_is_another_actor_and_a_password_change_is_not() {
        use rtdb_domain::tenant::TenantSelectors;

        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let first = verified_incarnation("alice", 1, "one", BTreeMap::new()).await;
        let rotated = verified_incarnation("alice", 1, "two", BTreeMap::new()).await;
        let reassigned = verified_incarnation("alice", 2, "one", BTreeMap::new()).await;
        assert_eq!(first.stable_actor(&cell), rotated.stable_actor(&cell));
        assert_eq!(first.fence_actor(&cell).unwrap(), rotated.fence_actor(&cell).unwrap());
        assert_ne!(first.stable_actor(&cell), reassigned.stable_actor(&cell));
        assert_ne!(first.fence_actor(&cell).unwrap(), reassigned.fence_actor(&cell).unwrap());
        let audience = TenantSelectors::provision(first.stable_actor(&cell).unwrap(), None).unwrap();
        assert!(audience.admits(&cell, rotated.tenant_member().unwrap()));
        assert!(!audience.admits(&cell, reassigned.tenant_member().unwrap()));
    }

    /// C07-2: a name trusted without proof that the configuration does not list has no incarnation, so it is nobody's
    /// tenant member.
    #[test]
    fn a_local_account_without_an_incarnation_is_no_tenant_member() {
        let name = UserName::new("alice").unwrap();
        assert!(account_member(&AccountIdentity::Local { name: name.clone(), incarnation: None }).is_none());
        assert!(account_member(&AccountIdentity::Local { name, incarnation: Some(AccountIncarnation::ROOT) }).is_some());
    }

    /// 13 N12: one actor keeps one retry-key space across grant narrowing and widening and label changes, so a key
    /// sent under one grant is answered, not decided again, after the grant changes; distinct actors never share one.
    #[tokio::test]
    async fn a_grant_or_label_change_keeps_the_actors_receipt_namespace() {
        let write = RightSet::only(Right::Read).with(Right::Write);
        let team = |label: &[u8]| LabelScope { read: [label.to_vec()].into(), write: [label.to_vec()].into() };
        let wide = verified_user("alice", BTreeMap::from([("orders".to_owned(), PolicyGrant::rights(RightSet::ALL))])).await;
        let narrowed = verified_user("alice", BTreeMap::from([("orders".to_owned(), PolicyGrant::scoped(write, team(b"a")))])).await;
        let relabelled = verified_user("alice", BTreeMap::from([("orders".to_owned(), PolicyGrant::scoped(write, team(b"b")))])).await;
        let none = verified_user("alice", BTreeMap::new()).await;
        assert_ne!(wide.labels_on("orders"), narrowed.labels_on("orders"));
        for other in [&narrowed, &relabelled, &none] {
            assert_eq!(wide.receipt_namespace(), other.receipt_namespace(), "a grant change keeps the key space");
        }
        let bob = verified_user("bob", BTreeMap::from([("orders".to_owned(), PolicyGrant::rights(RightSet::ALL))])).await;
        assert_ne!(wide.receipt_namespace(), bob.receipt_namespace(), "another account is another key space");
        let named = Authenticator::open(AuthConfig::SingleRootUser { password: Secret::new("correct") },
            MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None).await.unwrap();
        let unproved = named.configured_named(UserName::new(ROOT_USERNAME).unwrap()).unwrap();
        let proved = named.verify_password(ROOT_USERNAME, "correct").await.unwrap();
        assert_eq!(unproved.receipt_namespace(), proved.receipt_namespace(), "a named account owns its account's key space");
    }

    #[tokio::test]
    async fn knowing_the_configured_account_name_does_not_make_it_a_proved_actor() {
        let auth = Authenticator::open(AuthConfig::SingleRootUser { password: Secret::new("correct") },
            MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None).await.unwrap();
        let named = auth.configured_named(UserName::new(ROOT_USERNAME).unwrap()).unwrap();
        assert!(named.proved_account().is_none());
        assert!(named.tenant_member().is_none());
        assert!(auth.verify_password(ROOT_USERNAME, "wrong").await.is_err());
        let verified = auth.verify_password(ROOT_USERNAME, "correct").await.unwrap();
        assert!(verified.proved_account().is_some());
        assert!(verified.tenant_member().is_some());
    }

    #[tokio::test]
    async fn writer_owner_reads_and_handoffs_without_byte_write_access() {
        let grants = BTreeMap::from([
            ("*".to_owned(), PolicyGrant::rights(RightSet::only(Right::Read).with(Right::HandoffWriter))),
            ("catalog".to_owned(), PolicyGrant::rights(RightSet::NONE)),
            ("read-only".to_owned(), PolicyGrant::rights(RightSet::only(Right::Read))),
        ]);
        let principal = verified_user("writer-owner", grants).await;
        assert!(principal.may_handoff_writer("tenant"));
        assert!(principal.authorize_scoped("tenant", Right::Read).is_ok());
        assert!(principal.authorize_scoped("tenant", Right::Write).is_err());
        assert!(!principal.may_handoff_writer("catalog"));
        assert!(!principal.may_handoff_writer("read-only"));
    }

    #[tokio::test]
    async fn decision_write_coverage_is_independent_of_protected_read_access() {
        use rtdb_value::labels::{BoundAuthority, ProtectedRowUnreadable, RowAnswers};

        let read = RightSet::only(Right::Read);
        let write = read.with(Right::Write);
        let labels = LabelScope { read: [b"private".to_vec()].into(), write: [b"team".to_vec()].into() };
        let grants = BTreeMap::from([
            ("whole".to_owned(), PolicyGrant::rights(write)),
            ("limited".to_owned(), PolicyGrant::scoped(write, labels)),
            ("reader".to_owned(), PolicyGrant::rights(read.with(Right::ReadProtected))),
            ("sender".to_owned(), PolicyGrant::rights(RightSet::only(Right::Write))),
        ]);
        let principal = verified_user("writer", grants).await;

        let whole = principal.decision_visibility("whole");
        assert_eq!(whole.read_scope(), &ReaderScope::PublicOnly);
        assert_eq!(whole.bound_authority(), BoundAuthority::Write);
        assert!(whole.admits_write_label(b"private"));
        assert_eq!(whole.require(true, Some(b"private")), Err(ProtectedRowUnreadable));

        let limited = principal.decision_visibility("limited");
        assert_eq!(limited.read_scope(), &ReaderScope::PublicOnly);
        assert!(limited.admits_write_label(b"team"));
        assert!(!limited.admits_write_label(b"private"));
        assert_eq!(limited.require(true, Some(b"team")), Err(ProtectedRowUnreadable));

        let reader = principal.decision_visibility("reader");
        assert_eq!(reader.read_scope(), &ReaderScope::Unrestricted);
        assert_eq!(reader.bound_authority(), BoundAuthority::None);
        assert!(reader.require(true, Some(b"team")).is_ok());
        assert!(!reader.admits_write_label(b"team"));
        assert_eq!(reader.row_answers(), RowAnswers::Given);
        assert_eq!(principal.decision_visibility("sender").row_answers(), RowAnswers::Refused);
    }
    #[tokio::test]
    async fn plain_listener_refuses_the_matching_secret_rule_without_falling_through() {
        let auth = Authenticator::open(
            AuthConfig::UserList {
                users: BTreeMap::new(),
                grants: Grants::new(),
                rules: vec![
                    MethodRule { method: Method::Password, user: Some("alice".into()), remote_address: None },
                    MethodRule { method: Method::ClientCredentials, user: Some("client".into()), remote_address: None },
                    MethodRule::any(Method::Trust),
                ],
            },
            MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
        ).await.unwrap();
        for (user, method) in [("alice", Method::Password), ("client", Method::ClientCredentials)] {
            let error = ListenerAuth::Plain.select(&auth, Some(user), None).unwrap_err();
            assert_eq!(error.code, errors::PLAIN_LISTENER_SECRET);
            assert_eq!(ListenerAuth::Tls.select(&auth, Some(user), None).unwrap(), Some(method));
        }
        assert_eq!(ListenerAuth::Plain.select(&auth, Some("other"), None).unwrap(), Some(Method::Trust));
    }

    #[tokio::test]
    async fn admit_login_refuses_chain_on_anonymous_connection_and_maps_outcomes() {
        let memory = MemoryBudget::new(1 << 20);
        let auth = Authenticator::open(
            AuthConfig::InsecureLocalRoot,
            Arc::clone(&memory),
            rtdb_effects::system::monotonic(),
            None,
        ).await.unwrap();

        let err = auth.admit_login(
            auth.name_trusted(Some("alice"), Some("127.0.0.1")).unwrap(),
            Some(b"chain-bytes"),
            ConnectionProof::Anonymous,
            None,
            Timestamp(10),
        ).await.err().unwrap();
        assert_eq!(err.code, errors::CHAIN_REQUIRES_KEY);
        assert_eq!(err.kind, errors::CHAIN_REQUIRES_KEY.kind);

        let named = auth.admit_login(
            auth.name_trusted(Some("alice"), Some("127.0.0.1")).unwrap(),
            None,
            ConnectionProof::Anonymous,
            None,
            Timestamp(10),
        ).await.unwrap();
        assert_eq!(named.user_id(), Some("alice"));

        let no_rule = auth.admit_login(
            MethodOutcome::NoRule,
            None,
            ConnectionProof::Anonymous,
            None,
            Timestamp(10),
        ).await.err().unwrap();
        assert_eq!(no_rule.kind, errors::NO_MATCHING_RULE.kind);
    }

    #[tokio::test]
    async fn exact_database_denial_takes_precedence_over_static_default() {
        let grants = [
            ("*".to_owned(), PolicyGrant::rights(RightSet::only(Right::Read).with(Right::Write))),
            ("closed".to_owned(), PolicyGrant::rights(RightSet::NONE)),
        ]
        .into();
        let caller = verified_user("reader", grants).await;
        assert!(caller.authorize_scoped("open", Right::Read).is_ok());
        assert!(caller.authorize_scoped("closed", Right::Read).is_err());
    }

    #[tokio::test]
    async fn a_set_of_rights_is_admitted_only_whole() {
        let read = RightSet::only(Right::Read);
        let write = RightSet::only(Right::Write);
        let grants = [
            ("reads".to_owned(), PolicyGrant::rights(read)),
            ("writes".to_owned(), PolicyGrant::rights(write)),
            ("both".to_owned(), PolicyGrant::rights(read.with(Right::Write))),
        ].into();
        let caller = verified_user("author", grants).await;
        let refusal = |database: &str, needed: RightSet| caller.authorize_scoped(database, needed).unwrap_err().code;
        assert!(caller.authorize_scoped("both", read.with(Right::Write)).is_ok());
        assert_eq!(refusal("reads", read.with(Right::Write)), errors::READ_ONLY_GRANT);
        assert_eq!(refusal("writes", read.with(Right::Write)), errors::DATABASE_NOT_GRANTED);
        assert_eq!(refusal("both", RightSet::NONE), errors::DATABASE_NOT_GRANTED);
    }

    #[tokio::test]
    async fn whole_database_checks_require_unrestricted_visibility_after_checking_rights() {
        let both = RightSet::only(Right::Read).with(Right::Write);
        let protected = both.with(Right::ReadProtected);
        let labels = LabelScope { read: [b"private".to_vec()].into(), write: [b"private".to_vec()].into() };
        let grants = [
            ("*".into(), PolicyGrant::rights(RightSet::NONE)),
            ("public".into(), PolicyGrant::rights(RightSet::only(Right::Read))),
            ("scoped".into(), PolicyGrant::scoped(protected, labels.clone())),
            ("whole".into(), PolicyGrant::rights(protected)),
        ].into();
        let principal = verified_user("author", grants).await;
        for (database, scope) in [("scoped", ReaderScope::scoped(labels)), ("public", ReaderScope::PublicOnly)] {
            assert_eq!(principal.authorize_scoped(database, Right::Read).unwrap(), scope);
            let refused = principal.authorize_whole(database, Right::Read).unwrap_err();
            assert_eq!(refused.code, crate::errors::RESTRICTED_READ_PROJECTION);
            assert_eq!(refused.context.get("feature").and_then(|feature| feature.as_str()), Some(ROW_VISIBILITY));
        }
        assert!(principal.authorize_whole("whole", Right::Write).is_ok());
        assert_eq!(principal.authorize_whole("public", Right::Write).unwrap_err().code, crate::errors::READ_ONLY_GRANT);
        assert_eq!(principal.authorize_whole("absent", Right::Read).unwrap_err().code, crate::errors::DATABASE_NOT_GRANTED);
    }

    #[test]
    fn an_operator_named_actor_resolves_only_inside_its_own_realm() {
        use rtdb_domain::tenant::TenantSelector;

        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let other = CellName::try_from("other".to_owned()).unwrap();
        let key = TenantSelector::CapabilityKey { cell: cell.clone(), key_digest: [7; 32] };
        assert_eq!(named_stable_actor(&cell, &key), Some(key.clone()));
        assert_eq!(named_stable_actor(&other, &key), None);
        assert_eq!(named_stable_actor(&cell, &TenantSelector::Local { realm: other.clone(), subject: "alice".into(), incarnation: AccountIncarnation::from_bytes([1; 16]) }), None);
        let oidc = TenantSelector::Oidc { issuer: "https://issuer.example".into(), subject: "svc".into() };
        assert_eq!(named_stable_actor(&cell, &oidc), Some(oidc.clone()));
        assert_eq!(named_stable_actor(&cell, &TenantSelector::Oidc { issuer: "issuer".into(), subject: "svc".into() }), None);
        assert_eq!(fence_actor_digest(None).unwrap_err().code, errors::NO_STABLE_ACTOR);
        assert_eq!(errors::NO_STABLE_ACTOR,
            rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::NoStableActor).code(),
            "the stable-actor refusal is its own kind, so its native code is what crosses a process");
        assert_ne!(fence_actor_digest(Some(key)).unwrap(), fence_actor_digest(Some(oidc)).unwrap());
    }

    #[tokio::test]
    async fn a_service_keeps_one_fence_actor_across_its_grants_and_key_rotation() {
        use rtdb_trust::capability::{Delegation, PoolCeiling, RootRef};

        let monotonic: Arc<dyn Monotonic> = Arc::new(TestMonotonic);
        let shared = MemRegister::default();
        let admin = TrustRootAdmin::new(shared.clone());
        admin.activate_signer(1, &SeedCustody(1), std::future::ready(Ok(()))).await.unwrap();
        let operator = PoolSigner::new(3, &[3; 32]);
        let root = RootId::try_from("services".to_owned()).unwrap();
        admin.apply(1, RootTransition::Register {
            id: root.clone(),
            ceiling: RootCeiling { pool_ceiling: PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::ALL },
            rule: RootRule::Single { key: PublicKey::from_spki(operator.slot().key().spki()).unwrap() },
        }).await.unwrap();
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        roots.install(shared.observed(), rtdb_effects::HeldSince::now(&monotonic));

        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let now = WallTime::from_micros(25);
        let expires_at = Timestamp(now.as_micros() + DUE_TICKET_MICROS);
        let authenticator = Authenticator::open(
            AuthConfig::Disabled, MemoryBudget::new(1 << 20), monotonic, None,
        ).await.unwrap();
        let service = PoolSigner::new(4, &[4; 32]);
        let other_service = PoolSigner::new(5, &[5; 32]);
        let grant = |delegate: &PoolSigner, id: [u8; 16], rights: RightSet, process_key: KeyDigest| {
            let first = Delegation {
                cell: cell.clone(), root: RootRef::Operator(root.clone()), root_version: 1, parent_digest: [0; 32],
                delegate: PublicKey::from_spki(delegate.slot().key().spki()).unwrap(), pool_ceiling: PoolCeiling::CellWide,
                coverage: Coverage::Cell, rights: RightSet::ALL, expires_at, access: None,
            };
            let leaf = Leaf {
                pool_ceiling: PoolCeiling::CellWide, cell: cell.clone(), root: RootRef::Operator(root.clone()), root_version: 1,
                parent_digest: Chain::link_digest(&first), subject_key: process_key,
                coverage: Coverage::Database { id, birth_key: vec![1], labels: LabelCoverage::All }, rights, expires_at,
                access: None,
            };
            let chain = Chain::delegated(cell.clone(), RootRef::Operator(root.clone()), 1,
                Signed::sign(&first, &operator).unwrap(), Vec::new(), Signed::sign(&leaf, delegate).unwrap()).unwrap();
            authenticator.admit_capability_chain(&chain.encode_cbor(), ConnectionProof::Keyed(process_key),
                ChainBearer::KeyOnly, &roots, now).unwrap()
        };

        let ledger = grant(&service, [1; 16], RightSet::only(Right::Read).with(Right::Write), [7; 32]);
        let data = grant(&service, [2; 16], RightSet::only(Right::Write), [7; 32]);
        let rotated = grant(&service, [1; 16], RightSet::only(Right::Read).with(Right::Write), [8; 32]);
        let stranger = grant(&other_service, [1; 16], RightSet::only(Right::Read).with(Right::Write), [7; 32]);

        let actor = ledger.fence_actor(&cell).unwrap();
        let listing = data.fence_enrollment_read(&cell, actor).unwrap();
        assert_eq!(listing.into_answer_release(TestMonotonic.now(), now).unwrap().windows().len(), 2);
        assert!(stranger.fence_enrollment_read(&cell, actor).is_err());
        let stale = ledger.fence_enrollment_read(&cell, actor).unwrap();
        assert!(stale.into_answer_release(TestMonotonic.now(), WallTime::from_micros(expires_at.0)).is_err());
        let first_delegated = PublicKey::from_spki(service.slot().key().spki()).unwrap().digest();
        assert_eq!(actor, rtdb_trust::actor::digest(rtdb_trust::actor::Purpose::FenceActor,
            &rtdb_domain::tenant::TenantSelector::CapabilityKey { cell: cell.clone(), key_digest: first_delegated }));
        assert_eq!(data.fence_actor(&cell).unwrap(), actor, "the service's ledger and data grants name one fence actor");
        assert_eq!(rotated.fence_actor(&cell).unwrap(), actor, "a rotated process key keeps the first-delegated actor");
        assert_ne!(stranger.fence_actor(&cell).unwrap(), actor, "a different first-delegated key is a different actor");
        let other_cell = CellName::try_from("other".to_owned()).unwrap();
        assert!(ledger.fence_actor(&other_cell).is_err(), "a chain of one cell names no fence actor in another");
        assert_ne!(actor, ledger.receipt_namespace().into_bytes(), "the fence actor is not the receipt namespace");
        let named = rtdb_domain::tenant::TenantSelector::CapabilityKey { cell: cell.clone(), key_digest: first_delegated };
        assert_eq!(fence_actor_digest(named_stable_actor(&cell, &named)).unwrap(), actor,
            "an operator naming the service's first-delegated key resolves the actor its own calls use");

        let alice = verified_user("alice", BTreeMap::new()).await;
        assert_eq!(alice.fence_actor(&cell).unwrap(), rtdb_trust::actor::digest(rtdb_trust::actor::Purpose::FenceActor,
            &rtdb_domain::tenant::TenantSelector::Local { realm: cell.clone(), subject: "alice".into(), incarnation: AccountIncarnation::from_bytes([1; 16]) }));
        assert_ne!(alice.fence_actor(&cell).unwrap(), alice.fence_actor(&other_cell).unwrap());
        let own = alice.fence_enrollment_read(&cell, alice.fence_actor(&cell).unwrap()).unwrap();
        assert!(own.into_answer_release(TestMonotonic.now(), now).unwrap().windows().is_empty());
        let named = Authenticator::open(AuthConfig::SingleRootUser { password: Secret::new("correct") },
            MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None).await.unwrap()
            .configured_named(UserName::new(ROOT_USERNAME).unwrap()).unwrap();
        assert!(named.fence_actor(&cell).is_err(), "a configured name without proof is no fence actor");
    }

    #[tokio::test]
    async fn capability_bypasses_password_kdf_on_keyed_login() {
        struct Roots(Arc<TrustRootFreshness>);

        impl std::fmt::Debug for Roots {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("Roots") }
        }

        #[async_trait]
        impl TrustRootLookup for Roots {
            async fn roots_for(&self, cell: &str, _: RootVersions) -> Result<Arc<TrustRootFreshness>> {
                assert_eq!(cell, "cell");
                Ok(Arc::clone(&self.0))
            }

            fn configured_position(&self, _: &str, _: &[u8; 32]) -> Result<rtdb_domain::admission::AuthorityPosition> {
                unreachable!()
            }
        }

        let monotonic: Arc<dyn Monotonic> = Arc::new(TestMonotonic);
        let shared = MemRegister::default();
        TrustRootAdmin::new(shared.clone()).activate_signer(1, &SeedCustody(1), std::future::ready(Ok(()))).await.unwrap();
        let roots = Roots(Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic))));
        roots.0.install(shared.observed(), rtdb_effects::HeldSince::now(&monotonic));
        let chain = PoolSigner::new(1, &[1; 32]).issue(
            &CellName::try_from("cell".to_owned()).unwrap(), &PoolName::try_from("pool".to_owned()).unwrap(),
            [4; 16], vec![1], [7; 32], Timestamp(10),
        ).unwrap().encode_cbor();
        let account = LocalAccount::new(PasswordHash::bcrypt("fixture").unwrap(), AccountIncarnation::new([1; 16]).unwrap());
        let auth = Authenticator::open(AuthConfig::UserList {
            users: [("alice".to_owned(), account)].into(),
            rules: vec![MethodRule::any(Method::Password)],
            grants: BTreeMap::new(),
        }, MemoryBudget::new(1 << 20), monotonic, None).await.unwrap();
        let auth = Arc::new(auth);
        let admission = crate::chain::ChainAdmission::new(Arc::clone(&auth), Arc::new(roots));
        let now = WallTime::from_micros(25);
        let Authentication::UserList { passwords, .. } = &auth.authentication else { unreachable!() };
        let calls = || passwords.kdf_calls.load(std::sync::atomic::Ordering::Relaxed);
        for proof in [ConnectionProof::Anonymous, ConnectionProof::Keyed([8; 32])] {
            assert!(admission.admit_login(&chain, proof, MethodOutcome::NoRule, now).await.is_err());
        }
        let principal = admission.admit_login(&chain, ConnectionProof::Keyed([7; 32]), MethodOutcome::NoRule, now).await.unwrap();
        assert!(principal.is_capability() && principal.is_keyed_only());
        assert_eq!(calls(), 0);
        auth.verify_password("alice", "fixture").await.unwrap();
        assert_eq!(calls(), 1);
    }

    #[tokio::test]
    async fn capability_admission_refuses_anonymous_and_keeps_one_receipt_namespace_per_actor_across_credentials() {
        let monotonic: Arc<dyn Monotonic> = Arc::new(TestMonotonic);
        let shared = MemRegister::default();
        let admin = TrustRootAdmin::new(shared.clone());
        admin.activate_signer(1, &SeedCustody(1), std::future::ready(Ok(()))).await.unwrap();
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        roots.install(shared.observed(), rtdb_effects::HeldSince::now(&monotonic));

        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let pool = PoolName::try_from("pool".to_owned()).unwrap();
        let db = [4u8; 16];
        let birth_key = vec![1, 2, 3];
        let key: KeyDigest = [7u8; 32];

        let chain_v1 = PoolSigner::new(1, &[1; 32])
            .issue(&cell, &pool, db, birth_key.clone(), key, Timestamp(10))
            .unwrap();
        let chain_v1_reissued = PoolSigner::new(1, &[1; 32])
            .issue(&cell, &pool, db, birth_key.clone(), key, Timestamp(20))
            .unwrap();

        let authenticator = Authenticator {
            authentication: Authentication::Disabled,
            memory: MemoryBudget::new(1 << 20),
            cell: None,
        };
        let now = WallTime::from_micros(25);
        assert!(
            authenticator
                .admit_capability_chain(b"not-cbor", ConnectionProof::Anonymous, ChainBearer::KeyOnly, &roots, now)
                .is_err()
        );
        assert!(
            authenticator
                .admit_capability_chain(
                    &chain_v1.encode_cbor(),
                    ConnectionProof::Keyed([8u8; 32]),
                    ChainBearer::KeyOnly,
                    &roots,
                    now,
                )
                .is_err()
        );

        let first = authenticator
            .admit_capability_chain(
                &chain_v1.encode_cbor(),
                ConnectionProof::Keyed(key),
                ChainBearer::KeyOnly,
                &roots,
                now,
            )
            .unwrap();
        assert_eq!(first.identity(), Identity::Key(key));
        assert!(first.account().is_none());
        assert!(first.is_keyed_only());

        let account = ProvedAccount {
            identity: AccountIdentity::Local { name: UserName::new("alice").unwrap(), incarnation: Some(AccountIncarnation::new([1; 16]).unwrap()) },
            refresh: None,
            entry: None,
        };
        let with_account = authenticator
            .admit_capability_chain(
                &chain_v1_reissued.encode_base64url().into_bytes(),
                ConnectionProof::Keyed(key),
                ChainBearer::Account(account.clone()),
                &roots,
                now,
            )
            .unwrap();
        assert_eq!(with_account.identity(), Identity::Account(account.identity.clone()));
        assert_eq!(with_account.proved_account().unwrap().identity, account.identity);
        assert!(!with_account.is_keyed_only());
        assert_ne!(first.receipt_namespace(), with_account.receipt_namespace(),
            "a ticket without a stable member and the account bearing a chain are different actors");

        admin.activate_signer(2, &SeedCustody(2), std::future::ready(Ok(()))).await.unwrap();
        roots.install(shared.observed(), rtdb_effects::HeldSince::now(&monotonic));
        let chain_v2 = PoolSigner::new(2, &[2; 32])
            .issue(&cell, &pool, db, birth_key.clone(), key, Timestamp(25))
            .unwrap();
        let rotated = authenticator
            .admit_capability_chain(
                &chain_v2.encode_cbor(),
                ConnectionProof::Keyed(key),
                ChainBearer::KeyOnly,
                &roots,
                now,
            )
            .unwrap();
        assert_eq!(first.receipt_namespace(), rotated.receipt_namespace());

        let configured = authenticator.configured(account).unwrap();
        assert_eq!(configured.receipt_namespace(), with_account.receipt_namespace(),
            "a password login and a chain borne by the same account keep one key space");
        assert_ne!(configured.receipt_namespace(), first.receipt_namespace());

        // Operator root has a distinct namespace from the pool signer even for the same subject key and database.
        let op_signer = PoolSigner::new(3, &[3; 32]);
        let op_id = RootId::try_from("billing".to_owned()).unwrap();
        let coverage = Coverage::Database { id: db, birth_key: birth_key.clone(), labels: LabelCoverage::All };
        admin
            .apply(
                1,
                RootTransition::Register {
                    id: op_id.clone(),
                    ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: coverage.clone(), rights: RightSet::only(Right::Read) },
                    rule: RootRule::Single { key: PublicKey::from_spki(op_signer.slot().key().spki()).unwrap() },
                },
            )
            .await
            .unwrap();
        roots.install(shared.observed(), rtdb_effects::HeldSince::now(&monotonic));
        let leaf = Leaf {
            pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
            cell: cell.clone(),
            root: rtdb_trust::capability::RootRef::Operator(op_id),
            root_version: 1,
            parent_digest: [0; 32],
            subject_key: key,
            coverage,
            rights: RightSet::only(Right::Read),
            expires_at: Timestamp(now.as_micros() + DUE_TICKET_MICROS),
            access: None,
        };
        let signed = Signed::sign(&leaf, &op_signer).unwrap();
        let op_chain = Chain::single_leaf(cell, leaf.root.clone(), 1, signed).unwrap();
        let op_principal = authenticator
            .admit_capability_chain(
                &op_chain.encode_cbor(),
                ConnectionProof::Keyed(key),
                ChainBearer::KeyOnly,
                &roots,
                now,
            )
            .unwrap();
        assert_ne!(op_principal.receipt_namespace(), first.receipt_namespace());
    }
}
