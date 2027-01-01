//! Native authentication and bearer admission determine who a caller proves to be. `rtdb-trust` decides what that caller may do.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod auth_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod login_step;
#[cfg(feature = "oidc")]
mod oidc;
mod password;
pub mod admission;
pub mod bearer;
pub mod policy_cache;
pub mod token;
pub mod errors;
#[cfg(any(test, feature = "test-support"))]
pub mod test_issuer;

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_crypto::ConnectionProof;
use bijection_effects::{Monotonic, WallTime};
use crate::token::DatabaseToken;
use rtdb_trust::policy::PolicyVersions;
use crate::policy_cache::PolicyCache;
use rtdb_value::{
    error::{Anomaly, Result},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

#[cfg(feature = "oidc")]
pub use oidc::{DeviceAuthorization, OidcConfig, OidcTransport};
pub use password::{PasswordCost, PasswordHash};
pub use rtdb_domain::tenant::AccountIncarnation;
pub use rtdb_trust::principal::{
    AccessPolicy, AccountIdentity, CellPolicy, TokenSubject, ConfiguredFootprint, ConfiguredRead, Identity, Method, OidcSub, PolicyGrant,
    Principal, ProvedAccount, ROOT_USERNAME, UserName,
};
use rtdb_trust::principal::{AccountProof, ConfiguredAuthority, CredentialRefresh, Entry, authentication_required, policy_step};
pub use rtdb_trust::{
    access::AccessVerb,
    authorization::{Authorized, DatabaseTarget},
    acl::{AccessTarget, Coverage},
    rights::{Right, RightSet, WritePath, WriteUse},
    session::DatabaseSession,
};

#[async_trait::async_trait]
pub trait PolicyLookup: std::fmt::Debug + Send + Sync {
    async fn policy_for(&self, cell: &str, versions: PolicyVersions) -> Result<Arc<PolicyCache>>;
    fn require_policy(&self, cell: &str, digest: &[u8; 32]) -> Result<()>;
}

pub const MAX_REQUEST_HEADER_LIST_BYTES: u32 = 16 * 1024;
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
        if auth_step::needs_secret_transport(method == Some(Method::Password), method == Some(Method::ClientCredentials)) {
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
        let place = match auth_step::remote_place_kind(self.remote_address.is_some(), address.is_some(), self.reaches(address)) {
            auth_step::RemotePlaceKind::Anywhere => Place::Anywhere,
            auth_step::RemotePlaceKind::Unknown => Place::Unknown,
            auth_step::RemotePlaceKind::Inside => Place::Inside,
            auth_step::RemotePlaceKind::Outside => Place::Outside,
        };
        login_step::Rule { user: self.user.as_deref().map(str::as_bytes), place, gives: false }
    }

    fn reaches(&self, address: Option<IpAddr>) -> bool {
        match (&self.remote_address, address) {
            (Some(block), Some(address)) => block.contains(address),
            _ => false,
        }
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
    chosen(seen_from(rules, remote_address), user)
}

fn address_of(remote_address: Option<&str>) -> Option<IpAddr> {
    remote_address.and_then(|address| address.parse().ok())
}

/// One rule for every name.
fn every(method: Method, place: login_step::Place) -> Option<(Method, login_step::Rule<'static>)> {
    Some((method, login_step::Rule { user: None, place, gives: false }))
}

fn gives_trust(rules: &[MethodRule]) -> bool {
    rules.iter().any(|rule| rule.method == Method::Trust)
}

fn seen_from<'a>(
    rules: &'a [MethodRule], remote_address: Option<&str>,
) -> impl Iterator<Item = (Method, login_step::Rule<'a>)> + Clone + use<'a> {
    let caller = if rules.is_empty() { None } else { address_of(remote_address) };
    rules.iter().map(move |rule| (rule.method, rule.seen_from(caller)))
}

/// The method of the rule that decides for `user` ([`login_step::deciding_rule`]).
fn chosen<'a>(
    rules: impl IntoIterator<Item = (Method, login_step::Rule<'a>), IntoIter: Clone>, user: Option<&str>,
) -> Option<Method> {
    let mut rules = rules.into_iter();
    let name = user.map(str::as_bytes);
    if let (1, Some(1)) = rules.size_hint() {
        let (method, rule) = rules.next()?;
        return login_step::deciding_rule(&[rule], name).map(|_| method);
    }
    let seen: Vec<_> = rules.clone().map(|(_, rule)| rule).collect();
    let at = login_step::deciding_rule(&seen, name)?;
    rules.nth(at).map(|(method, _)| method)
}

#[derive(Clone, Debug)]
pub enum AuthConfig {
    Disabled,
    SingleRootUser { password: Secret },
    InsecureLocalRoot,
    /// A named user's exact database rule takes priority over its `*` default.
    UserList { users: BTreeMap<String, LocalAccount>, rules: Vec<MethodRule>, grants: Grants },
    #[cfg(feature = "oidc")]
    OpenIdConnect(OidcConfig),
}

pub type Grants = BTreeMap<String, BTreeMap<String, PolicyGrant>>;

/// One immutable grant map per configured subject, scoped to this authenticator.
struct AccountPolicies {
    by_subject: BTreeMap<String, Arc<AccessPolicy>>,
    denied: Arc<AccessPolicy>,
}

impl AccountPolicies {
    fn new(grants: Grants) -> Self {
        let by_subject = grants.into_iter().map(|(subject, entries)| (subject, AccessPolicy::for_account(Some(&entries)))).collect();
        Self { by_subject, denied: AccessPolicy::for_account(None) }
    }

    fn for_subject(&self, subject: Option<&str>) -> Arc<AccessPolicy> {
        let configured = subject.and_then(|name| self.by_subject.get(name));
        Arc::clone(auth_step::policy_or_denied(configured, &self.denied))
    }
}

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

impl AuthConfig {
    fn mode_kind(&self) -> auth_step::AuthModeKind {
        match self {
            Self::Disabled => auth_step::AuthModeKind::Disabled,
            Self::SingleRootUser { .. } => auth_step::AuthModeKind::SingleRoot,
            Self::InsecureLocalRoot => auth_step::AuthModeKind::InsecureLocalRoot,
            Self::UserList { .. } => auth_step::AuthModeKind::UserList,
            #[cfg(feature = "oidc")]
            Self::OpenIdConnect(_) => auth_step::AuthModeKind::OpenIdConnect,
        }
    }

    fn collect_user_list_policy_ids(
        realm: &rtdb_domain::names::CellName,
        users: &BTreeMap<String, LocalAccount>,
        grants: &BTreeMap<String, BTreeMap<String, PolicyGrant>>,
        ids: &mut Vec<[u8; 32]>,
    ) -> Result<()> {
        use rtdb_domain::tenant::PrincipalIdentity;

        for (user, grants) in grants {
            let account = users.get(user).ok_or_else(|| Anomaly::from_code(rtdb_trust::principal::errors::USER_NAME,
                format!("The grants name '{user}', which is no listed local account")))?;
            let actor = PrincipalIdentity::Local { realm: realm.clone(), subject: user.clone(), incarnation: account.incarnation };
            ids.extend(AccessPolicy::account_grant_ids(grants, &actor));
        }
        ids.extend(users.iter().map(|(user, account)| local_incarnation_id(realm, user, account.incarnation)));
        Ok(())
    }

    fn collect_superuser_policy_ids(realm: &rtdb_domain::names::CellName, ids: &mut Vec<[u8; 32]>) -> Result<()> {
        let root = rtdb_domain::tenant::PrincipalIdentity::Local {
            realm: realm.clone(), subject: ROOT_USERNAME.to_owned(), incarnation: AccountIncarnation::ROOT,
        };
        ids.push(AccessPolicy::superuser()?.grant_id_on(&root, "*"));
        Ok(())
    }

    #[cfg(feature = "oidc")]
    fn collect_oidc_policy_ids(config: &OidcConfig, ids: &mut Vec<[u8; 32]>) {
        use rtdb_domain::tenant::PrincipalIdentity;

        for (subject, grants) in &config.grants {
            let actor = PrincipalIdentity::Oidc { issuer: config.issuer_url.clone(), subject: subject.clone() };
            ids.extend(AccessPolicy::account_grant_ids(grants, &actor));
        }
    }

    /// The canonical digest of the configured access policy this configuration grants in `realm`: the sorted
    /// configured grant ids of every configured account and the incarnation of every local account. Secrets, method
    /// rules and the node do not enter it, so every node of a cell with the same grants and accounts computes the same
    /// digest, and two nodes that disagree on an account's incarnation (and so on its identity) never both hold the
    /// recorded revision. A grant to a local name the configuration does not list is refused: it would belong to whoever
    /// next holds the name.
    pub fn policy_digest(&self, realm: &rtdb_domain::names::CellName) -> Result<[u8; 32]> {
        let mut ids = Vec::new();
        match (auth_step::policy_digest_route(self.mode_kind()), self) {
            (auth_step::PolicyDigestRoute::Superuser, _) => Self::collect_superuser_policy_ids(realm, &mut ids)?,
            (auth_step::PolicyDigestRoute::UserList, Self::UserList { users, grants, .. }) => {
                Self::collect_user_list_policy_ids(realm, users, grants, &mut ids)?;
            }
            #[cfg(feature = "oidc")]
            (auth_step::PolicyDigestRoute::OpenIdConnect, Self::OpenIdConnect(config)) => {
                Self::collect_oidc_policy_ids(config, &mut ids);
            }
            _ => {}
        }
        ids.sort_unstable();
        Ok(hash_policy_ids(&ids))
    }
}

fn hash_policy_ids(ids: &[[u8; 32]]) -> [u8; 32] {
    let mut hash = Sha256::new_with_prefix(b"rtdb.authz/configured-policy/v1\0");
    hash.update((ids.len() as u64).to_be_bytes());
    hash.update(ids.as_flattened());
    hash.finalize().into()
}

/// The single-root comparison value lives only as long as this authenticator.
/// Write it at its final address so moving the authenticator moves only the handle.
struct RootPassword(Box<Zeroizing<[u8; 32]>>);

impl RootPassword {
    fn new(password: Secret) -> Self {
        let mut expected = Box::new(Zeroizing::new([0; 32]));
        Self::digest_into(password.expose(), &mut expected);
        Self(expected)
    }

    fn digest_into(password: &str, digest: &mut Zeroizing<[u8; 32]>) {
        Sha256::new_with_prefix(password.as_bytes()).finalize_into((&mut **digest).into());
    }

    fn prove(&self, user: &str, password: &str) -> Result<ProvedAccount> {
        let mut supplied = Zeroizing::new([0; 32]);
        Self::digest_into(password, &mut supplied);
        let equal = bool::from(self.0.as_slice().ct_eq(supplied.as_slice()));
        if !auth_step::single_root_password_admits(equal, user == ROOT_USERNAME) {
            return Err(password_failed(user));
        }
        Ok(ProvedAccount { identity: AccountIdentity::root()?, refresh: None, entry: None })
    }
}

enum Authentication {
    Disabled,
    SingleRootUser {
        password: RootPassword,
    },
    InsecureLocalRoot,
    UserList {
        users: BTreeMap<String, LocalAccount>,
        rules: Vec<MethodRule>,
        grants: AccountPolicies,
        passwords: password::PasswordAdmission,
    },
    #[cfg(feature = "oidc")]
    OpenIdConnect(Arc<oidc::Provider>),
}

impl Authentication {
    async fn open(
        config: AuthConfig,
        monotonic: Arc<dyn Monotonic>,
        entropy: &dyn bijection_effects::Entropy,
        #[cfg(feature = "oidc")] memory: &Arc<MemoryBudget>,
        #[cfg(feature = "oidc")] oidc: Option<OidcTransport>,
    ) -> Result<Self> {
        Ok(match config {
            AuthConfig::Disabled => Self::Disabled,
            AuthConfig::SingleRootUser { password } => Self::SingleRootUser { password: RootPassword::new(password) },
            AuthConfig::InsecureLocalRoot => Self::InsecureLocalRoot,
            AuthConfig::UserList { users, rules, grants } => Self::user_list(users, rules, grants, monotonic, entropy)?,
            #[cfg(feature = "oidc")]
            AuthConfig::OpenIdConnect(config) => Self::OpenIdConnect(oidc::Provider::open(config, Arc::clone(memory), monotonic, oidc).await?),
        })
    }

    fn user_list(
        users: BTreeMap<String, LocalAccount>, rules: Vec<MethodRule>, grants: Grants, monotonic: Arc<dyn Monotonic>,
        entropy: &dyn bijection_effects::Entropy,
    ) -> Result<Self> {
        let passwords = password::PasswordAdmission::new(users.values().map(|account| &account.password), monotonic, entropy)?;
        Ok(Self::UserList { users, rules, grants: AccountPolicies::new(grants), passwords })
    }
}

pub struct Authenticator {
    authentication: Authentication,
    memory: Arc<MemoryBudget>,
    cell: Option<Arc<CellPolicy>>,
}

impl Authenticator {
    /// A node outside any cell, which only tests open: every serving node is placed in a cell
    /// ([`Self::open_in_cell`]). Discovery completes before returning; no task or runtime is started by this factory.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn open(
        config: AuthConfig,
        memory: Arc<MemoryBudget>,
        monotonic: Arc<dyn Monotonic>,
        #[cfg(feature = "oidc")] oidc: Option<OidcTransport>,
    ) -> Result<Arc<Self>> {
        Self::open_with(config, memory, monotonic, rtdb_effects::system::entropy().as_ref(), oidc, None).await
    }

    /// The authenticator of a node serving `realm`: each configured decision holds only while the node's configured
    /// policy digest is the cell's latest revision recorded in the grant-root stream `roots` observes, and each
    /// configured write records its provenance at that revision's position.
    pub async fn open_in_cell(
        config: AuthConfig,
        memory: Arc<MemoryBudget>,
        monotonic: Arc<dyn Monotonic>,
        entropy: &dyn bijection_effects::Entropy,
        #[cfg(feature = "oidc")] oidc: Option<OidcTransport>,
        realm: rtdb_domain::names::CellName,
        roots: Arc<dyn PolicyLookup>,
    ) -> Result<Arc<Self>> {
        let digest = config.policy_digest(&realm)?;
        Self::open_with(config, memory, monotonic, entropy, #[cfg(feature = "oidc")] oidc, Some(Arc::new(CellPolicy::new(move || roots.require_policy(realm.as_str(), &digest))))).await
    }

    async fn open_with(
        config: AuthConfig,
        memory: Arc<MemoryBudget>,
        monotonic: Arc<dyn Monotonic>,
        entropy: &dyn bijection_effects::Entropy,
        #[cfg(feature = "oidc")] oidc: Option<OidcTransport>,
        cell: Option<Arc<CellPolicy>>,
    ) -> Result<Arc<Self>> {
        let authentication = Authentication::open(
            config, monotonic, entropy, #[cfg(feature = "oidc")] &memory, #[cfg(feature = "oidc")] oidc,
        ).await?;
        Ok(Arc::new(Self { authentication, memory, cell }))
    }

    pub fn method_for(&self, user: Option<&str>, remote_address: Option<&str>) -> Option<Method> {
        chosen(self.login_rules(remote_address), user)
    }

    /// The login rules in their order, as they read for a caller at this address. A form without rules of its own has at most one.
    fn login_rules<'a>(
        &'a self, remote_address: Option<&str>,
    ) -> impl IntoIterator<Item = (Method, login_step::Rule<'a>), IntoIter: Clone> + use<'a> {
        let implicit: Option<(Method, login_step::Rule<'a>)> = match &self.authentication {
            Authentication::SingleRootUser { .. } => every(Method::Password, login_step::Place::Anywhere),
            Authentication::InsecureLocalRoot => {
                let loopback = address_of(remote_address).map(|address| address.to_canonical().is_loopback());
                every(Method::Trust, login_step::development_place(loopback))
            }
            Authentication::Disabled | Authentication::UserList { .. } => None,
            #[cfg(feature = "oidc")]
            Authentication::OpenIdConnect(_) => None,
        };
        implicit.into_iter().chain(seen_from(self.listed_rules(), remote_address))
    }

    /// The rules that the configuration lists, of which a form without rules of its own has none.
    fn listed_rules(&self) -> &[MethodRule] {
        match &self.authentication {
            Authentication::Disabled | Authentication::SingleRootUser { .. } | Authentication::InsecureLocalRoot => &[],
            Authentication::UserList { rules, .. } => rules,
            #[cfg(feature = "oidc")]
            Authentication::OpenIdConnect(provider) => &provider.rules,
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
        Err(refused_login(&entry))
    }

    fn lets_in(&self, entry: &Entry, who: &str, from: Option<&str>) -> bool {
        let rules: Vec<_> = self.login_rules(from).into_iter()
            .map(|(method, rule)| login_step::Rule { gives: method == entry.by, ..rule })
            .collect();
        // A client is known by its id, which is no user name that a rule could be for.
        let typed = auth_step::rule_name(entry.by == Method::ClientCredentials, entry.asked.as_deref());
        login_step::lets_in(&rules, typed.map(str::as_bytes), who.as_bytes())
    }

    /// Whether a session of `principal` may be taken up from `remote_address`: the login rules let the same login in from there.
    /// A principal that holds its rights by its key alone, or that the embedding owns, came in by no login rule.
    pub fn admits_from(&self, principal: &Principal, remote_address: Option<&str>) -> Result<()> {
        let recheck = principal.entry().zip(principal.user_id())
            .map(|(entry, who)| self.lets_in(entry, who, remote_address));
        if login_step::resume_allowed(recheck) { Ok(()) } else { Err(authentication_required()) }
    }

    #[cfg(any(test, feature = "test-support"))]
    fn configured_user_names(&self) -> impl Iterator<Item = &str> {
        let (root, users) = match &self.authentication {
            Authentication::Disabled => (None, None),
            #[cfg(feature = "oidc")]
            Authentication::OpenIdConnect(_) => (None, None),
            Authentication::UserList { users, .. } => (None, Some(users)),
            Authentication::SingleRootUser { .. } | Authentication::InsecureLocalRoot => (Some(ROOT_USERNAME), None),
        };
        root.into_iter().chain(users.into_iter().flat_map(|users| users.keys().map(String::as_str)))
    }

    /// Whether the configuration names just one account and requires its password.
    pub fn has_one_account(&self) -> bool {
        use auth_step::PasswordAccounts;
        auth_step::one_password_account(match &self.authentication {
            Authentication::SingleRootUser { .. } => PasswordAccounts::SingleRoot,
            Authentication::UserList { users, rules, .. } => PasswordAccounts::Listed {
                count: users.len(), trust: gives_trust(rules),
            },
            Authentication::Disabled | Authentication::InsecureLocalRoot => PasswordAccounts::None,
            #[cfg(feature = "oidc")]
            Authentication::OpenIdConnect(_) => PasswordAccounts::None,
        })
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
        let name = auth_step::trusted_name(self.auth_mode_kind(), user, ROOT_USERNAME)
            .ok_or_else(authentication_required)?;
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

    #[cfg_attr(not(feature = "oidc"), allow(unused_variables))]
    pub async fn resolve_client_credentials(
        &self,
        id: &str,
        secret: &str,
        remote_address: Option<&str>,
    ) -> Result<MethodOutcome> {
        match &self.authentication {
            #[cfg(feature = "oidc")]
            Authentication::OpenIdConnect(provider) => {
                let account = provider.authenticate_client_credentials(id, secret).await?;
                Ok(MethodOutcome::Proved(Login::new(account, Method::ClientCredentials, Some(id), remote_address)))
            }
            _ => Err(Anomaly::from_code(crate::errors::CLIENT_CREDENTIALS_UNSUPPORTED, "Authenticator does not support client credentials")),
        }
    }

    /// The fixed owner made available to the embedding by explicit development configuration.
    pub fn authenticate_default_trust(&self) -> Result<Arc<Principal>> {
        if !auth_step::embedded_owner(self.auth_mode_kind()) {
            return Err(authentication_required());
        }
        self.configured_with_proof(AccountIdentity::root()?, AccountProof::EmbeddedOwner, None, None)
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
        let listed = match &self.authentication {
            Authentication::UserList { users, .. } => users.get(name).map(|account| account.incarnation),
            _ => None,
        };
        auth_step::account_incarnation(self.auth_mode_kind(), name == ROOT_USERNAME, AccountIncarnation::ROOT, listed)
    }

    fn configured_with_proof(
        &self, account: AccountIdentity, proof: AccountProof, refresh: Option<Arc<dyn CredentialRefresh>>, entry: Option<Entry>,
    ) -> Result<Arc<Principal>> {
        let policy = self.configured_policy(&account)?;
        Principal::configured(ConfiguredAuthority { account, policy, proof, refresh, cell: self.cell.clone(), entry }, &self.memory)
    }

    /// What the configuration grants an account, which is nothing unless it says so.
    fn configured_policy(&self, account: &AccountIdentity) -> Result<Arc<AccessPolicy>> {
        Ok(match (&self.authentication, account) {
            (Authentication::SingleRootUser { .. } | Authentication::InsecureLocalRoot, AccountIdentity::Local { name: user, .. })
                if self.is_superuser(user.as_str()) => AccessPolicy::superuser()?,
            (Authentication::UserList { grants, .. }, AccountIdentity::Local { name: user, .. }) => grants.for_subject(Some(user.as_str())),
            #[cfg(feature = "oidc")]
            (Authentication::OpenIdConnect(provider), account) => provider.configured_policy(account),
            _ => AccessPolicy::for_account(None),
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn admit_test_token(
        &self,
        raw: &[u8],
        proof: ConnectionProof,
        bearer: TokenSubject,
        roots: &Arc<PolicyCache>,
        now: WallTime,
    ) -> Result<Arc<Principal>> {
        let proved_key = proof.key().ok_or_else(invalid_bearer)?;
        let token = DatabaseToken::decode_cbor(raw)?;
        let admitted = roots.admit(&token, proved_key, now)?;
        match bearer {
            TokenSubject::Account(account) => Principal::account_role(account, admitted, &self.memory),
            TokenSubject::KeyOnly => Principal::keyed(admitted, &self.memory),
        }
    }


    /// A certificate authenticates the local account named by the SHA-256 digest of its public key.
    pub fn admit_certificate(&self, proof: ConnectionProof) -> Result<Arc<Principal>> {
        let key = proof.key().ok_or_else(authentication_required)?;
        let user = format!("mtls-{}", rtdb_storage_encoding::ordered_hex::hex_bytes(&key));
        let incarnation = self.local_incarnation(&user).ok_or_else(authentication_required)?;
        self.configured_proved(ProvedAccount {
            identity: AccountIdentity::Local { name: UserName::new(&user)?, incarnation: Some(incarnation) },
            refresh: None, entry: None,
        })
    }

    /// Resolves connection authentication when no explicit request credentials are supplied, applying one
    /// canonical precedence across all protocol listeners (`grpc`, `flight-sql`, and `pgwire`):
    /// 1. When `proof.is_keyed()`, authenticate the TLS client certificate ([`Self::admit_certificate`])
    ///    without falling through to rule-selected methods (`Trust`, `Password`, etc.).
    /// 2. Otherwise, select the listener's matching rule for `(user, peer)`:
    ///    - `Some(Method::Trust)` -> admit the trusted principal immediately ([`ConnectionAuth::Trusted`]);
    ///    - `Some(Method::Password | Method::ClientCredentials | Method::DeviceAuth)` -> [`ConnectionAuth::Challenge`];
    ///    - `None` -> [`ConnectionAuth::NoRule`].
    pub fn resolve_connection_auth(
        &self,
        listener: ListenerAuth,
        proof: ConnectionProof,
        user: Option<&str>,
        peer: Option<&str>,
    ) -> Result<ConnectionAuth> {
        if proof.is_keyed() {
            return Ok(ConnectionAuth::Certificate(self.admit_certificate(proof)?));
        }
        let Some(method) = listener.select(self, user, peer)? else { return Ok(ConnectionAuth::NoRule); };
        if let Some(challenge) = challenge_of(method) { return Ok(ConnectionAuth::Challenge(challenge)); }
        let outcome = self.name_trusted(user, peer)?;
        Ok(ConnectionAuth::Trusted(self.admit_configured(outcome)?))
    }

    pub async fn admit_bearer(&self, token: &[u8], roots: &dyn PolicyLookup, now: WallTime) -> Result<Arc<Principal>> {
        let token = DatabaseToken::decode_base64url(token).map_err(|_| invalid_bearer())?;
        let keys = roots.policy_for(token.cell().as_str(), PolicyVersions::default()).await?;
        let verified = keys.admit(&token, token.subject(), now)?;
        Principal::keyed(verified, &self.memory)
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

    fn auth_mode_kind(&self) -> auth_step::AuthModeKind {
        match &self.authentication {
            Authentication::Disabled => auth_step::AuthModeKind::Disabled,
            Authentication::SingleRootUser { .. } => auth_step::AuthModeKind::SingleRoot,
            Authentication::InsecureLocalRoot => auth_step::AuthModeKind::InsecureLocalRoot,
            Authentication::UserList { .. } => auth_step::AuthModeKind::UserList,
            #[cfg(feature = "oidc")]
            Authentication::OpenIdConnect(_) => auth_step::AuthModeKind::OpenIdConnect,
        }
    }

    async fn prove_user_list_password(
        users: &BTreeMap<String, LocalAccount>,
        passwords: &password::PasswordAdmission,
        user: &str,
        password: &str,
    ) -> Result<ProvedAccount> {
        use auth_step::PasswordCheck;
        let check = auth_step::password_check(
            users.get(user).map(|account| (&account.password, account.incarnation)),
            users.values().next().map(|account| &account.password),
        ).ok_or_else(|| password_failed(user))?;
        let hash = match &check {
            PasswordCheck::Listed(hash, _) | PasswordCheck::Decoy(hash) => *hash,
        };
        let verified = passwords.verify(hash, password).await?;
        let incarnation = auth_step::user_list_password_admits(check, verified).ok_or_else(|| password_failed(user))?;
        let identity = AccountIdentity::Local { name: UserName::new(user)?, incarnation: Some(incarnation) };
        Ok(ProvedAccount { identity, refresh: None, entry: None })
    }

    /// Checks a password and no login rule. A listener asks [`Self::password_login`].
    async fn prove_password(&self, user: &str, password: &str) -> Result<ProvedAccount> {
        match (auth_step::password_auth_route(self.auth_mode_kind()), &self.authentication) {
            (auth_step::PasswordAuthRoute::SingleRoot, Authentication::SingleRootUser { password: configured }) => {
                configured.prove(user, password)
            }
            (auth_step::PasswordAuthRoute::UserList, Authentication::UserList { users, passwords, .. }) => {
                Self::prove_user_list_password(users, passwords, user, password).await
            }
            #[cfg(feature = "oidc")]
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
            #[cfg(feature = "oidc")]
            Authentication::OpenIdConnect(provider) =>
                self.configured_proved(provider.authenticate_client_credentials(client_id, client_secret).await?),
            _ => Err(Anomaly::from_code(crate::errors::CLIENT_CREDENTIALS_UNSUPPORTED, "Authenticator does not support client credentials")),
        }
    }

    /// Starts a device authorization for a caller that typed `user`. Whoever answers the provider can be somebody else, so the
    /// login that comes of it is judged by the name that is proved then.
    #[cfg(feature = "oidc")]
    pub async fn start_device_auth(&self, user: &str, remote_address: Option<&str>) -> Result<DeviceAuthorization> {
        match &self.authentication {
            #[cfg(feature = "oidc")]
            Authentication::OpenIdConnect(provider) => provider.device(user, remote_address).await,
            _ => Err(Anomaly::from_code(crate::errors::DEVICE_AUTH_UNSUPPORTED, "Authenticator does not support device authorization")),
        }
    }
}


/// The answer to a login that the rules refuse, under the name that it was asked for.
fn refused_login(entry: &Entry) -> Anomaly {
    use auth_step::Refusal;
    let asked = entry.asked.as_deref().unwrap_or_default();
    match auth_step::refusal_step(entry.by == Method::Password, entry.by == Method::ClientCredentials) {
        Refusal::Password => password_failed(asked),
        Refusal::Client => client_failed(asked),
        Refusal::Unauthenticated => authentication_required(),
    }
}

/// What a listener asks a caller for under this method, which is nothing where the caller is trusted.
fn challenge_of(method: Method) -> Option<AuthChallenge> {
    match method {
        Method::Trust => None,
        Method::Password => Some(AuthChallenge::Password),
        Method::ClientCredentials => Some(AuthChallenge::ClientCredentials),
        Method::DeviceAuth => Some(AuthChallenge::DeviceAuth),
    }
}

fn client_failed(id: &str) -> Anomaly {
    Anomaly::from_code(errors::FAILED, format!("Client credentials authentication failed for client: {id}"))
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

/// An authentication method selected by a listener rule that requires a protocol credential exchange.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthChallenge {
    Password,
    ClientCredentials,
    DeviceAuth,
}

/// Canonical connection-authentication resolution when no explicit request credentials are supplied.
#[derive(Clone)]
pub enum ConnectionAuth {
    /// Authenticated directly from the TLS client certificate carried by [`ConnectionProof`].
    Certificate(Arc<Principal>),
    /// Authenticated immediately via a rule-selected [`Method::Trust`].
    Trusted(Arc<Principal>),
    /// The listener rule selected a method requiring an interactive or explicit credential proof.
    Challenge(AuthChallenge),
    /// No authentication rule matched this connection.
    NoRule,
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

fn invalid_bearer() -> Anomaly {
    Anomaly::from_code(crate::errors::CAPABILITY, "The database bearer cannot be admitted")
}

fn password_failed(user: &str) -> Anomaly {
    Anomaly::from_code(
        crate::errors::FAILED,
        format!("password authentication failed for user: {user}"),
    )
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use std::sync::Mutex;

    use async_trait::async_trait;
    use rtdb_domain::scope::ScopeFilter;
    use rtdb_domain::names::CellName;

    use super::*;

    /// The listed local account `name` at `incarnation`.
    fn listed(name: &str, incarnation: u8) -> BTreeMap<String, LocalAccount> {
        let hash = PasswordHash::BCrypt("$2y$04$bZE2x3EFl5/PyaiWqtN86.5/DQFsDWoUnWAyEPpiT6oJDUpWxzhq.".into());
        [(name.to_owned(), LocalAccount::new(hash, AccountIncarnation::new([incarnation; 16]).unwrap()))].into()
    }

    #[test]
    fn each_root_verifier_compares_the_entire_password_and_still_requires_the_root_name() {
        let first = "a".repeat(128) + "è";
        let second = "a".repeat(128) + "é";
        let configured = RootPassword::new(Secret::new(first.as_str()));
        let rotated = RootPassword::new(Secret::new(second.as_str()));
        for _ in 0..2 {
            assert_eq!(configured.prove(ROOT_USERNAME, &first).unwrap().identity, AccountIdentity::root().unwrap());
            assert!(configured.prove("other", &first).is_err());
            assert!(configured.prove(ROOT_USERNAME, &second).is_err());
            assert!(rotated.prove(ROOT_USERNAME, &first).is_err());
            assert!(rotated.prove(ROOT_USERNAME, &second).is_ok());
        }
    }

    #[test]
    fn one_rule_and_longer_lists_keep_the_deciding_position_and_unknown_address_refusal() {
        let local = MethodRule {
            method: Method::Password, user: Some("alice".into()), remote_address: Some(AddressBlock::parse("10.0.0.0/8").unwrap()),
        };
        let mut rules = vec![local.clone()];
        for count in [1, 2, 17] {
            rules.resize(count, MethodRule::any(Method::Trust));
            let fallback = (count > 1).then_some(Method::Trust);
            assert_eq!(method_for(&rules, Some("alice"), None), None);
            assert_eq!(method_for(&rules, Some("alice"), Some("unknown")), None);
            assert_eq!(method_for(&rules, Some("alice"), Some("::ffff:10.1.1.2")), Some(Method::Password));
            assert_eq!(method_for(&rules, Some("alice"), Some("11.1.1.2")), fallback);
            assert_eq!(method_for(&rules, Some("bob"), None), fallback);
        }
        rules.fill(local);
        rules.push(MethodRule::any(Method::DeviceAuth));
        assert_eq!(method_for(&rules, Some("bob"), None), Some(Method::DeviceAuth));
    }

    #[tokio::test]
    async fn projected_rules_recheck_the_typed_name_proved_name_and_current_peer() {
        let auth = Authenticator::open(AuthConfig::UserList {
            users: BTreeMap::new(), grants: Grants::new(),
            rules: vec![
                MethodRule {
                    method: Method::Password, user: Some("alice".into()), remote_address: Some(AddressBlock::parse("10.0.0.0/8").unwrap()),
                },
                MethodRule::any(Method::Trust),
            ],
        }, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None).await.unwrap();
        let outside = Some("192.0.2.1");
        let inside = Some("10.1.2.3");
        let named = Entry { by: Method::Trust, asked: Some("alice".to_owned()) };
        assert!(!auth.lets_in(&named, "bob", inside));
        assert!(!auth.lets_in(&named, "bob", None));
        assert!(auth.lets_in(&named, "bob", outside));
        let login = auth.name_trusted(Some("alice"), outside).unwrap();
        let principal = auth.admit_configured(login).unwrap();
        assert!(auth.admits_from(&principal, outside).is_ok());
        assert!(auth.admits_from(&principal, inside).is_err());
        assert!(auth.admits_from(&principal, None).is_err());
    }

    #[test]
    fn only_development_trust_supplies_an_owner_without_a_name() {
        use auth_step::AuthModeKind::*;
        for mode in [Disabled, SingleRoot, UserList, OpenIdConnect] {
            assert_eq!(auth_step::trusted_name(mode, None, ROOT_USERNAME), None);
            assert!(!auth_step::embedded_owner(mode));
        }
        assert_eq!(auth_step::trusted_name(InsecureLocalRoot, None, ROOT_USERNAME), Some(ROOT_USERNAME));
        assert_eq!(auth_step::trusted_name(InsecureLocalRoot, Some("alice"), ROOT_USERNAME), Some("alice"));
        assert_eq!(auth_step::rule_name(true, Some("client")), None);
        assert_eq!(auth_step::rule_name(false, Some("alice")), Some("alice"));
    }

    #[test]
    fn only_a_fixed_root_mode_supplies_the_fixed_incarnation() {
        use auth_step::{AuthModeKind::*, account_incarnation};
        for mode in [SingleRoot, InsecureLocalRoot] {
            assert_eq!(account_incarnation(mode, true, 1, None), Some(1));
            assert_eq!(account_incarnation(mode, false, 1, Some(2)), None);
        }
        assert_eq!(account_incarnation(UserList, true, 1, Some(2)), Some(2));
        assert_eq!(account_incarnation(UserList, true, 1, None), None);
        for mode in [Disabled, OpenIdConnect] {
            assert_eq!(account_incarnation(mode, true, 1, Some(2)), None);
        }
    }

    #[test]
    fn a_matching_decoy_password_never_proves_an_incarnation() {
        use auth_step::{PasswordCheck, password_check, user_list_password_admits};
        assert!(password_check::<u8, u8>(None, None).is_none());
        let decoy = password_check::<u8, u8>(None, Some(1)).unwrap();
        assert!(matches!(&decoy, PasswordCheck::Decoy(1)));
        assert_eq!(user_list_password_admits(decoy, true), None);
        for verified in [false, true] {
            let check = password_check(Some((2, 42)), Some(1)).unwrap();
            assert!(matches!(&check, PasswordCheck::Listed(2, 42)));
            assert_eq!(user_list_password_admits(check, verified), verified.then_some(42));
        }
    }

    #[test]
    fn one_listed_account_is_exclusive_only_without_trust() {
        use auth_step::{PasswordAccounts::Listed, one_password_account};
        assert!(one_password_account(Listed { count: 1, trust: false }));
        assert!(!one_password_account(Listed { count: 1, trust: true }));
        assert!(!one_password_account(Listed { count: 2, trust: false }));
    }

    #[test]
    fn a_configured_grant_id_names_the_deciding_entry() {
        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let alice = rtdb_domain::tenant::PrincipalIdentity::Local { realm, subject: "alice".into(), incarnation: AccountIncarnation::from_bytes([1; 16]) };
        let read = PolicyGrant::rights(RightSet::only(Right::Read));
        let policy = AccessPolicy::from_grants(read.clone(), [("orders".to_owned(), read.clone().with_control().unwrap())].into());
        let default = policy.grant_id_on(&alice, "other");
        assert_eq!(default, policy.grant_id_on(&alice, "third"));
        assert_eq!(default, rtdb_trust::actor::configured_grant(&alice, "*", RightSet::only(Right::Read), false));
        let orders = policy.grant_id_on(&alice, "orders");
        assert_ne!(orders, default);
        assert_eq!(orders, rtdb_trust::actor::configured_grant(&alice, "orders", RightSet::only(Right::Read), true));
    }

    #[test]
    fn the_revision_hashes_the_sorted_entries_including_the_implicit_default() {
        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let account = |name: &str, incarnation| rtdb_domain::tenant::PrincipalIdentity::Local {
            realm: realm.clone(), subject: name.to_owned(), incarnation,
        };
        let expected = |mut entries: Vec<[u8; 32]>| -> [u8; 32] {
            entries.sort_unstable();
            let mut hash = Sha256::new_with_prefix(b"rtdb.authz/configured-policy/v1\0");
            hash.update((entries.len() as u64).to_be_bytes());
            for entry in entries { hash.update(entry); }
            hash.finalize().into()
        };
        assert_eq!(AuthConfig::Disabled.policy_digest(&realm).unwrap(), expected(vec![]));
        let root = account(ROOT_USERNAME, AccountIncarnation::ROOT);
        let entry = rtdb_trust::actor::configured_grant(&root, "*", RightSet::ALL, true);
        assert_eq!(AuthConfig::InsecureLocalRoot.policy_digest(&realm).unwrap(), expected(vec![entry]));
        let rights = RightSet::only(Right::Read);
        let config = AuthConfig::UserList {
            users: listed("alice", 1), rules: Vec::new(),
            grants: [("alice".to_owned(), [("orders".to_owned(), PolicyGrant::rights(rights))].into())].into(),
        };
        let incarnation = AccountIncarnation::new([1; 16]).unwrap();
        let alice = account("alice", incarnation);
        assert_eq!(config.policy_digest(&realm).unwrap(), expected(vec![
            local_incarnation_id(&realm, "alice", incarnation),
            rtdb_trust::actor::configured_grant(&alice, "*", RightSet::NONE, false),
            rtdb_trust::actor::configured_grant(&alice, "orders", rights, false),
        ]));
    }

    #[test]
    fn the_configured_policy_digest_names_every_grant_and_nothing_else() {
        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let read = PolicyGrant::rights(RightSet::only(Right::Read));
        let list = |grants: Grants, users: BTreeMap<String, LocalAccount>, rules: Vec<MethodRule>| AuthConfig::UserList { users, rules, grants };
        let grants = |rights: RightSet| -> Grants {
            [("alice".to_owned(), [("*".to_owned(), read.clone()), ("orders".to_owned(), PolicyGrant::rights(rights))].into())].into()
        };
        assert_eq!(list(grants(RightSet::only(Right::Read)), BTreeMap::new(), Vec::new()).policy_digest(&realm).unwrap_err().code, rtdb_trust::principal::errors::USER_NAME,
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
            [("alice".to_owned(), LocalAccount::new(PasswordHash::bcrypt(password, rtdb_effects::system::entropy().as_ref()).unwrap(), AccountIncarnation::new([incarnation; 16]).unwrap()))].into()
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
    impl PolicyLookup for RecordedPolicy {
        async fn policy_for(&self, _: &str, _: PolicyVersions) -> Result<Arc<PolicyCache>> {
            unreachable!("configured access reads no capability roots")
        }

        fn require_policy(&self, _: &str, digest: &[u8; 32]) -> Result<()> {
            if *self.0.lock().unwrap() == *digest { Ok(()) } else {
                Err(Anomaly::from_code(rtdb_trust::errors::CONFIGURATION_DRIFT, "Access policy differs"))
            }
        }


    }

    #[tokio::test]
    async fn a_configured_footprint_release_requires_current_whole_database_authority() {
        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let rights = RightSet::only(Right::ReadFootprint);
        let grants = [
            ("allowed".to_owned(), PolicyGrant::rights(rights)),
            ("rows".to_owned(), PolicyGrant::rights(RightSet::only(Right::Read))),
        ];
        let config = AuthConfig::UserList {
            users: listed("alice", 1), rules: Vec::new(), grants: [("alice".to_owned(), grants.into())].into(),
        };
        let recorded = Arc::new(RecordedPolicy(Mutex::new(config.policy_digest(&realm).unwrap())));
        let auth = Authenticator::open_in_cell(
            config, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), rtdb_effects::system::entropy().as_ref(), None, realm, recorded.clone(),
        ).await.unwrap();
        let alice = auth.configured_named(UserName::new("alice").unwrap()).unwrap();
        let second = auth.configured_named(UserName::new("alice").unwrap()).unwrap();
        assert!(!Arc::ptr_eq(&alice, &second));
        let policy = auth.configured_policy(alice.account().unwrap()).unwrap();
        assert!(Arc::ptr_eq(&policy, &auth.configured_policy(second.account().unwrap()).unwrap()));
        let other = auth.configured_named(UserName::new("Alice").unwrap()).unwrap();
        assert!(!other.reads_some_footprint().unwrap());
        assert!(second.reads_some_footprint().unwrap());
        assert!(alice.configured_footprint("allowed").is_ok());
        assert!(alice.configured_footprint("rows").is_err());
        *recorded.0.lock().unwrap() = [9; 32];
        assert!(alice.configured_footprint("allowed").is_err());
        assert!(second.reads_some_footprint().is_err());
    }

    #[tokio::test]
    async fn a_cell_node_decides_configured_access_only_at_the_recorded_policy_revision() {

        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let rights = RightSet::only(Right::Read).with(Right::Write);
        let config = AuthConfig::UserList {
            users: listed("alice", 1), rules: Vec::new(),
            grants: [("alice".to_owned(), [("orders".to_owned(), PolicyGrant::rights(rights))].into())].into(),
        };
        let recorded = Arc::new(RecordedPolicy(Mutex::new(config.policy_digest(&realm).unwrap())));
        let auth = Authenticator::open_in_cell(
            config.clone(), MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), rtdb_effects::system::entropy().as_ref(), None, realm.clone(), recorded.clone(),
        ).await.unwrap();
        let account = || ProvedAccount {
            identity: AccountIdentity::Local { name: UserName::new("alice").unwrap(), incarnation: Some(AccountIncarnation::new([1; 16]).unwrap()) },
            refresh: None,
            entry: None,
        };
        let alice = auth.configured(account()).unwrap();
        alice.authorize_scoped("orders", Right::Write).unwrap();
        alice.revalidate(Timestamp(0)).await.unwrap();

        *recorded.0.lock().unwrap() = [9; 32];
        let drift = public::CONFIGURATION_DRIFT;
        assert_eq!(alice.authorize_scoped("orders", Right::Read).unwrap_err().code.detail, Some(drift), "a drifted node decides no configured read");
        assert_eq!(alice.authorize_scoped("orders", Right::Write).unwrap_err().code.detail, Some(drift), "a drifted node decides no configured write");
        assert!(alice.revalidate(Timestamp(0)).await.is_err());

        let outside = Authenticator::open(config, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None).await.unwrap();
        let alice = outside.configured(account()).unwrap();
        alice.authorize_scoped("orders", Right::Write).unwrap();
    }

    #[tokio::test]
    async fn table_reader_requires_every_table_and_never_grants_database_writes() {
        use rtdb_domain::typed_tables::TableName;
        let orders = TableName::new("app", "orders").unwrap();
        let users = TableName::new("app", "users").unwrap();
        let grant = PolicyGrant::table_reader([orders.clone()].into()).unwrap();
        let reader = verified_user("reader", [("shop".to_owned(), grant)].into()).await;
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        assert!(reader.authorize_scoped("shop", Right::Read).is_err());
        assert!(reader.bind_table_read("shop", [&orders, &users].into_iter(), &memory).is_err());
        assert!(reader.bind_table_read("other", [&orders].into_iter(), &memory).is_err());
        assert!(reader.bind_table_read("shop", std::iter::empty(), &memory).is_err());
        let call = reader.bind_table_read("shop", [&orders].into_iter(), &memory).unwrap();
        assert!(call.authorize_scoped("shop", Right::Read).is_ok());
        assert!(call.authorize_scoped("shop", Right::Write).is_err());
    }

    async fn verified_user(user: &str, grants: BTreeMap<String, PolicyGrant>) -> Arc<Principal> {
        verified_incarnation(user, 1, "fixture-password", grants).await
    }

    async fn verified_incarnation(user: &str, incarnation: u8, password: &str, grants: BTreeMap<String, PolicyGrant>) -> Arc<Principal> {
        let account = LocalAccount::new(PasswordHash::bcrypt(password, rtdb_effects::system::entropy().as_ref()).unwrap(), AccountIncarnation::new([incarnation; 16]).unwrap());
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
        assert_eq!(first.receipt_owner(), rotated.receipt_owner(), "a password change keeps the key space");
        assert_ne!(first.receipt_owner(), reassigned.receipt_owner(), "a reassigned name is another key space");
    }

    /// N-L2 (I1, I2): the tenant member and the stable actor, which key audiences, permits and birth
    /// bindings, survive a password change and never pass to the next holder of the name.
    #[tokio::test]
    async fn a_reassigned_local_name_is_another_actor_and_a_password_change_is_not() {
        use rtdb_domain::tenant::DatabaseAudience;

        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let first = verified_incarnation("alice", 1, "one", BTreeMap::new()).await;
        let rotated = verified_incarnation("alice", 1, "two", BTreeMap::new()).await;
        let reassigned = verified_incarnation("alice", 2, "one", BTreeMap::new()).await;
        assert_eq!(first.stable_actor(&cell), rotated.stable_actor(&cell));
        assert_ne!(first.stable_actor(&cell), reassigned.stable_actor(&cell));
        let audience = DatabaseAudience::provision(first.stable_actor(&cell).unwrap(), None).unwrap();
        assert!(audience.admits(&cell, rotated.tenant_member().unwrap()));
        assert!(!audience.admits(&cell, reassigned.tenant_member().unwrap()));
    }

    #[tokio::test]
    async fn a_grant_change_keeps_the_actors_receipt_namespace() {
        let write = RightSet::only(Right::Read).with(Right::Write);
        let wide = verified_user("alice", BTreeMap::from([("orders".to_owned(), PolicyGrant::rights(RightSet::ALL))])).await;
        let narrowed = verified_user("alice", BTreeMap::from([("orders".to_owned(), PolicyGrant::rights(write))])).await;
        let none = verified_user("alice", BTreeMap::new()).await;
        assert_ne!(wide.rights_on("orders"), narrowed.rights_on("orders"));
        for other in [&narrowed, &none] {
            assert_eq!(wide.receipt_owner(), other.receipt_owner(), "a grant change keeps the key space");
        }
        let bob = verified_user("bob", BTreeMap::from([("orders".to_owned(), PolicyGrant::rights(RightSet::ALL))])).await;
        assert_ne!(wide.receipt_owner(), bob.receipt_owner(), "another account is another key space");
        let named = Authenticator::open(AuthConfig::SingleRootUser { password: Secret::new("correct") },
            MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None).await.unwrap();
        let unproved = named.configured_named(UserName::new(ROOT_USERNAME).unwrap()).unwrap();
        let proved = named.verify_password(ROOT_USERNAME, "correct").await.unwrap();
        assert_eq!(unproved.receipt_owner(), proved.receipt_owner(), "a named account owns its account's key space");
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
    async fn decision_write_coverage_is_independent_of_read_access() {
        use rtdb_domain::scope::{RowAnswers, RowWrites};

        let read = RightSet::only(Right::Read);
        let write = read.with(Right::Write);
        let grants = BTreeMap::from([
            ("whole".to_owned(), PolicyGrant::rights(write)),
            ("reader".to_owned(), PolicyGrant::rights(read)),
            ("sender".to_owned(), PolicyGrant::rights(RightSet::only(Right::Write))),
        ]);
        let principal = verified_user("writer", grants).await;

        let whole = principal.decision_visibility("whole");
        assert_eq!(whole.read_scope(), &ScopeFilter::Database);
        assert_eq!(whole.row_writes(), RowWrites::Given);
        assert!(whole.require_read().is_ok());
        assert!(whole.may_write());

        let reader = principal.decision_visibility("reader");
        assert_eq!(reader.read_scope(), &ScopeFilter::Database);
        assert_eq!(reader.row_writes(), RowWrites::Refused);
        assert!(reader.require_read().is_ok());
        assert!(!reader.may_write());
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
        assert_eq!(refusal("reads", read.with(Right::Write)), rtdb_trust::principal::errors::READ_ONLY_GRANT);
        assert_eq!(refusal("writes", read.with(Right::Write)), rtdb_trust::principal::errors::DATABASE_NOT_GRANTED);
        assert_eq!(refusal("both", RightSet::NONE), rtdb_trust::principal::errors::DATABASE_NOT_GRANTED);
    }

    #[tokio::test]
    async fn whole_database_checks_require_unrestricted_visibility_after_checking_rights() {
        let both = RightSet::only(Right::Read).with(Right::Write);
        let grants = [
            ("*".into(), PolicyGrant::rights(RightSet::NONE)),
            ("public".into(), PolicyGrant::rights(RightSet::only(Right::Read))),
            ("whole".into(), PolicyGrant::rights(both)),
        ].into();
        let principal = verified_user("author", grants).await;
        assert!(principal.authorize_whole("public", Right::Read).is_ok());
        assert!(principal.authorize_whole("whole", Right::Write).is_ok());
        assert_eq!(principal.authorize_whole("public", Right::Write).unwrap_err().code, rtdb_trust::principal::errors::READ_ONLY_GRANT);
        assert_eq!(principal.authorize_whole("absent", Right::Read).unwrap_err().code, rtdb_trust::principal::errors::DATABASE_NOT_GRANTED);
    }

    #[tokio::test]
    async fn resolve_connection_auth_prioritizes_mtls_over_trust_and_password_and_admits_anonymous_trust() {
        let cert_key = [0x42u8; 32];
        let mtls_name = format!("mtls-{}", rtdb_storage_encoding::ordered_hex::hex_bytes(&cert_key));
        let memory = MemoryBudget::new(1 << 20);

        let trust_and_mtls = Authenticator::open(
            AuthConfig::UserList {
                users: listed(&mtls_name, 1),
                rules: vec![MethodRule::any(Method::Trust)],
                grants: Grants::new(),
            },
            Arc::clone(&memory),
            rtdb_effects::system::monotonic(),
            None,
        )
        .await
        .unwrap();

        // Keyed mTLS proof takes precedence over a matching Trust rule (Gap B).
        let ConnectionAuth::Certificate(cert_principal) = trust_and_mtls
            .resolve_connection_auth(ListenerAuth::Tls, ConnectionProof::Keyed(cert_key), Some("untrusted"), Some("127.0.0.1"))
            .unwrap()
        else {
            panic!("expected certificate authentication to take precedence over Trust");
        };
        assert_eq!(cert_principal.user_id(), Some(mtls_name.as_str()));
        assert!(cert_principal.proved_account().is_some());

        // An unrecognized client certificate is refused rather than falling through to Trust.
        assert!(trust_and_mtls
            .resolve_connection_auth(ListenerAuth::Tls, ConnectionProof::Keyed([0x99; 32]), Some("untrusted"), Some("127.0.0.1"))
            .is_err());

        // Without a client certificate, matching Trust rule admits the trusted principal (Gap A).
        let ConnectionAuth::Trusted(trusted_principal) = trust_and_mtls
            .resolve_connection_auth(ListenerAuth::Plain, ConnectionProof::Anonymous, Some("alice"), Some("127.0.0.1"))
            .unwrap()
        else {
            panic!("expected Trust authentication without client certificate");
        };
        assert_eq!(trusted_principal.user_id(), Some("alice"));
        assert!(trusted_principal.proved_account().is_none());

        // Keyed mTLS proof also takes precedence over a matching Password rule.
        let password_and_mtls = Authenticator::open(
            AuthConfig::UserList {
                users: listed(&mtls_name, 1),
                rules: vec![MethodRule::any(Method::Password)],
                grants: Grants::new(),
            },
            Arc::clone(&memory),
            rtdb_effects::system::monotonic(),
            None,
        )
        .await
        .unwrap();
        let ConnectionAuth::Certificate(cert_principal) = password_and_mtls
            .resolve_connection_auth(ListenerAuth::Tls, ConnectionProof::Keyed(cert_key), Some("alice"), Some("127.0.0.1"))
            .unwrap()
        else {
            panic!("expected certificate authentication to take precedence over Password");
        };
        assert_eq!(cert_principal.user_id(), Some(mtls_name.as_str()));

        // Without a client certificate, Password rule challenges on TLS and fails on Plain.
        assert!(matches!(
            password_and_mtls
                .resolve_connection_auth(ListenerAuth::Tls, ConnectionProof::Anonymous, Some("alice"), Some("127.0.0.1"))
                .unwrap(),
            ConnectionAuth::Challenge(AuthChallenge::Password)
        ));
        assert_eq!(
            password_and_mtls
                .resolve_connection_auth(ListenerAuth::Plain, ConnectionProof::Anonymous, Some("alice"), Some("127.0.0.1"))
                .map(drop)
                .unwrap_err()
                .code,
            errors::PLAIN_LISTENER_SECRET
        );

        // InsecureLocalRoot admits Trust without a user name on loopback and returns NoRule off loopback.
        let local = Authenticator::open(
            AuthConfig::InsecureLocalRoot,
            Arc::clone(&memory),
            rtdb_effects::system::monotonic(),
            None,
        )
        .await
        .unwrap();
        let ConnectionAuth::Trusted(root) = local
            .resolve_connection_auth(ListenerAuth::Plain, ConnectionProof::Anonymous, None, Some("127.0.0.1"))
            .unwrap()
        else {
            panic!("expected loopback Trust on InsecureLocalRoot");
        };
        assert_eq!(root.user_id(), Some(ROOT_USERNAME));
        assert!(matches!(
            local
                .resolve_connection_auth(ListenerAuth::Plain, ConnectionProof::Anonymous, None, Some("192.0.2.1"))
                .unwrap(),
            ConnectionAuth::NoRule
        ));
    }

}
