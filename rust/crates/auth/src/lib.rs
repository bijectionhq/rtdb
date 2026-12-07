//! Native authentication, workload permits and current capability trust roots.

mod admission;
mod http;
mod managed_workload_oidc;
mod oidc;
mod password;
mod identity;
mod visibility_scope;
mod workload_grant;

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_crypto::ConnectionProof;
use rtdb_effects::WallClock;
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Code, ForbiddenKind, IncorrectKind, Kind, Result}, timestamp::Timestamp};
use rtdb_trust::rights::{Right, RightSet};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

pub use admission::{GrantView, Permit, Verb};
pub use http::{HttpRequest, HttpResponse, HttpTransport, NativeHttp};
pub use managed_workload_oidc::{ManagedWorkloadOidcConfig, ScopedAudienceIssuerConfig, WorkloadIssuerConfig};
pub use oidc::{DeviceAuthorization, OidcConfig};
pub use password::PasswordHash;
pub use identity::{DatabaseAccess, SessionIdentity};
pub use visibility_scope::VerifiedLabelScope;
pub use workload_grant::{CAPABILITY_CHAIN_HEADER, MAX_CAPABILITY_CHAIN_HEADER_BYTES, OriginalCustodyOperation, PlacementFence, CurrentWorkloadScope, FundedAppointment, GrantKind, ServingAdmission, ServingGrantRoute, WorkloadScopeLookup, VerifiedWorkloadGrant, WorkloadGrantConfig, WorkloadOperation};

#[derive(Clone)]
pub struct Secret(Zeroizing<String>);
impl Secret {
    pub fn new(value: impl Into<String>) -> Self { Self(Zeroizing::new(value.into())) }
    pub fn expose(&self) -> &str { self.0.as_str() }
}
impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("[REDACTED]") }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Method { Trust, Password, DeviceAuth, ClientCredentials }

pub const PLAIN_LISTENER_SECRET: Code = Code::new(
    "rtdb.auth/plain-listener-secret",
    Kind::Incorrect(IncorrectKind::Invalid),
);

pub const CHAIN_REQUIRES_KEY: Code = Code::new(
    "rtdb.auth/chain-requires-key",
    Kind::Forbidden(ForbiddenKind::NoMatchingRule),
);

/// Authentication methods permitted on a plaintext (non-TLS) listener.
/// No method carrying a reusable secret on the wire exists in this enum (N-4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PlainMethod { Trust, DeviceAuth }

impl TryFrom<Method> for PlainMethod {
    type Error = Anomaly;
    fn try_from(method: Method) -> Result<Self> {
        match method {
            Method::Trust => Ok(Self::Trust),
            Method::DeviceAuth => Ok(Self::DeviceAuth),
            Method::Password | Method::ClientCredentials => Err(Anomaly::from_code(
                PLAIN_LISTENER_SECRET,
                "Password and client-credentials authentication require a TLS listener",
            )),
        }
    }
}

impl From<PlainMethod> for Method {
    fn from(method: PlainMethod) -> Self {
        match method {
            PlainMethod::Trust => Self::Trust,
            PlainMethod::DeviceAuth => Self::DeviceAuth,
        }
    }
}

/// Authentication methods permitted on a TLS listener (N-4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TlsMethod { Trust, DeviceAuth, Password, ClientCredentials }

impl From<Method> for TlsMethod {
    fn from(method: Method) -> Self {
        match method {
            Method::Trust => Self::Trust,
            Method::DeviceAuth => Self::DeviceAuth,
            Method::Password => Self::Password,
            Method::ClientCredentials => Self::ClientCredentials,
        }
    }
}

impl From<TlsMethod> for Method {
    fn from(method: TlsMethod) -> Self {
        match method {
            TlsMethod::Trust => Self::Trust,
            TlsMethod::DeviceAuth => Self::DeviceAuth,
            TlsMethod::Password => Self::Password,
            TlsMethod::ClientCredentials => Self::ClientCredentials,
        }
    }
}

/// A listener authentication rule typed by its transport method set.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListenerRule<M> {
    pub method: M,
    pub user: Option<String>,
    pub remote_address: Option<AddressBlock>,
}

impl<M> ListenerRule<M> {
    pub fn any(method: M) -> Self {
        Self { method, user: None, remote_address: None }
    }
}

impl TryFrom<MethodRule> for ListenerRule<PlainMethod> {
    type Error = Anomaly;
    fn try_from(rule: MethodRule) -> Result<Self> {
        Ok(Self {
            method: PlainMethod::try_from(rule.method)?,
            user: rule.user,
            remote_address: rule.remote_address,
        })
    }
}

impl From<MethodRule> for ListenerRule<TlsMethod> {
    fn from(rule: MethodRule) -> Self {
        Self {
            method: TlsMethod::from(rule.method),
            user: rule.user,
            remote_address: rule.remote_address,
        }
    }
}

/// Transport-typed listener authentication rules (N-4).
/// Reusable-secret rules are unrepresentable under `Plain`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ListenerAuth {
    Plain { rules: Vec<ListenerRule<PlainMethod>> },
    Tls { rules: Vec<ListenerRule<TlsMethod>> },
}

impl ListenerAuth {
    pub fn plain_from_rules(rules: &[MethodRule]) -> Result<Self> {
        let rules = rules
            .iter()
            .cloned()
            .map(ListenerRule::<PlainMethod>::try_from)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self::Plain { rules })
    }

    pub fn tls_from_rules(rules: &[MethodRule]) -> Self {
        let rules = rules.iter().cloned().map(ListenerRule::<TlsMethod>::from).collect();
        Self::Tls { rules }
    }

    pub fn is_tls(&self) -> bool {
        matches!(self, Self::Tls { .. })
    }

    pub fn method_for(&self, user: Option<&str>, remote_address: Option<&str>) -> Option<Method> {
        let caller = remote_address.and_then(|address| address.parse::<IpAddr>().ok());
        match self {
            Self::Plain { rules } => match_typed_rule(rules, user, caller).map(Method::from),
            Self::Tls { rules } => match_typed_rule(rules, user, caller).map(Method::from),
        }
    }
}

fn match_typed_rule<M: Copy>(rules: &[ListenerRule<M>], user: Option<&str>, caller: Option<IpAddr>) -> Option<M> {
    for rule in rules {
        if rule.user.as_deref().is_some_and(|required| Some(required) != user) { continue; }
        let Some(block) = &rule.remote_address else { return Some(rule.method) };
        let caller = caller?;
        if block.contains(caller) { return Some(rule.method); }
    }
    None
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MethodRule {
    pub method: Method,
    pub user: Option<String>,
    pub remote_address: Option<AddressBlock>,
}
impl MethodRule {
    pub fn any(method: Method) -> Self { Self { method, user: None, remote_address: None } }
}

/// An IP address or CIDR block that a rule's `remoteAddress` names; a bare address is a full /32 or /128.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct AddressBlock { text: String, network: IpAddr, prefix_length: u8 }

impl AddressBlock {
    pub fn parse(text: &str) -> Result<Self> {
        let malformed = || Anomaly::incorrect("xtdb.authn/invalid-remote-address", format!("remoteAddress must be an IP address or CIDR block: {text}"));
        let (address, prefix) = match text.split_once('/') { Some((address, prefix)) => (address, Some(prefix)), None => (text, None) };
        // Java turns IPv4-mapped IPv6 into plain IPv4, so `::ffff:10.0.0.0/8` is 10.0.0.0/8 and `::ffff:0:0/96` is malformed.
        let network = address.parse::<IpAddr>().map_err(|_| malformed())?.to_canonical();
        let maximum = if network.is_ipv4() { 32 } else { 128 };
        let prefix_length = match prefix {
            None => maximum,
            Some(prefix) if (1..=3).contains(&prefix.len()) && prefix.bytes().all(|byte| byte.is_ascii_digit()) =>
                prefix.parse::<u8>().ok().filter(|length| *length <= maximum).ok_or_else(malformed)?,
            Some(_) => return Err(malformed()),
        };
        Ok(Self { text: text.to_owned(), network, prefix_length })
    }

    pub fn as_str(&self) -> &str { &self.text }

    pub fn contains(&self, address: IpAddr) -> bool {
        let mask = |bits: u32| if self.prefix_length == 0 { 0 } else { u128::MAX << (bits - u32::from(self.prefix_length)) };
        match (self.network, address.to_canonical()) {
            (IpAddr::V4(network), IpAddr::V4(address)) => {
                let mask = mask(32) as u32;
                u32::from(network) & mask == u32::from(address) & mask
            }
            (IpAddr::V6(network), IpAddr::V6(address)) => {
                let mask = mask(128);
                u128::from(network) & mask == u128::from(address) & mask
            }
            _ => false,
        }
    }
}

impl TryFrom<String> for AddressBlock {
    type Error = Anomaly;
    fn try_from(text: String) -> Result<Self> { Self::parse(&text) }
}
impl From<AddressBlock> for String {
    fn from(block: AddressBlock) -> Self { block.text }
}

/// Matches in order; an address-constrained matching user rejects an unknown address immediately.
/// A remote address that isn't an IP literal is treated as unknown.
pub fn method_for(rules: &[MethodRule], user: Option<&str>, remote_address: Option<&str>) -> Option<Method> {
    let caller = remote_address.and_then(|address| address.parse::<IpAddr>().ok());
    for rule in rules {
        if rule.user.as_deref().is_some_and(|required| Some(required) != user) { continue; }
        let Some(block) = &rule.remote_address else { return Some(rule.method) };
        let caller = caller?;
        if block.contains(caller) { return Some(rule.method); }
    }
    None
}

#[derive(Clone, Debug)]
pub enum AuthConfig {
    SingleRootUser { password: Option<Secret> },
    /// A named user's exact database rule takes priority over its `*` default.
    UserList { users: BTreeMap<String, PasswordHash>, rules: Vec<MethodRule>, grants: Grants },
    OpenIdConnect(OidcConfig),
    ManagedWorkloadOidc(Box<ManagedWorkloadOidcConfig>),
}

pub type Grants = BTreeMap<String, BTreeMap<String, RightSet>>;

pub struct AccessPolicy {
    default: RightSet,
    overrides: BTreeMap<String, RightSet>,
}

impl AccessPolicy {
    pub fn new(default: RightSet, overrides: BTreeMap<String, RightSet>) -> Self {
        Self { default, overrides }
    }

    fn from_config(overrides: Option<BTreeMap<String, RightSet>>) -> Self {
        match overrides {
            Some(mut overrides) => {
                let default = overrides.remove("*").unwrap_or_default();
                Self::new(default, overrides)
            }
            None => Self::new(RightSet::only(Right::Read).with(Right::Write), BTreeMap::new()),
        }
    }

    fn rights_on(&self, database: &str) -> RightSet {
        self.overrides.get(database).copied().unwrap_or(self.default)
    }
}

impl AuthConfig {
    pub fn uses_remote_address(&self) -> bool {
        let rules = match self {
            Self::SingleRootUser { .. } | Self::ManagedWorkloadOidc(_) => return false,
            Self::UserList { rules, .. } => rules,
            Self::OpenIdConnect(config) => &config.rules,
        };
        rules.iter().any(|rule| rule.remote_address.is_some())
    }
}

/// Trusts every connection: the server configuration, not the library, reads `RTDB_PASSWORD`.
impl Default for AuthConfig {
    fn default() -> Self { Self::SingleRootUser { password: None } }
}

enum Authentication {
    SingleRootUser { password: Option<Secret> },
    UserList { users: BTreeMap<String, PasswordHash>, rules: Vec<MethodRule>, grants: Grants, passwords: password::PasswordAdmission },
    OpenIdConnect(Arc<oidc::Provider>),
    ManagedWorkloadOidc(managed_workload_oidc::ManagedWorkloadOidc),
}

pub struct Authenticator { authentication: Authentication, memory: Arc<MemoryBudget> }
impl Authenticator {
    pub async fn open_native(config: AuthConfig, memory: Arc<MemoryBudget>, wall: Arc<dyn WallClock>,
        timeout: Duration, maximum_response_bytes: usize) -> Result<Arc<Self>> {
        let config = match config {
            AuthConfig::ManagedWorkloadOidc(config) => {
                let providers = managed_workload_oidc::ManagedWorkloadOidc::open(
                    *config, Arc::clone(&memory), wall, timeout, maximum_response_bytes,
                ).await?;
                return Ok(Arc::new(Self { authentication: Authentication::ManagedWorkloadOidc(providers), memory }));
            }
            config => config,
        };
        let issuer_ca_pem = match &config {
            AuthConfig::OpenIdConnect(config) => config.issuer_ca_pem.as_deref(),
            _ => None,
        };
        let http = Arc::new(NativeHttp::with_issuer_ca(Arc::clone(&memory), timeout, maximum_response_bytes, issuer_ca_pem)?);
        Self::open(config, memory, wall, http).await
    }

    /// Discovery completes before returning; no task or runtime is started by this factory.
    pub async fn open(config: AuthConfig, memory: Arc<MemoryBudget>, wall: Arc<dyn WallClock>, http: Arc<dyn HttpTransport>) -> Result<Arc<Self>> {
        let authentication = match config {
            AuthConfig::SingleRootUser { password } => Authentication::SingleRootUser { password },
            AuthConfig::UserList { users, rules, grants } => {
                let passwords = password::PasswordAdmission::new(users.values())?;
                Authentication::UserList { users, rules, grants, passwords }
            }
            AuthConfig::OpenIdConnect(config) => Authentication::OpenIdConnect(oidc::Provider::open(config, Arc::clone(&memory), wall, http).await?),
            AuthConfig::ManagedWorkloadOidc(_) => return Err(Anomaly::incorrect(
                "rtdb.auth/managed-workload-oidc-config", "Managed workload issuers require separate native HTTPS transports",
            )),
        };
        Ok(Arc::new(Self { authentication, memory }))
    }
    pub fn method_for(&self, user: Option<&str>, remote_address: Option<&str>) -> Option<Method> {
        match &self.authentication {
            Authentication::SingleRootUser { password } => Some(if password.is_some() { Method::Password } else { Method::Trust }),
            Authentication::UserList { rules, .. } => method_for(rules, user, remote_address),
            Authentication::OpenIdConnect(provider) => method_for(&provider.rules, user, remote_address),
            Authentication::ManagedWorkloadOidc(_) => Some(Method::ClientCredentials),
        }
    }
    pub fn known_users(&self) -> Vec<String> {
        match &self.authentication { Authentication::UserList { users, .. } => users.keys().cloned().collect(), _ => vec!["xtdb".into()] }
    }
    pub fn is_superuser(&self, user: &str) -> bool {
        user == "xtdb" && !matches!(self.authentication, Authentication::OpenIdConnect(_) | Authentication::ManagedWorkloadOidc(_))
    }

    pub fn trust_outcome(&self, user: Option<&str>, remote_address: Option<&str>) -> Result<MethodOutcome> {
        match self.method_for(user, remote_address) {
            Some(Method::Trust) => {
                let name = match (user, &self.authentication) {
                    (Some(user), _) => user,
                    (None, Authentication::SingleRootUser { password: None }) => "xtdb",
                    (None, _) => return Err(authentication_required()),
                };
                Ok(MethodOutcome::Named(UserName::new(name)?))
            }
            None => Ok(MethodOutcome::NoRule),
            Some(_) => Err(authentication_required()),
        }
    }

    pub fn authenticate_default_trust(&self) -> Result<Arc<Principal>> {
        match self.trust_outcome(None, None)? {
            MethodOutcome::Named(name) => self.configured(AccountIdentity::Local(name)),
            MethodOutcome::Proved(account) => self.configured(account),
            MethodOutcome::NoRule => Err(authentication_required()),
        }
    }

    pub fn authenticate_trusted(&self, user: &str) -> Result<Arc<Principal>> {
        self.configured(AccountIdentity::Local(UserName::new(user)?))
    }

    pub fn configured(&self, account: AccountIdentity) -> Result<Arc<Principal>> {
        let grants = match (&self.authentication, &account) {
            (Authentication::UserList { grants, .. }, AccountIdentity::Local(user)) => grants.get(user.as_str()).cloned(),
            _ => None,
        };
        Principal::configured(account, AccessPolicy::from_config(grants), &self.memory)
    }

    pub fn authenticate_capability_chain(&self, raw: &[u8], certificate: Option<[u8; 32]>, now: Timestamp) -> Result<Arc<Principal>> {
        let grant = VerifiedWorkloadGrant::from_capability_chain(raw, certificate, now)?;
        let certificate = grant.client_certificate().ok_or_else(workload_grant::invalid_grant)?;
        let certificate_name = format!("mtls:sha256:{}", URL_SAFE_NO_PAD.encode(certificate));
        Principal::admit(Authority::Scoped {
            bearer: ScopedBearer::Certificate(certificate_name),
            scope: Scope::Workload(grant),
        }, &self.memory)
    }

    /// Admits a login from the matched rule's [`MethodOutcome`], an optional capability chain,
    /// and the transport's non-optional [`ConnectionProof`] (N-7).
    ///
    /// A chain on `ConnectionProof::Anonymous` is refused before the verifier runs.
    /// `Proved` + chain yields account-capability authority; `Named | NoRule` + chain yields
    /// key-only authority (`mtls:sha256:<leaf key>`); no chain yields configured authority
    /// for `Proved | Named` and refuses `NoRule` with `ForbiddenKind::NoMatchingRule`.
    pub fn admit_login(
        &self,
        outcome: MethodOutcome,
        chain: Option<&[u8]>,
        proof: ConnectionProof,
        now: Timestamp,
    ) -> Result<Arc<Principal>> {
        match chain {
            Some(raw) => {
                let key = proof.key().ok_or_else(|| {
                    Anomaly::from_code(CHAIN_REQUIRES_KEY, "A capability chain requires a TLS client key proof")
                })?;
                let grant = VerifiedWorkloadGrant::from_capability_chain(raw, Some(key), now)?;
                match outcome {
                    MethodOutcome::Proved(account) => Principal::admit(
                        Authority::Scoped {
                            bearer: ScopedBearer::Account(account),
                            scope: Scope::Workload(grant),
                        },
                        &self.memory,
                    ),
                    MethodOutcome::Named(_) | MethodOutcome::NoRule => {
                        let leaf_key = grant.client_certificate().unwrap_or(key);
                        let key_identity = format!("mtls:sha256:{}", URL_SAFE_NO_PAD.encode(leaf_key));
                        Principal::admit(
                            Authority::Scoped {
                                bearer: ScopedBearer::Certificate(key_identity),
                                scope: Scope::Workload(grant),
                            },
                            &self.memory,
                        )
                    }
                }
            }
            None => match outcome {
                MethodOutcome::Proved(account) => self.configured(account),
                MethodOutcome::Named(name) => self.configured(AccountIdentity::Local(name)),
                MethodOutcome::NoRule => Err(authentication_required()),
            },
        }
    }

    pub async fn verify_password(&self, user: &str, password: &str) -> Result<Arc<Principal>> {
        match &self.authentication {
            Authentication::SingleRootUser { password: configured } => {
                let matches = configured.as_ref().is_some_and(|configured| {
                    let left = Sha256::digest(configured.expose().as_bytes());
                    let right = Sha256::digest(password.as_bytes());
                    bool::from(left.as_slice().ct_eq(right.as_slice())) && user == "xtdb"
                });
                if matches { self.authenticate_trusted(user) } else { Err(password_failed(user)) }
            }
            Authentication::UserList { users, passwords, .. } => {
                if let Some(hash) = users.get(user) {
                    if passwords.verify(hash, password).await? { return self.authenticate_trusted(user); }
                }
                Err(password_failed(user))
            }
            Authentication::OpenIdConnect(provider) => provider.password(user, password).await,
            Authentication::ManagedWorkloadOidc(_) => Err(workload_grant::invalid_grant()),
        }
    }
    pub async fn verify_client_credentials(&self, client_id: &str, client_secret: &str) -> Result<Arc<Principal>> {
        match &self.authentication {
            Authentication::OpenIdConnect(provider) => provider.client_credentials(client_id, client_secret).await,
            Authentication::ManagedWorkloadOidc(providers) => providers.verify(client_id, client_secret).await,
            _ => Err(Anomaly::unsupported("verifyClientCredentials", "Authenticator does not support client credentials")),
        }
    }
    pub async fn start_device_auth(&self, _user: &str) -> Result<DeviceAuthorization> {
        match &self.authentication {
            Authentication::OpenIdConnect(provider) => provider.device().await,
            _ => Err(Anomaly::unsupported("startDeviceAuth", "Authenticator does not support device authorization")),
        }
    }
}

impl TransactionAuthorization for Authenticator {
    fn check_role_membership(&self, database: &str, principal: Option<&str>) -> Result<()> {
        if database != "xtdb" {
            return Err(Anomaly::incorrect("xtdb/role-membership-non-primary", "Role membership can only be managed on the primary 'xtdb' database.").with_context("db", database.into()));
        }
        if principal.is_some_and(|user| self.is_superuser(user)) { Ok(()) }
        else { Err(Anomaly::incorrect("xtdb/not-authorized", "Only a superuser may GRANT/REVOKE role membership.").with_context("user", principal.map_or(serde_json::Value::Null, Into::into))) }
    }
}

/// Configured user identity exposed to virtual catalog queries without credentials.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthUser {
    pub name: String,
    pub superuser: bool,
}

/// Passive auth directory exposing configured users without credentials.
pub trait AuthUsers: Send + Sync {
    fn users(&self) -> Result<rtdb_observe::CatalogRows<AuthUser>>;
    fn is_superuser(&self, user: &str) -> bool;
}

impl AuthUsers for Authenticator {
    fn is_superuser(&self, user: &str) -> bool { Authenticator::is_superuser(self, user) }
    fn users(&self) -> Result<rtdb_observe::CatalogRows<AuthUser>> {
        let names: Vec<&str> = match &self.authentication { Authentication::UserList { users, .. } => users.keys().map(String::as_str).collect(), _ => vec!["xtdb"] };
        let bytes = names.iter().try_fold(names.capacity() * std::mem::size_of::<AuthUser>(), |bytes, name| bytes.checked_add(name.len()).ok_or_else(|| Anomaly::incorrect("rtdb.auth/user-allocation", "Configured user allocation exceeds addressable memory")))?;
        let reservation = self.memory.reserve(bytes)?;
        let rows = names.into_iter().map(|name| AuthUser { name: name.into(), superuser: self.is_superuser(name) }).collect();
        Ok(rtdb_observe::CatalogRows::new(rows, reservation))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct UserName(String);

impl UserName {
    pub fn new(name: &str) -> Result<Self> {
        if name.is_empty() || name.contains('\0') {
            return Err(Anomaly::incorrect("rtdb.auth/user-name", "A user name must be nonempty and contain no NUL"));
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
            return Err(Anomaly::incorrect("rtdb.auth/oidc-subject", "The OIDC subject must be nonempty"));
        }
        Ok(Self(subject.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub enum AccountIdentity {
    Oidc { issuer: url::Url, sub: OidcSub },
    Local(UserName),
}

impl AccountIdentity {
    pub fn subject(&self) -> &str {
        match self {
            Self::Oidc { sub, .. } => sub.as_str(),
            Self::Local(name) => name.as_str(),
        }
    }

    fn memory_bytes(&self) -> usize {
        match self {
            Self::Oidc { issuer, sub } => issuer.as_str().len().saturating_add(sub.0.capacity()),
            Self::Local(name) => name.0.capacity(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MethodOutcome {
    Proved(AccountIdentity),
    Named(UserName),
    NoRule,
}

enum Authority {
    Configured { account: AccountIdentity, policy: AccessPolicy, refresh: Option<oidc::Credentials> },
    Scoped { bearer: ScopedBearer, scope: Scope },
}

enum ScopedBearer {
    Account(AccountIdentity),
    Certificate(String),
}

enum Scope {
    Labels(VerifiedLabelScope),
    Workload(VerifiedWorkloadGrant),
}

impl Scope {
    fn memory_bytes(&self) -> usize {
        match self {
            Self::Labels(scope) => scope.memory_bytes(),
            Self::Workload(grant) => grant.memory_bytes(),
        }
    }
}

pub struct Principal {
    authority: Authority,
    _reservation: Arc<MemoryReservation>,
}

impl Principal {
    pub fn configured(account: AccountIdentity, policy: AccessPolicy, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::admit(Authority::Configured { account, policy, refresh: None }, memory)
    }

    fn admit(authority: Authority, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let heap = match &authority {
            Authority::Configured { account, policy, .. } => policy.overrides.keys().fold(
                account.memory_bytes(), |bytes, name| bytes.saturating_add(name.capacity()).saturating_add(64),
            ),
            Authority::Scoped { bearer, scope } => {
                let bearer = match bearer {
                    ScopedBearer::Account(account) => account.memory_bytes(),
                    ScopedBearer::Certificate(name) => name.capacity(),
                };
                bearer.saturating_add(scope.memory_bytes())
            }
        };
        let bytes = heap.checked_add(std::mem::size_of::<Self>())
            .ok_or_else(|| Anomaly::incorrect("rtdb.auth/principal-allocation", "Principal allocation exceeds addressable memory"))?;
        let reservation = memory.reserve(bytes)?;
        Ok(Arc::new(Self { authority, _reservation: reservation }))
    }

    pub fn user_id(&self) -> Option<&str> {
        Some(match &self.authority {
            Authority::Configured { account, .. } | Authority::Scoped { bearer: ScopedBearer::Account(account), .. } => account.subject(),
            Authority::Scoped { bearer: ScopedBearer::Certificate(name), .. } => name,
        })
    }

    pub fn configured_account(&self) -> Option<&AccountIdentity> {
        match &self.authority {
            Authority::Configured { account, .. } => Some(account),
            Authority::Scoped { .. } => None,
        }
    }

    pub fn proved_account(&self) -> Option<AccountIdentity> {
        match &self.authority {
            Authority::Configured { account, .. }
            | Authority::Scoped { bearer: ScopedBearer::Account(account), .. } => Some(account.clone()),
            Authority::Scoped { bearer: ScopedBearer::Certificate(_), .. } => None,
        }
    }

    pub fn is_keyed_only(&self) -> bool {
        matches!(self.authority, Authority::Scoped { bearer: ScopedBearer::Certificate(_), .. })
    }

    pub fn label_scope(&self) -> Option<&VerifiedLabelScope> {
        match &self.authority {
            Authority::Scoped { scope: Scope::Labels(scope), .. } => Some(scope),
            _ => None,
        }
    }

    pub fn workload_grant(&self) -> Option<&VerifiedWorkloadGrant> {
        match &self.authority {
            Authority::Scoped { scope: Scope::Workload(grant), .. } => Some(grant),
            _ => None,
        }
    }
}

#[async_trait]
impl SessionIdentity for Principal {
    fn user(&self) -> Option<&str> {
        self.user_id()
    }

    async fn revalidate(&self, now: Timestamp) -> Result<()> {
        match &self.authority {
            Authority::Configured { refresh: None, .. } => Ok(()),
            Authority::Configured { account, refresh: Some(credentials), .. } => credentials.revalidate(now, account.subject()).await,
            Authority::Scoped { scope: Scope::Labels(scope), .. } => scope.revalidate(now),
            Authority::Scoped { scope: Scope::Workload(grant), .. } => grant.revalidate(now),
        }
    }

    fn delegable(&self) -> bool {
        matches!(self.authority, Authority::Configured { account: AccountIdentity::Local(_), .. })
    }

    fn authorize_database(&self, database: &str, access: DatabaseAccess) -> Result<()> {
        self.permits(Verb::Sql(access), Some(database)).map(drop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writer_owner_reads_and_handoffs_without_byte_write_access() {
        let grants = BTreeMap::from([
            ("*".to_owned(), RightSet::only(Right::Read).with(Right::HandoffWriter)),
            ("catalog".to_owned(), RightSet::NONE),
            ("read-only".to_owned(), RightSet::only(Right::Read)),
        ]);
        let principal = Principal::configured(AccountIdentity::Local(UserName::new("writer-owner").unwrap()), AccessPolicy::from_config(Some(grants)), &MemoryBudget::new(1 << 20)).unwrap();
        assert!(principal.may_handoff_writer("tenant"));
        assert!(principal.authorize_database("tenant", DatabaseAccess::Read).is_ok());
        assert!(principal.authorize_database("tenant", DatabaseAccess::Write).is_err());
        assert!(!principal.may_handoff_writer("catalog"));
        assert!(!principal.may_handoff_writer("read-only"));
    }

    #[test]
    fn plain_listener_refuses_reusable_secret_methods_at_decode() {
        assert!(ListenerAuth::plain_from_rules(&[MethodRule::any(Method::Trust), MethodRule::any(Method::DeviceAuth)]).is_ok());
        for forbidden_method in [Method::Password, Method::ClientCredentials] {
            let error = ListenerAuth::plain_from_rules(&[MethodRule::any(forbidden_method)]).unwrap_err();
            assert_eq!(error.typed_kind(), &Kind::Incorrect(IncorrectKind::Invalid));
            assert_eq!(error.code, PLAIN_LISTENER_SECRET.name);
        }
        let tls = ListenerAuth::tls_from_rules(&[MethodRule::any(Method::Password), MethodRule::any(Method::ClientCredentials)]);
        assert!(tls.is_tls());
        assert_eq!(tls.method_for(Some("alice"), None), Some(Method::Password));
    }

    #[tokio::test]
    async fn admit_login_refuses_chain_on_anonymous_connection_and_maps_outcomes() {
        struct FixedWall;
        impl WallClock for FixedWall {
            fn now(&self) -> rtdb_effects::WallTime {
                rtdb_effects::WallTime::from_secs(1_700_000_000).unwrap()
            }
        }
        struct NoHttp;
        #[async_trait]
        impl HttpTransport for NoHttp {
            async fn request(&self, _: HttpRequest) -> Result<HttpResponse> {
                Err(Anomaly::fault("test/http", "Unexpected HTTP request"))
            }
        }
        let memory = MemoryBudget::new(1 << 20);
        let auth = Authenticator::open(
            AuthConfig::SingleRootUser { password: None },
            Arc::clone(&memory),
            Arc::new(FixedWall),
            Arc::new(NoHttp),
        ).await.unwrap();

        let err = auth.admit_login(
            MethodOutcome::Named(UserName::new("alice").unwrap()),
            Some(b"chain-bytes"),
            ConnectionProof::Anonymous,
            Timestamp(10),
        ).unwrap_err();
        assert_eq!(err.code, CHAIN_REQUIRES_KEY.name);
        assert_eq!(err.typed_kind(), &Kind::Forbidden(ForbiddenKind::NoMatchingRule));

        let named = auth.admit_login(
            MethodOutcome::Named(UserName::new("alice").unwrap()),
            None,
            ConnectionProof::Anonymous,
            Timestamp(10),
        ).unwrap();
        assert_eq!(named.user_id(), Some("alice"));

        let no_rule = auth.admit_login(
            MethodOutcome::NoRule,
            None,
            ConnectionProof::Anonymous,
            Timestamp(10),
        ).unwrap_err();
        assert_eq!(no_rule.typed_kind(), &Kind::Forbidden(ForbiddenKind::NoMatchingRule));
    }
}

fn authentication_required() -> Anomaly {
    Anomaly::from_code(
        Code::new("rtdb.auth/no-matching-rule", Kind::Forbidden(ForbiddenKind::NoMatchingRule)),
        "Authentication is required",
    )
}
fn password_failed(user: &str) -> Anomaly {
    Anomaly::from_code(
        Code::new("xtdb.authn/failed", Kind::Forbidden(ForbiddenKind::AuthenticationFailed)),
        format!("password authentication failed for user: {user}"),
    )
}
fn forbidden(code: &str, message: impl Into<String>) -> Anomaly { Anomaly::new(AnomalyCategory::Forbidden, code, message) }
