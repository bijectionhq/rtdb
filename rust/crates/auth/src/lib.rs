//! Native authentication, rights-based authorization, and capability admission.

mod http;
mod oidc;
mod password;
mod workload_grant;

use std::collections::BTreeMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_crypto::{ConnectionProof, KeyDigest};
use rtdb_effects::{WallClock, WallTime};
use rtdb_trust::{
    capability::{AccessTarget, Chain, Coverage, LabelCoverage, RootRef},
    rights::{Right, RightSet},
    trust_roots::{AdmittedCapability, TrustRootFreshness},
};
use rtdb_value::{
    error::{Anomaly, AnomalyCategory, Code, ForbiddenKind, IncorrectKind, Kind, Result},
    labels::LabelScope,
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

pub use http::{HttpRequest, HttpResponse, HttpTransport, NativeHttp};
pub use oidc::{DeviceAuthorization, OidcConfig};
pub use password::PasswordHash;
pub use workload_grant::{TableScope, WORKLOAD_GRANT_CLAIM, WORKLOAD_GRANT_VERSION, WorkloadScope};
pub use rtdb_trust::{
    capability::{AccessTarget, Coverage, LabelCoverage},
    rights::{Right, RightSet},
};

pub const CAPABILITY_CHAIN_HEADER: &str = "x-rtdb-capability-chain";
pub const MAX_CAPABILITY_CHAIN_HEADER_BYTES: usize = 7168;

const DOMAIN_CAPABILITY: &[u8] = b"rtdb.auth/receipt-namespace/capability/v1\0";
const DOMAIN_CONFIGURED: &[u8] = b"rtdb.auth/receipt-namespace/configured/v1\0";

#[async_trait]
pub trait TrustRootLookup: std::fmt::Debug + Send + Sync {
    async fn roots_for(&self, cell: &str, pool: &str, version: u64) -> Result<Arc<TrustRootFreshness>>;
}

#[derive(Clone)]
pub struct Secret(Zeroizing<String>);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(Zeroizing::new(value.into()))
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
    pub fn any(method: Method) -> Self {
        Self { method, user: None, remote_address: None }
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
            Anomaly::incorrect(
                "xtdb.authn/invalid-remote-address",
                format!("remoteAddress must be an IP address or CIDR block: {text}"),
            )
        };
        let (address, prefix) = match text.split_once('/') {
            Some((address, prefix)) => (address, Some(prefix)),
            None => (text, None),
        };
        // Java turns IPv4-mapped IPv6 into plain IPv4, so `::ffff:10.0.0.0/8` is 10.0.0.0/8 and `::ffff:0:0/96` is malformed.
        let network = address.parse::<IpAddr>().map_err(|_| malformed())?.to_canonical();
        let maximum = if network.is_ipv4() { 32 } else { 128 };
        let prefix_length = match prefix {
            None => maximum,
            Some(prefix) if (1..=3).contains(&prefix.len()) && prefix.bytes().all(|byte| byte.is_ascii_digit()) => {
                prefix.parse::<u8>().ok().filter(|length| *length <= maximum).ok_or_else(malformed)?
            }
            Some(_) => return Err(malformed()),
        };
        Ok(Self { text: text.to_owned(), network, prefix_length })
    }

    pub fn as_str(&self) -> &str {
        &self.text
    }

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
    let caller = remote_address.and_then(|address| address.parse::<IpAddr>().ok());
    for rule in rules {
        if rule.user.as_deref().is_some_and(|required| Some(required) != user) {
            continue;
        }
        let Some(block) = &rule.remote_address else {
            return Some(rule.method);
        };
        let caller = caller?;
        if block.contains(caller) {
            return Some(rule.method);
        }
    }
    None
}

#[derive(Clone, Debug)]
pub enum AuthConfig {
    SingleRootUser { password: Option<Secret> },
    /// A named user's exact database rule takes priority over its `*` default.
    UserList { users: BTreeMap<String, PasswordHash>, rules: Vec<MethodRule>, grants: Grants },
    OpenIdConnect(OidcConfig),
}

pub type Grants = BTreeMap<String, BTreeMap<String, RightSet>>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicyGrant {
    pub rights: RightSet,
    pub labels: LabelCoverage,
}

impl PolicyGrant {
    pub fn rights(rights: RightSet) -> Self {
        Self { rights, labels: LabelCoverage::All }
    }

    pub fn scoped(rights: RightSet, labels: LabelScope) -> Self {
        Self { rights, labels: LabelCoverage::Only(labels) }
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

    pub fn from_config(overrides: Option<BTreeMap<String, RightSet>>) -> Self {
        match overrides {
            Some(mut overrides) => {
                let default = overrides.remove("*").unwrap_or_default();
                Self::new(default, overrides)
            }
            None => Self::new(RightSet::only(Right::Read).with(Right::Write), BTreeMap::new()),
        }
    }

    pub fn grant_on(&self, database: &str) -> &PolicyGrant {
        self.overrides.get(database).unwrap_or(&self.default)
    }

    pub fn rights_on(&self, database: &str) -> RightSet {
        self.grant_on(database).rights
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
    pub fn uses_remote_address(&self) -> bool {
        let rules = match self {
            Self::SingleRootUser { .. } => return false,
            Self::UserList { rules, .. } => rules,
            Self::OpenIdConnect(config) => &config.rules,
        };
        rules.iter().any(|rule| rule.remote_address.is_some())
    }
}

/// Trusts every connection: the server configuration, not the library, reads `RTDB_PASSWORD`.
impl Default for AuthConfig {
    fn default() -> Self {
        Self::SingleRootUser { password: None }
    }
}

enum Authentication {
    SingleRootUser {
        password: Option<Secret>,
    },
    UserList {
        users: BTreeMap<String, PasswordHash>,
        rules: Vec<MethodRule>,
        grants: Grants,
        passwords: password::PasswordAdmission,
    },
    OpenIdConnect(Arc<oidc::Provider>),
}

pub struct Authenticator {
    authentication: Authentication,
    memory: Arc<MemoryBudget>,
}

impl Authenticator {
    pub async fn open_native(
        config: AuthConfig,
        memory: Arc<MemoryBudget>,
        wall: Arc<dyn WallClock>,
        timeout: Duration,
        maximum_response_bytes: usize,
    ) -> Result<Arc<Self>> {
        let issuer_ca_pem = match &config {
            AuthConfig::OpenIdConnect(config) => config.issuer_ca_pem.as_deref(),
            _ => None,
        };
        let http = Arc::new(NativeHttp::with_issuer_ca(
            Arc::clone(&memory),
            timeout,
            maximum_response_bytes,
            issuer_ca_pem,
        )?);
        Self::open(config, memory, wall, http).await
    }

    /// Discovery completes before returning; no task or runtime is started by this factory.
    pub async fn open(
        config: AuthConfig,
        memory: Arc<MemoryBudget>,
        wall: Arc<dyn WallClock>,
        http: Arc<dyn HttpTransport>,
    ) -> Result<Arc<Self>> {
        let authentication = match config {
            AuthConfig::SingleRootUser { password } => Authentication::SingleRootUser { password },
            AuthConfig::UserList { users, rules, grants } => {
                let passwords = password::PasswordAdmission::new(users.values())?;
                Authentication::UserList { users, rules, grants, passwords }
            }
            AuthConfig::OpenIdConnect(config) => {
                Authentication::OpenIdConnect(oidc::Provider::open(config, Arc::clone(&memory), wall, http).await?)
            }
        };
        Ok(Arc::new(Self { authentication, memory }))
    }

    pub fn method_for(&self, user: Option<&str>, remote_address: Option<&str>) -> Option<Method> {
        match &self.authentication {
            Authentication::SingleRootUser { password } => {
                Some(if password.is_some() { Method::Password } else { Method::Trust })
            }
            Authentication::UserList { rules, .. } => method_for(rules, user, remote_address),
            Authentication::OpenIdConnect(provider) => method_for(&provider.rules, user, remote_address),
        }
    }

    pub fn known_users(&self) -> Vec<String> {
        match &self.authentication {
            Authentication::UserList { users, .. } => users.keys().cloned().collect(),
            _ => vec!["xtdb".into()],
        }
    }

    pub fn is_superuser(&self, user: &str) -> bool {
        user == "xtdb" && !matches!(self.authentication, Authentication::OpenIdConnect(_))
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

    pub async fn resolve_password(
        &self,
        user: &str,
        password: &str,
        remote_address: Option<&str>,
    ) -> Result<MethodOutcome> {
        match self.method_for(Some(user), remote_address) {
            Some(Method::Trust) => Ok(MethodOutcome::Named(UserName::new(user)?)),
            Some(Method::Password) => {
                let account = self.prove_password(user, password).await?;
                Ok(MethodOutcome::Proved(account))
            }
            Some(_) => Err(authentication_required()),
            None => Ok(MethodOutcome::NoRule),
        }
    }

    pub async fn resolve_client_credentials(
        &self,
        id: &str,
        secret: &str,
        remote_address: Option<&str>,
    ) -> Result<MethodOutcome> {
        match &self.authentication {
            Authentication::OpenIdConnect(provider) => {
                let (account, _, _) = provider.authenticate_client_credentials(id, secret).await?;
                if self.method_for(Some(account.subject()), remote_address) != Some(Method::ClientCredentials) {
                    return Err(forbidden(
                        "xtdb.authn/failed",
                        format!("Client credentials authentication failed for client: {id}"),
                    ));
                }
                Ok(MethodOutcome::Proved(account))
            }
            _ => Err(Anomaly::unsupported(
                "verifyClientCredentials",
                "Authenticator does not support client credentials",
            )),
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
        let roots = lookup.roots_for(chain.cell().as_str(), chain.pool().as_str(), chain.root_version()).await?;
        let admitted = roots.admit(&chain, proved_key, now)?;
        self.build_capability_principal(bearer, admitted)
    }

    /// Admits a login from the matched rule's [`MethodOutcome`], an optional capability chain,
    /// and the transport's non-optional [`ConnectionProof`] (N-7).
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
        match chain {
            Some(raw) => {
                let key = proof.key().ok_or_else(|| {
                    Anomaly::from_code(CHAIN_REQUIRES_KEY, "A capability chain requires a TLS client key proof")
                })?;
                let Some(roots) = roots else {
                    return Err(invalid_capability());
                };
                let bearer = match outcome {
                    MethodOutcome::Proved(account) => ChainBearer::Account(account),
                    MethodOutcome::Named(_) | MethodOutcome::NoRule => ChainBearer::KeyOnly,
                };
                self.admit_capability_chain_with_lookup(
                    raw,
                    ConnectionProof::Keyed(key),
                    bearer,
                    roots,
                    WallTime::from_micros(now.0),
                )
                .await
            }
            None => match outcome {
                MethodOutcome::Proved(account) => self.configured(account),
                MethodOutcome::Named(name) => self.configured(AccountIdentity::Local(name)),
                MethodOutcome::NoRule => Err(authentication_required()),
            },
        }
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

    async fn prove_password(&self, user: &str, password: &str) -> Result<AccountIdentity> {
        match &self.authentication {
            Authentication::SingleRootUser { password: configured } => {
                let matches = configured.as_ref().is_some_and(|configured| {
                    let left = Sha256::digest(configured.expose().as_bytes());
                    let right = Sha256::digest(password.as_bytes());
                    bool::from(left.as_slice().ct_eq(right.as_slice())) && user == "xtdb"
                });
                if matches {
                    Ok(AccountIdentity::Local(UserName::new(user)?))
                } else {
                    Err(password_failed(user))
                }
            }
            Authentication::UserList { users, passwords, .. } => {
                if let Some(hash) = users.get(user)
                    && passwords.verify(hash, password).await?
                {
                    return Ok(AccountIdentity::Local(UserName::new(user)?));
                }
                Err(password_failed(user))
            }
            Authentication::OpenIdConnect(provider) => {
                let (account, _, _) = provider.authenticate_password(user, password).await?;
                Ok(account)
            }
        }
    }

    pub async fn verify_password(&self, user: &str, password: &str) -> Result<Arc<Principal>> {
        match &self.authentication {
            Authentication::SingleRootUser { .. } | Authentication::UserList { .. } => {
                let account = self.prove_password(user, password).await?;
                self.configured(account)
            }
            Authentication::OpenIdConnect(provider) => provider.password(user, password).await,
        }
    }

    pub async fn verify_client_credentials(&self, client_id: &str, client_secret: &str) -> Result<Arc<Principal>> {
        match &self.authentication {
            Authentication::OpenIdConnect(provider) => provider.client_credentials(client_id, client_secret).await,
            _ => Err(Anomaly::unsupported(
                "verifyClientCredentials",
                "Authenticator does not support client credentials",
            )),
        }
    }

    pub async fn start_device_auth(&self, _user: &str) -> Result<DeviceAuthorization> {
        match &self.authentication {
            Authentication::OpenIdConnect(provider) => provider.device().await,
            _ => Err(Anomaly::unsupported(
                "startDeviceAuth",
                "Authenticator does not support device authorization",
            )),
        }
    }

    pub fn check_role_membership(&self, database: &str, principal: Option<&str>) -> Result<()> {
        if database != "xtdb" {
            return Err(Anomaly::incorrect(
                "xtdb/role-membership-non-primary",
                "Role membership can only be managed on the primary 'xtdb' database.",
            )
            .with_context("db", database.into()));
        }
        if principal.is_some_and(|user| self.is_superuser(user)) {
            Ok(())
        } else {
            Err(Anomaly::incorrect(
                "xtdb/not-authorized",
                "Only a superuser may GRANT/REVOKE role membership.",
            )
            .with_context("user", principal.map_or(serde_json::Value::Null, Into::into)))
        }
    }
}

fn decode_chain(raw: &[u8]) -> Result<Chain> {
    if raw.len() > MAX_CAPABILITY_CHAIN_HEADER_BYTES {
        return Err(invalid_capability());
    }
    Chain::decode_cbor(raw)
        .or_else(|_| Chain::decode_base64url(raw))
        .map_err(|_| invalid_capability())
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
    fn is_superuser(&self, user: &str) -> bool {
        Authenticator::is_superuser(self, user)
    }

    fn users(&self) -> Result<rtdb_observe::CatalogRows<AuthUser>> {
        let names: Vec<&str> = match &self.authentication {
            Authentication::UserList { users, .. } => users.keys().map(String::as_str).collect(),
            _ => vec!["xtdb"],
        };
        let bytes = names.iter().try_fold(
            names.capacity() * std::mem::size_of::<AuthUser>(),
            |bytes, name| {
                bytes.checked_add(name.len()).ok_or_else(|| {
                    Anomaly::incorrect(
                        "rtdb.auth/user-allocation",
                        "Configured user allocation exceeds addressable memory",
                    )
                })
            },
        )?;
        let reservation = self.memory.reserve(bytes)?;
        let rows = names
            .into_iter()
            .map(|name| AuthUser { name: name.into(), superuser: self.is_superuser(name) })
            .collect();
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

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum Identity {
    Account(AccountIdentity),
    Key(KeyDigest),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MethodOutcome {
    Proved(AccountIdentity),
    Named(UserName),
    NoRule,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ChainBearer {
    Account(AccountIdentity),
    KeyOnly,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ReceiptNamespace([u8; 32]);

impl ReceiptNamespace {
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn into_bytes(self) -> [u8; 32] {
        self.0
    }
}

enum Authority {
    Configured {
        account: AccountIdentity,
        policy: AccessPolicy,
        refresh: Option<oidc::Credentials>,
    },
    Capability {
        bearer: ChainBearer,
        capability: AdmittedCapability,
    },
    /// An OIDC account whose UserInfo carried a workload grant: served only by the typed data surface, within the
    /// grant's database and tables.
    Workload {
        account: AccountIdentity,
        scope: WorkloadScope,
        refresh: oidc::Credentials,
    },
}

impl Authority {
    fn receipt_namespace(&self) -> ReceiptNamespace {
        match self {
            Self::Capability { capability, .. } => match capability.coverage() {
                Coverage::Database { id, birth_key, labels } => {
                    capability_receipt_namespace(capability.root(), capability.subject_key(), *id, birth_key, labels)
                }
                Coverage::Pool => {
                    capability_receipt_namespace(capability.root(), capability.subject_key(), [0; 16], &[], &LabelCoverage::All)
                }
                Coverage::KeyRanges { ranges } => {
                    let mut hash = Sha256::new();
                    hash.update(DOMAIN_CAPABILITY);
                    hash_root_ref(&mut hash, capability.root());
                    hash.update(capability.subject_key());
                    hash.update([2u8]);
                    hash.update((ranges.len() as u64).to_be_bytes());
                    for range in ranges {
                        hash.update((range.start().len() as u64).to_be_bytes());
                        hash.update(range.start());
                        match range.end() {
                            Some(end) => {
                                hash.update([1u8]);
                                hash.update((end.len() as u64).to_be_bytes());
                                hash.update(end);
                            }
                            None => hash.update([0u8]),
                        }
                    }
                    ReceiptNamespace(hash.finalize().into())
                }
            },
            Self::Configured { account, .. } => {
                configured_receipt_namespace(account, [0; 16], &[], &LabelCoverage::All)
            }
            Self::Workload { account, scope, .. } => {
                configured_receipt_namespace(account, scope.database_id, &[], &LabelCoverage::All)
            }
        }
    }

    fn receipt_namespace_for(
        &self,
        database_id: [u8; 16],
        birth_key: &[u8],
        labels: &LabelCoverage,
    ) -> ReceiptNamespace {
        match self {
            Self::Capability { capability, .. } => {
                capability_receipt_namespace(capability.root(), capability.subject_key(), database_id, birth_key, labels)
            }
            Self::Configured { account, .. } | Self::Workload { account, .. } => {
                configured_receipt_namespace(account, database_id, birth_key, labels)
            }
        }
    }
}

fn capability_receipt_namespace(
    root: &RootRef,
    subject_key: KeyDigest,
    database_id: [u8; 16],
    birth_key: &[u8],
    labels: &LabelCoverage,
) -> ReceiptNamespace {
    let mut hash = Sha256::new();
    hash.update(DOMAIN_CAPABILITY);
    hash_root_ref(&mut hash, root);
    hash.update(subject_key);
    hash_database_target(&mut hash, database_id, birth_key, labels);
    ReceiptNamespace(hash.finalize().into())
}

fn configured_receipt_namespace(
    account: &AccountIdentity,
    database_id: [u8; 16],
    birth_key: &[u8],
    labels: &LabelCoverage,
) -> ReceiptNamespace {
    let mut hash = Sha256::new();
    hash.update(DOMAIN_CONFIGURED);
    match account {
        AccountIdentity::Local(name) => {
            hash.update([0u8]);
            hash.update((name.as_str().len() as u64).to_be_bytes());
            hash.update(name.as_str().as_bytes());
        }
        AccountIdentity::Oidc { issuer, sub } => {
            hash.update([1u8]);
            hash.update((issuer.as_str().len() as u64).to_be_bytes());
            hash.update(issuer.as_str().as_bytes());
            hash.update((sub.as_str().len() as u64).to_be_bytes());
            hash.update(sub.as_str().as_bytes());
        }
    }
    hash_database_target(&mut hash, database_id, birth_key, labels);
    ReceiptNamespace(hash.finalize().into())
}

fn hash_root_ref(hash: &mut Sha256, root: &RootRef) {
    match root {
        RootRef::PoolSigner => hash.update([0u8]),
        RootRef::Operator(id) => {
            hash.update([1u8]);
            hash.update((id.as_str().len() as u64).to_be_bytes());
            hash.update(id.as_str().as_bytes());
        }
    }
}

fn hash_database_target(hash: &mut Sha256, database_id: [u8; 16], birth_key: &[u8], labels: &LabelCoverage) {
    hash.update(database_id);
    hash.update((birth_key.len() as u64).to_be_bytes());
    hash.update(birth_key);
    match labels {
        LabelCoverage::All => hash.update([0u8]),
        LabelCoverage::Only(scope) => {
            hash.update([1u8]);
            hash.update((scope.read.len() as u64).to_be_bytes());
            for label in &scope.read {
                hash.update((label.len() as u64).to_be_bytes());
                hash.update(label.as_bytes());
            }
            hash.update((scope.write.len() as u64).to_be_bytes());
            for label in &scope.write {
                hash.update((label.len() as u64).to_be_bytes());
                hash.update(label.as_bytes());
            }
        }
    }
}

pub struct Principal {
    authority: Authority,
    namespace: ReceiptNamespace,
    _reservation: Arc<MemoryReservation>,
}

impl Principal {
    pub fn configured(
        account: AccountIdentity,
        policy: AccessPolicy,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        Self::admit(Authority::Configured { account, policy, refresh: None }, memory)
    }

    pub fn account_capability(
        account: AccountIdentity,
        capability: AdmittedCapability,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        Self::admit(Authority::Capability { bearer: ChainBearer::Account(account), capability }, memory)
    }

    pub fn keyed(capability: AdmittedCapability, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::admit(Authority::Capability { bearer: ChainBearer::KeyOnly, capability }, memory)
    }

    fn admit(authority: Authority, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let heap = match &authority {
            Authority::Configured { account, policy, .. } => {
                account.memory_bytes().saturating_add(policy.memory_bytes())
            }
            Authority::Workload { account, scope, .. } => {
                account.memory_bytes().saturating_add(scope.memory_bytes())
            }
            Authority::Capability { bearer, capability } => {
                let bearer_bytes = match bearer {
                    ChainBearer::Account(account) => account.memory_bytes(),
                    ChainBearer::KeyOnly => 0,
                };
                let coverage_bytes = match capability.coverage() {
                    Coverage::Pool => 0,
                    Coverage::KeyRanges { ranges } => ranges.iter().fold(0usize, |bytes, range| {
                        bytes
                            .saturating_add(range.start().len())
                            .saturating_add(range.end().map_or(0, <[u8]>::len))
                            .saturating_add(48)
                    }),
                    Coverage::Database { birth_key, labels, .. } => {
                        let label_bytes = match labels {
                            LabelCoverage::All => 0,
                            LabelCoverage::Only(scope) => scope
                                .read
                                .iter()
                                .chain(scope.write.iter())
                                .fold(0usize, |bytes, label| bytes.saturating_add(label.capacity()).saturating_add(32)),
                        };
                        birth_key.capacity().saturating_add(label_bytes)
                    }
                };
                bearer_bytes.saturating_add(coverage_bytes).saturating_add(256)
            }
        };
        let bytes = heap.checked_add(std::mem::size_of::<Self>()).ok_or_else(|| {
            Anomaly::incorrect("rtdb.auth/principal-allocation", "Principal allocation exceeds addressable memory")
        })?;
        let reservation = memory.reserve(bytes)?;
        let namespace = authority.receipt_namespace();
        Ok(Arc::new(Self { authority, namespace, _reservation: reservation }))
    }

    pub fn identity(&self) -> Identity {
        match &self.authority {
            Authority::Configured { account, .. }
            | Authority::Workload { account, .. }
            | Authority::Capability { bearer: ChainBearer::Account(account), .. } => {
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
            | Authority::Workload { account, .. }
            | Authority::Capability { bearer: ChainBearer::Account(account), .. } => Some(account),
            Authority::Capability { bearer: ChainBearer::KeyOnly, .. } => None,
        }
    }

    pub fn user_id(&self) -> Option<&str> {
        self.account().map(AccountIdentity::subject)
    }

    pub fn configured_account(&self) -> Option<&AccountIdentity> {
        match &self.authority {
            Authority::Configured { account, .. } => Some(account),
            Authority::Capability { .. } | Authority::Workload { .. } => None,
        }
    }

    pub fn proved_account(&self) -> Option<AccountIdentity> {
        self.account().cloned()
    }

    pub fn is_keyed_only(&self) -> bool {
        matches!(self.authority, Authority::Capability { bearer: ChainBearer::KeyOnly, .. })
    }

    pub fn capability(&self) -> Option<&AdmittedCapability> {
        match &self.authority {
            Authority::Capability { capability, .. } => Some(capability),
            Authority::Configured { .. } | Authority::Workload { .. } => None,
        }
    }

    /// The workload grant this principal holds, the only authority it carries.
    pub fn workload(&self) -> Option<&WorkloadScope> {
        match &self.authority {
            Authority::Workload { scope, .. } => Some(scope),
            Authority::Configured { .. } | Authority::Capability { .. } => None,
        }
    }

    /// Admits a typed call on `database_id` reading `reads` and writing `writes`.
    /// A workload principal must hold each table on its side; every other principal is authorized elsewhere by
    /// its rights or capability, and every table is in its reach.
    pub fn authorize_tables<'a>(
        &self,
        database_id: [u8; 16],
        reads: impl IntoIterator<Item = &'a rtdb_value::id::TableRef>,
        writes: impl IntoIterator<Item = &'a rtdb_value::id::TableRef>,
        now: Timestamp,
    ) -> Result<()> {
        match self.workload() {
            Some(scope) => scope.authorize_tables(database_id, reads, writes, now),
            None => Ok(()),
        }
    }

    pub fn is_capability(&self) -> bool {
        matches!(self.authority, Authority::Capability { .. })
    }

    pub fn receipt_namespace(&self) -> ReceiptNamespace {
        self.namespace
    }

    pub fn receipt_namespace_for(
        &self,
        database_id: [u8; 16],
        birth_key: &[u8],
        labels: &LabelCoverage,
    ) -> ReceiptNamespace {
        self.authority.receipt_namespace_for(database_id, birth_key, labels)
    }

    pub fn rights_on(&self, database: &str) -> RightSet {
        match &self.authority {
            Authority::Configured { policy, .. } => policy.rights_on(database),
            Authority::Capability { .. } | Authority::Workload { .. } => RightSet::NONE,
        }
    }

    pub fn labels_on(&self, database: &str) -> &LabelCoverage {
        match &self.authority {
            Authority::Configured { policy, .. } => policy.labels_on(database),
            Authority::Capability { capability, .. } => match capability.coverage() {
                Coverage::Database { labels, .. } => labels,
                Coverage::Pool | Coverage::KeyRanges { .. } => &LabelCoverage::All,
            },
            Authority::Workload { .. } => &LabelCoverage::All,
        }
    }

    pub fn may_handoff_writer(&self, database: &str) -> bool {
        self.rights_on(database).contains(Right::HandoffWriter)
    }

    pub fn authorize_right(&self, database: &str, right: Right) -> Result<()> {
        match &self.authority {
            Authority::Configured { account, policy, .. } => {
                let rights = policy.rights_on(database);
                if rights.contains(right) {
                    return Ok(());
                }
                let user = account.subject();
                if right == Right::Write && rights.contains(Right::Read) {
                    Err(forbidden("xtdb.authz/read-only-grant", format!("{user} may only read database '{database}'")))
                } else {
                    Err(forbidden(
                        "xtdb.authz/database-not-granted",
                        format!("{user} has no access to database '{database}'"),
                    ))
                }
            }
            Authority::Capability { .. } => Err(forbidden(
                "rtdb.auth/capability-target",
                "A capability must be authorized against its target coordinates",
            )),
            Authority::Workload { .. } => Err(workload_grant::refused(
                "A workload grant admits only typed reads, changes and submits of its tables",
            )),
        }
    }

    pub fn authorize_capability(
        &self,
        target: AccessTarget<'_>,
        needed: RightSet,
        now: WallTime,
    ) -> Result<&AdmittedCapability> {
        let Some(capability) = self.capability() else {
            return Err(invalid_capability());
        };
        let granted = capability.rights_on(target, now)?;
        if !needed.is_subset_of(granted) {
            return Err(invalid_capability());
        }
        Ok(capability)
    }

    pub async fn revalidate(&self, now: Timestamp) -> Result<()> {
        match &self.authority {
            Authority::Configured { refresh: None, .. } => Ok(()),
            Authority::Configured { account, refresh: Some(credentials), .. } => {
                credentials.revalidate(now, account.subject()).await
            }
            Authority::Capability { capability, .. } => capability.check(WallTime::from_micros(now.0)),
            Authority::Workload { account, scope, refresh } => {
                if now >= scope.expires_at {
                    return Err(workload_grant::refused("The workload grant has expired"));
                }
                refresh.revalidate(now, account.subject()).await
            }
        }
    }
}

fn invalid_capability() -> Anomaly {
    forbidden("rtdb.auth/capability", "The capability cannot be admitted")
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

fn forbidden(code: &str, message: impl Into<String>) -> Anomaly {
    Anomaly::new(AnomalyCategory::Forbidden, code, message)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rtdb_crypto::{PublicKey, signed::Signed};
    use rtdb_effects::Monotonic;
    use rtdb_trust::{
        admin::{Held, RootRegisterWrite, Successor, TrustRootAdmin},
        capability::{DUE_TICKET_MICROS, Leaf, PoolSigner, RootCeiling, RootRule, RootTransition, SignerCustody},
    };
    use rtdb_value::names::{CellName, PoolName, RootId};

    use super::*;

    struct TestMonotonic;
    impl Monotonic for TestMonotonic {
        fn now(&self) -> rtdb_effects::Tick {
            rtdb_effects::Tick::from_tokio(tokio::time::Instant::now())
        }
        fn sleep_until(&self, deadline: rtdb_effects::Tick) -> rtdb_effects::Pause<'_> {
            Box::pin(tokio::time::sleep_until(deadline.into_tokio()))
        }
        fn yield_now(&self) -> rtdb_effects::Pause<'_> {
            Box::pin(tokio::task::yield_now())
        }
        fn cooperate(&self) -> rtdb_effects::Pause<'_> {
            Box::pin(tokio::task::consume_budget())
        }
    }

    struct MemRegister(Arc<Mutex<rtdb_trust::capability::RootSet>>);
    impl RootRegisterWrite for MemRegister {
        type Tag = ();
        async fn current(&self) -> Result<Held<()>> {
            Ok(Held::new(self.0.lock().unwrap().clone(), ()))
        }
        async fn publish(&self, successor: Successor<()>) -> Result<()> {
            let (next, ()) = successor.into_parts();
            *self.0.lock().unwrap() = next;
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

    #[test]
    fn writer_owner_reads_and_handoffs_without_byte_write_access() {
        let grants = BTreeMap::from([
            ("*".to_owned(), RightSet::only(Right::Read).with(Right::HandoffWriter)),
            ("catalog".to_owned(), RightSet::NONE),
            ("read-only".to_owned(), RightSet::only(Right::Read)),
        ]);
        let principal = Principal::configured(
            AccountIdentity::Local(UserName::new("writer-owner").unwrap()),
            AccessPolicy::from_config(Some(grants)),
            &MemoryBudget::new(1 << 20),
        )
        .unwrap();
        assert!(principal.may_handoff_writer("tenant"));
        assert!(principal.authorize_right("tenant", Right::Read).is_ok());
        assert!(principal.authorize_right("tenant", Right::Write).is_err());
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
            None,
            Timestamp(10),
        ).await.unwrap_err();
        assert_eq!(err.code, CHAIN_REQUIRES_KEY.name);
        assert_eq!(err.typed_kind(), &Kind::Forbidden(ForbiddenKind::NoMatchingRule));

        let named = auth.admit_login(
            MethodOutcome::Named(UserName::new("alice").unwrap()),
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
        ).await.unwrap_err();
        assert_eq!(no_rule.typed_kind(), &Kind::Forbidden(ForbiddenKind::NoMatchingRule));
    }

    #[test]
    fn exact_database_denial_takes_precedence_over_static_default() {
        let grants = [
            ("*".to_owned(), RightSet::only(Right::Read).with(Right::Write)),
            ("closed".to_owned(), RightSet::NONE),
        ]
        .into();
        let caller = Principal::configured(
            AccountIdentity::Local(UserName::new("reader").unwrap()),
            AccessPolicy::from_config(Some(grants)),
            &MemoryBudget::new(1 << 20),
        )
        .unwrap();
        assert!(caller.authorize_right("open", Right::Read).is_ok());
        assert!(caller.authorize_right("closed", Right::Read).is_err());
    }

    #[tokio::test]
    async fn capability_admission_refuses_anonymous_and_preserves_receipt_namespace_across_reissue_and_rotation() {
        let monotonic: Arc<dyn Monotonic> = Arc::new(TestMonotonic);
        let shared = Arc::new(Mutex::new(rtdb_trust::capability::RootSet::genesis()));
        let admin = TrustRootAdmin::new(MemRegister(Arc::clone(&shared)));
        admin.activate_signer(1, &SeedCustody(1)).await.unwrap();
        let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        roots.install(shared.lock().unwrap().clone(), monotonic.now());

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
            authentication: Authentication::SingleRootUser { password: None },
            memory: MemoryBudget::new(1 << 20),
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

        let account = AccountIdentity::Local(UserName::new("alice").unwrap());
        let with_account = authenticator
            .admit_capability_chain(
                &chain_v1_reissued.encode_base64url().into_bytes(),
                ConnectionProof::Keyed(key),
                ChainBearer::Account(account.clone()),
                &roots,
                now,
            )
            .unwrap();
        assert_eq!(with_account.identity(), Identity::Account(account.clone()));
        assert_eq!(with_account.proved_account(), Some(account.clone()));
        assert!(!with_account.is_keyed_only());
        assert_eq!(first.receipt_namespace(), with_account.receipt_namespace());

        admin.activate_signer(2, &SeedCustody(2)).await.unwrap();
        roots.install(shared.lock().unwrap().clone(), monotonic.now());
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
        assert_ne!(
            configured.receipt_namespace_for(db, &birth_key, &LabelCoverage::All),
            first.receipt_namespace(),
        );

        // Operator root has a distinct namespace from the pool signer even for the same subject key and database.
        let op_signer = PoolSigner::new(3, &[3; 32]);
        let op_id = RootId::try_from("billing".to_owned()).unwrap();
        let coverage = Coverage::Database { id: db, birth_key: birth_key.clone(), labels: LabelCoverage::All };
        admin
            .apply(
                3,
                RootTransition::Register {
                    id: op_id.clone(),
                    ceiling: RootCeiling { coverage: coverage.clone(), rights: RightSet::only(Right::Read) },
                    rule: RootRule::Single { key: PublicKey::from_spki(op_signer.slot().key().spki()).unwrap() },
                },
            )
            .await
            .unwrap();
        roots.install(shared.lock().unwrap().clone(), monotonic.now());
        let leaf = Leaf {
            cell: cell.clone(),
            pool: pool.clone(),
            root: RootRef::Operator(op_id),
            root_version: 3,
            parent_digest: [0; 32],
            subject_key: key,
            coverage,
            rights: RightSet::only(Right::Read),
            expires_at: Timestamp(now.as_micros() + DUE_TICKET_MICROS),
            access: None,
        };
        let signed = Signed::sign(&leaf, &op_signer).unwrap();
        let op_chain = Chain::single_leaf(cell, pool, leaf.root.clone(), 3, signed).unwrap();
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
