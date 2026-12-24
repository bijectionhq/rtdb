use std::num::{NonZeroU64, NonZeroUsize};

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};
use std::time::Duration;

use rtdb_outbound::{Destination, EgressPolicy, HostRule, HttpAuth, HttpExchange, HttpMethod, HttpRequest, HttpResponse, NonZeroTimeout, TransportSecurity, TrustAnchors};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use logkeeper_contract::effects::{Monotonic, Tick, WallClock, WallTime};
use rtdb_effects::HeldSince;
use rtdb_value::error::{Anomaly, Result};
use serde_json::Value;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::{
    AccessPolicy, AccountIdentity, Authority, Grants, MethodRule,
    OidcSub, Principal, ProvedAccount, Secret,
};

mod jwt;

#[derive(Clone, Debug)]
pub struct OidcConfig {
    pub issuer_url: String,
    pub issuer_anchors: TrustAnchors,
    pub endpoint_hosts: Vec<String>,
    /// Enables private issuer addresses for explicitly configured development and test deployments.
    pub allow_private: bool,
    pub audience: Option<String>,
    pub client_id: String,
    pub client_secret: Secret,
    pub max_proof_age: Duration,
    pub accepted_client_credentials: BTreeSet<String>,
    pub rules: Vec<MethodRule>,
    /// Grants indexed by the exact UserInfo subject of this configured issuer.
    pub grants: Grants,
}

impl OidcConfig {
    /// The issuer and explicitly configured endpoint hosts share a pinned HTTPS scope.
    pub fn egress(&self) -> EgressPolicy {
        let url = Url::parse(&self.issuer_url).ok();
        let issuer = url.as_ref().and_then(Url::host_str).into_iter()
            .map(|host| host.trim_start_matches('[').trim_end_matches(']'));
        EgressPolicy {
            allowed_hosts: issuer.chain(self.endpoint_hosts.iter().map(String::as_str))
                .map(|host| HostRule::Exact(host.to_owned())).collect(),
            allow_private: self.allow_private,
            ..EgressPolicy::default()
        }
    }
}

pub struct OidcTransport {
    pub http: Arc<dyn HttpExchange>,
    pub wall: Arc<dyn WallClock>,
}

const MAXIMUM_RESPONSE_BYTES: NonZeroUsize = NonZeroUsize::new(4 << 20).unwrap();
const EXCHANGE_TIMEOUT: NonZeroTimeout = NonZeroTimeout::of_secs(NonZeroU64::new(30).unwrap());

struct JsonResponse {
    status: u16,
    body: Value,
    _reservation: Arc<MemoryReservation>,
}

impl JsonResponse {
    fn read(response: HttpResponse, memory: &Arc<MemoryBudget>) -> Result<Self> {
        if response.body.len() > MAXIMUM_RESPONSE_BYTES.get() { return Err(body_limit()); }
        let body = serde_json::from_slice(&response.body)
            .map_err(|_| Anomaly::from_code(crate::errors::INVALID_RESPONSE, "OIDC endpoint returned invalid JSON"))?;
        let reservation = memory.reserve(json_bytes(&body)?)?;
        Ok(Self { status: response.status, body, _reservation: reservation })
    }
}

/// The configured issuer's HTTPS exchange (pc-d29 slice 3): one egress scope and one anchor set, fixed when the provider
/// opens over the network its composition supplied. Every OIDC request, discovery and every discovered endpoint
/// included, is admitted and secured here; no request site chooses a destination or TLS settings.
struct IssuerExchange {
    http: Arc<dyn HttpExchange>,
    policy: EgressPolicy,
    security: TransportSecurity,
    memory: Arc<MemoryBudget>,
}

/// An endpoint the issuer exchange admitted under its configured hosts and port rules.
#[derive(Clone)]
struct IssuerEndpoint(Destination);

impl IssuerExchange {
    fn bind(config: &OidcConfig, http: Arc<dyn HttpExchange>, memory: Arc<MemoryBudget>) -> Self {
        Self {
            http,
            policy: config.egress(),
            security: TransportSecurity::VerifiedTls {
                anchors: config.issuer_anchors.clone(), server_name: None, client_identity: None,
            },
            memory,
        }
    }

    fn admit(&self, url: &str) -> Result<IssuerEndpoint> {
        self.policy.admit_url(url).map(IssuerEndpoint)
            .map_err(|_| discovery_failed("OIDC endpoint is outside its HTTPS egress grant"))
    }

    fn request(&self, endpoint: &IssuerEndpoint, method: HttpMethod) -> HttpRequest {
        HttpRequest {
            destination: endpoint.0.clone(), security: self.security.clone(), method, headers: Vec::new(),
            body: Vec::new().into(), auth: HttpAuth::None,
            timeout: EXCHANGE_TIMEOUT,
            maximum_response_bytes: MAXIMUM_RESPONSE_BYTES,
        }
    }

    async fn exchange(&self, request: HttpRequest) -> Result<JsonResponse> {
        let response = self.http.execute(request).await?;
        // An issuer that is down or overloaded has judged no credential.
        if response.status == 429 || response.status >= 500 {
            return Err(Anomaly::from_code(crate::errors::HTTP, "The OIDC issuer did not answer")
                .with_context("status", response.status.into()));
        }
        JsonResponse::read(response, &self.memory)
    }
}

pub(crate) struct Provider {
    issuer: String,
    audience: String,
    token_endpoint: IssuerEndpoint,
    introspection_endpoint: IssuerEndpoint,
    userinfo_endpoint: Option<IssuerEndpoint>,
    jwks_endpoint: Option<IssuerEndpoint>,
    device_endpoint: Option<IssuerEndpoint>,
    client_id: String,
    client_secret: Secret,
    max_proof_age: Duration,
    accepted_client_credentials: BTreeSet<String>,
    pub rules: Vec<MethodRule>,
    grants: Grants,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    issuer_exchange: IssuerExchange,
    memory: Arc<MemoryBudget>,
    /// The cell whose recorded configured-policy revision decides this issuer's configured principals on a cell node.
    cell: Option<Arc<crate::CellPolicy>>,
}

struct Token {
    access: Secret,
    refresh: Option<Secret>,
    expires_at: Tick,
    /// The clocks from before the request that returned this token: a host suspend since then spends its lifetime.
    started_at: HeldSince,
    _reservation: Arc<MemoryReservation>,
}

impl Token {
    fn parse(body: &Value, started_at: HeldSince, old_refresh: Option<&Secret>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let expires_at = expires_at(body, started_at.tick())?;
        let access = string(body, "access_token")?;
        let refresh = body.get("refresh_token").and_then(Value::as_str).or_else(|| old_refresh.map(Secret::expose));
        let bytes = access.len()
            .checked_add(refresh.map_or(0, str::len))
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<Self>()))
            .ok_or_else(|| invalid("OIDC token is too large"))?;
        let reservation = memory.reserve(bytes)?;
        Ok(Self {
            access: Secret::new(access),
            refresh: refresh.map(Secret::new),
            expires_at,
            started_at,
            _reservation: reservation,
        })
    }

    fn expired(&self, clock: &dyn Monotonic) -> bool {
        self.started_at.until(self.expires_at.saturating_duration_since(self.started_at.tick()), clock).is_none()
    }
}

enum RefreshGrant {
    Password,
    ClientCredentials { id: String, secret: Secret, _reservation: Arc<MemoryReservation> },
}

pub(crate) struct Credentials {
    provider: Arc<Provider>,
    grant: RefreshGrant,
    proof: Mutex<Proof>,
    /// How many renewals of this proof have failed.
    failures: AtomicU64,
}

/// The proof of one login. Every principal that came from the login shares it, and no other login does.
struct Proof {
    token: Token,
    failed: Option<FailedRenewal>,
}

/// The last failed renewal. Those who waited for it take its answer, and nobody asks again before `again_at`.
struct FailedRenewal {
    error: Anomaly,
    again_at: Tick,
}

/// How long an issuer that gave no answer is not asked again for the same proof.
const UNANSWERED_PAUSE: Duration = Duration::from_secs(1);

impl Credentials {
    /// Renews the proof once it has ended. Many callers of one login make one request, and a request that failed answers
    /// each of them that waited for it.
    pub async fn revalidate(&self, subject: &str) -> Result<()> {
        let seen = self.failures.load(Ordering::Acquire);
        let mut proof = self.proof.lock().await;
        let clock = self.provider.monotonic.as_ref();
        if !proof.token.expired(clock) {
            return Ok(());
        }
        if let Some(failed) = &proof.failed
            && (self.failures.load(Ordering::Acquire) != seen || clock.now() < failed.again_at)
        {
            return Err(failed.error.clone());
        }
        let Err(error) = self.renew(&mut proof.token, subject).await else {
            proof.failed = None;
            return Ok(());
        };
        let now = clock.now();
        let again_at = if error.category().leaves_unjudged() { now.saturating_add(UNANSWERED_PAUSE) } else { now };
        proof.failed = Some(FailedRenewal { error: error.clone(), again_at });
        self.failures.fetch_add(1, Ordering::Release);
        Err(error)
    }

    async fn renew(&self, token: &mut Token, subject: &str) -> Result<()> {
        let fields = match &self.grant {
            RefreshGrant::Password => fields([
                ("grant_type", "refresh_token"),
                ("refresh_token", token.refresh.as_ref().ok_or_else(|| refresh_failed(None))?.expose()),
            ]),
            RefreshGrant::ClientCredentials { id, secret, .. } => fields([
                ("grant_type", "client_credentials"),
                ("scope", "openid"),
                ("client_id", id.as_str()),
                ("client_secret", secret.expose()),
            ]),
        };
        let (started_at, response) = self.provider.token(fields).await.map_err(|error| unrefreshed(error, None))?;
        if response.status != 200 {
            return Err(refresh_failed(Some(response.status)));
        }
        let old_refresh = match &self.grant {
            RefreshGrant::Password => token.refresh.as_ref(),
            RefreshGrant::ClientCredentials { .. } => None,
        };
        let mut next = Token::parse(&response.body, started_at, old_refresh, &self.provider.memory)
            .map_err(|error| unrefreshed(error, Some(response.status)))?;
        if next.access.expose() == token.access.expose() {
            return Err(refresh_failed(None));
        }
        let verified = self.provider.prove(&mut next, self.provider.client_for(&self.grant))
            .await.map_err(|error| unrefreshed(error, None))?;
        if verified.as_str() != subject {
            return Err(refresh_failed(None));
        }
        *token = next;
        Ok(())
    }
}

impl Provider {
    pub async fn open(
        config: OidcConfig,
        memory: Arc<MemoryBudget>,
        monotonic: Arc<dyn Monotonic>,
        transport: Option<OidcTransport>,
        cell: Option<Arc<crate::CellPolicy>>,
    ) -> Result<Arc<Self>> {
        let audience = config.audience.as_ref().filter(|audience| !audience.trim().is_empty()).cloned()
            .ok_or_else(|| Anomaly::from_code(crate::errors::OIDC_CONFIGURATION, "OIDC requires an audience"))?;
        let OidcTransport { http, wall } =
            transport.ok_or_else(|| Anomaly::from_code(crate::errors::HTTP, "OIDC requires an external HTTP exchange"))?;
        if config.client_id.is_empty() || config.client_secret.expose().is_empty()
            || config.max_proof_age < Duration::from_secs(1) || config.max_proof_age > Duration::from_secs(86_400)
            || config.accepted_client_credentials.iter().any(|id| id.is_empty())
        {
            return Err(Anomaly::from_code(crate::errors::OIDC_CONFIGURATION, "OIDC requires a client and a bounded proof lifetime"));
        }
        let exchange = IssuerExchange::bind(&config, http, Arc::clone(&memory));
        exchange.admit(config.issuer_url.as_str())?;
        let issuer_url = Url::parse(&config.issuer_url).map_err(|_| discovery_failed("Invalid OIDC issuer URL"))?;
        if issuer_url.query().is_some() || issuer_url.fragment().is_some() {
            return Err(discovery_failed("OIDC issuer must be an HTTPS URL without a query or fragment"));
        }
        let discovery_url = format!("{}/.well-known/openid-configuration", config.issuer_url.as_str().trim_end_matches('/'));
        let discovery = exchange.request(&exchange.admit(&discovery_url)?, HttpMethod::Get);
        let response = exchange.exchange(discovery).await
            .map_err(|_| discovery_failed("Error fetching OIDC configuration"))?;
        if response.status != 200 {
            return Err(discovery_failed("Failed to discover OIDC configuration")
                .with_context("status", response.status.into()));
        }
        if string(&response.body, "issuer").ok() != Some(config.issuer_url.as_str()) {
            return Err(discovery_failed("OIDC discovery returned a different issuer"));
        }
        let endpoint = |name: &str| -> Result<IssuerEndpoint> {
            let url = response.body.get(name).and_then(Value::as_str).ok_or_else(|| {
                discovery_failed(format!("OIDC configuration missing required {name}"))
            })?;
            exchange.admit(url)
        };
        let device_endpoint = response.body.get("device_authorization_endpoint")
            .map(|_| endpoint("device_authorization_endpoint"))
            .transpose()?;
        let jwks_endpoint = response.body.get("jwks_uri").map(|_| endpoint("jwks_uri")).transpose()?;
        let token_endpoint = endpoint("token_endpoint")?;
        let introspection_endpoint = endpoint("introspection_endpoint")?;
        let userinfo_endpoint = response.body.get("userinfo_endpoint").map(|_| endpoint("userinfo_endpoint")).transpose()?;
        let accepted_client_credentials = if config.accepted_client_credentials.is_empty() {
            [config.client_id.clone()].into()
        } else {
            config.accepted_client_credentials
        };
        Ok(Arc::new(Self {
            issuer: config.issuer_url,
            audience,
            token_endpoint,
            introspection_endpoint,
            userinfo_endpoint,
            jwks_endpoint,
            device_endpoint,
            client_id: config.client_id,
            client_secret: config.client_secret,
            max_proof_age: config.max_proof_age,
            accepted_client_credentials,
            rules: config.rules,
            grants: config.grants,
            monotonic,
            wall,
            issuer_exchange: exchange,
            memory,
            cell,
        }))
    }

    fn audience_matches(&self, body: &Value) -> bool {
        let expected = &self.audience;
        match body.get("aud") {
            Some(Value::String(actual)) => actual == expected,
            Some(Value::Array(items)) if items.iter().all(Value::is_string) =>
                items.iter().any(|item| item.as_str() == Some(expected.as_str())),
            _ => false,
        }
    }

    fn base_fields(&self) -> BTreeMap<String, Secret> {
        fields([("client_id", self.client_id.as_str()), ("client_secret", self.client_secret.expose())])
    }

    async fn token(&self, fields: BTreeMap<String, Secret>) -> Result<(HeldSince, JsonResponse)> {
        let mut body = self.base_fields();
        body.extend(fields);
        let started_at = HeldSince::now(&self.monotonic);
        let response = self.post_form(&self.token_endpoint, body, HttpAuth::None).await?;
        Ok((started_at, response))
    }

    async fn userinfo(&self, endpoint: &IssuerEndpoint, token: &Token) -> Result<JsonResponse> {
        self.require_live(token)?;
        let mut request = self.issuer_exchange.request(endpoint, HttpMethod::Get);
        request.auth = HttpAuth::Bearer(zeroize::Zeroizing::new(token.access.expose().to_owned()));
        let response = self.issuer_exchange.exchange(request).await?;
        self.require_live(token)?;
        Ok(response)
    }

    fn require_live(&self, token: &Token) -> Result<()> {
        if token.expired(self.monotonic.as_ref()) {
            return Err(Anomaly::from_code(crate::errors::FAILED, "OIDC access token has expired"));
        }
        Ok(())
    }

    async fn post_form(
        &self, endpoint: &IssuerEndpoint, fields: BTreeMap<String, Secret>, auth: HttpAuth,
    ) -> Result<JsonResponse> {
        let capacity = fields.iter().try_fold(0usize, |size, (key, value)| {
            size.checked_add(key.len())?.checked_add(value.expose().len())?.checked_add(2)
        }).and_then(|size| size.checked_mul(3)).ok_or_else(body_limit)?;
        let reservation = self.memory.reserve(capacity)?;
        let bytes = {
            let mut encoder = url::form_urlencoded::Serializer::new(String::with_capacity(capacity));
            for (key, value) in &fields { encoder.append_pair(key, value.expose()); }
            zeroize::Zeroizing::new(encoder.finish().into_bytes())
        };
        let mut request = self.issuer_exchange.request(endpoint, HttpMethod::Post);
        request.auth = auth;
        request.headers.push(("content-type".into(), "application/x-www-form-urlencoded".into()));
        request.body = bytes::Bytes::from_owner(FormBody {
            bytes, _reservation: reservation,
        });
        self.issuer_exchange.exchange(request).await
    }

    fn client_for<'a>(&'a self, grant: &'a RefreshGrant) -> &'a str {
        match grant {
            RefreshGrant::Password => &self.client_id,
            RefreshGrant::ClientCredentials { id, .. } => id,
        }
    }

    async fn prove(&self, token: &mut Token, client: &str) -> Result<OidcSub> {
        self.require_live(token)?;
        let now = self.monotonic.now();
        let jwt_claims = self.jwt_claims(&token.access).await?;
        self.require_live(token)?;
        let response = self.post_form(
            &self.introspection_endpoint,
            fields([("token", token.access.expose()), ("token_type_hint", "access_token")]),
            HttpAuth::Basic {
                username: form_component(&self.client_id),
                password: zeroize::Zeroizing::new(form_component(self.client_secret.expose())),
            },
        ).await?;
        let status = &response.body;
        if response.status != 200 || status.get("active").and_then(Value::as_bool) != Some(true)
            || string(status, "iss").ok() != Some(self.issuer.as_str())
            || string(status, "client_id").ok() != Some(client)
            || !self.audience_matches(status)
        {
            return Err(proof_refused());
        }
        let subject = OidcSub::new(string(status, "sub")?)?;
        let wall = self.wall.now();
        let proof_limit = token.started_at.tick().saturating_add(self.max_proof_age);
        token.expires_at = token.expires_at.min(self.proof_deadline(status, now, wall, proof_limit)?);
        if let Some(claims) = jwt_claims {
            if string(&claims, "iss").ok() != Some(self.issuer.as_str())
                || string(&claims, "client_id").ok() != Some(client)
                || string(&claims, "sub").ok() != Some(subject.as_str())
                || !self.audience_matches(&claims)
                || token_time(&claims, "iat")?.is_none() || token_time(&claims, "exp")?.is_none()
            {
                return Err(proof_refused());
            }
            token.expires_at = token.expires_at.min(self.proof_deadline(&claims, now, wall, proof_limit)?);
        }
        self.require_live(token)?;
        if let Some(endpoint) = &self.userinfo_endpoint {
            let userinfo = self.userinfo(endpoint, token).await?;
            if userinfo.status != 200 || string(&userinfo.body, "sub").ok() != Some(subject.as_str())
                || !self.audience_matches(&userinfo.body)
            {
                return Err(proof_refused());
            }
        }
        Ok(subject)
    }

    fn proof_deadline(&self, claims: &Value, now: Tick, wall: WallTime, proof_limit: Tick) -> Result<Tick> {
        let issued_at = token_time(claims, "iat")?;
        if token_time(claims, "nbf")?.is_some_and(|not_before| not_before > wall)
            || issued_at.is_some_and(|issued_at| issued_at > wall)
        {
            return Err(proof_refused());
        }
        let expiry = token_time(claims, "exp")?.map_or(proof_limit, |expires| {
            now.saturating_add(expires.saturating_duration_since(wall))
        });
        let age_limit = issued_at.map_or(proof_limit, |issued_at| {
            now.saturating_add(issued_at.saturating_add(self.max_proof_age).saturating_duration_since(wall))
        });
        Ok(proof_limit.min(expiry).min(age_limit))
    }

    async fn jwt_claims(&self, token: &Secret) -> Result<Option<Value>> {
        let Some(header) = jwt::read_header(token.expose())? else { return Ok(None); };
        let endpoint = self.jwks_endpoint.as_ref().ok_or_else(proof_refused)?;
        let response = self.issuer_exchange.exchange(self.issuer_exchange.request(endpoint, HttpMethod::Get)).await?;
        if response.status != 200 {
            return Err(proof_refused());
        }
        jwt::verified_claims(token.expose(), &header, &response.body).map(Some)
    }

    async fn authenticate_token(self: &Arc<Self>, mut token: Token, grant: RefreshGrant) -> Result<ProvedAccount> {
        let sub = self.prove(&mut token, self.client_for(&grant)).await?;
        let identity = AccountIdentity::Oidc { issuer: self.issuer.clone(), sub };
        let refresh = Arc::new(Credentials {
            provider: Arc::clone(self), grant, proof: Mutex::new(Proof { token, failed: None }), failures: AtomicU64::new(0),
        });
        Ok(ProvedAccount { identity, refresh: Some(refresh) })
    }

    /// The configured principal of an authenticated OIDC account.
    fn admit(&self, account: ProvedAccount) -> Result<Arc<Principal>> {
        let policy = self.configured_policy(&account.identity);
        Principal::admit(
            Authority::Configured {
                account: account.identity, policy, proof: crate::AccountProof::Proved, refresh: account.refresh, cell: self.cell.clone(),
            },
            &self.memory,
        )
    }

    pub(crate) fn configured_policy(&self, account: &AccountIdentity) -> AccessPolicy {
        let grants = match account {
            AccountIdentity::Oidc { issuer, sub } if *issuer == self.issuer => self.grants.get(sub.as_str()),
            _ => None,
        };
        AccessPolicy::for_account(grants)
    }

    async fn principal(self: &Arc<Self>, token: Token, grant: RefreshGrant) -> Result<Arc<Principal>> {
        self.admit(self.authenticate_token(token, grant).await?)
    }

    pub async fn authenticate_password(self: &Arc<Self>, user: &str, password: &str) -> Result<ProvedAccount> {
        let (started_at, response) = self.token(fields([
            ("grant_type", "password"),
            ("scope", "openid"),
            ("username", user),
            ("password", password),
        ]))
        .await?;
        if response.status != 200 {
            return Err(Anomaly::from_code(crate::errors::FAILED, format!("Password authentication failed for user: {user}"))
                .with_context("status", response.status.into()));
        }
        let token = Token::parse(&response.body, started_at, None, &self.memory)?;
        self.authenticate_token(token, RefreshGrant::Password).await
    }

    pub async fn authenticate_client_credentials(
        self: &Arc<Self>,
        id: &str,
        secret: &str,
    ) -> Result<ProvedAccount> {
        if !self.accepted_client_credentials.contains(id) {
            return Err(proof_refused());
        }
        let (started_at, response) = self.token(fields([
            ("grant_type", "client_credentials"),
            ("scope", "openid"),
            ("client_id", id),
            ("client_secret", secret),
        ]))
        .await?;
        if response.status != 200 {
            return Err(Anomaly::from_code(crate::errors::FAILED, format!("Client credentials authentication failed for client: {id}"))
            .with_context("status", response.status.into()));
        }
        let bytes = id.len()
            .checked_add(secret.len())
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<RefreshGrant>()))
            .ok_or_else(|| invalid("Client credentials are too large"))?;
        let reservation = self.memory.reserve(bytes)?;
        let token = Token::parse(&response.body, started_at, None, &self.memory)?;
        self.authenticate_token(
            token,
            RefreshGrant::ClientCredentials { id: id.into(), secret: Secret::new(secret), _reservation: reservation },
        )
        .await
    }

    pub async fn device(self: &Arc<Self>) -> Result<DeviceAuthorization> {
        let endpoint = self.device_endpoint.as_ref().ok_or_else(|| {
            Anomaly::from_code(crate::errors::DEVICE_AUTH_UNSUPPORTED, "OIDC provider does not support device authorization flow - missing device_authorization_endpoint")
        })?;
        let mut body = self.base_fields();
        body.insert("scope".into(), Secret::new("openid"));
        let started_at = self.monotonic.now();
        let response = self.post_form(endpoint, body, HttpAuth::None).await?;
        if response.status != 200 {
            return Err(Anomaly::from_code(crate::errors::FAILED, format!("Failed to obtain device info from {}", endpoint.0.authority()))
                .with_context("status", response.status.into()));
        }
        let interval = match response.body.get("interval") {
            None => 5,
            Some(interval) => interval.as_u64().ok_or_else(|| invalid("OIDC device polling interval is invalid"))?,
        };
        let url = string(&response.body, "verification_uri_complete")?;
        let code = string(&response.body, "device_code")?;
        let expires_at = expires_at(&response.body, started_at)?;
        let bytes = url.len()
            .checked_add(code.len())
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<DeviceAuthorization>()))
            .ok_or_else(|| invalid("Device authorization is too large"))?;
        let reservation = self.memory.reserve(bytes)?;
        Ok(DeviceAuthorization {
            provider: Arc::clone(self),
            url: Url::parse(url).map_err(|_| invalid("OIDC verification URL is invalid"))?,
            code: Secret::new(code),
            interval: Duration::from_secs(if interval == 0 { 5 } else { interval }),
            _reservation: reservation,
            expires_at,
        })
    }
}

pub struct DeviceAuthorization {
    provider: Arc<Provider>,
    url: Url,
    code: Secret,
    interval: Duration,
    expires_at: Tick,
    _reservation: Arc<MemoryReservation>,
}

impl DeviceAuthorization {
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// Polls on the caller's task until authorized, expired, rejected or cancelled.
    pub async fn await_principal(self, cancellation: &CancellationToken) -> Result<Arc<Principal>> {
        cancellation
            .run_until_cancelled(async {
                let mut interval = self.interval;
                loop {
                    if self.provider.monotonic.now() >= self.expires_at {
                        return Err(Anomaly::from_code(crate::errors::FAILED, "Device authorization has expired"));
                    }
                    let (started_at, response) = self.provider.token(fields([
                        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                        ("device_code", self.code.expose()),
                    ]))
                    .await?;
                    match response.status {
                        200 => {
                            let token = Token::parse(
                                &response.body,
                                started_at,
                                None,
                                &self.provider.memory,
                            )?;
                            return self.provider.principal(token, RefreshGrant::Password).await;
                        }
                        400 if response.body.get("error").and_then(Value::as_str) == Some("authorization_pending") => {
                            self.wait_for_poll(interval).await;
                        }
                        400 if response.body.get("error").and_then(Value::as_str) == Some("slow_down") => {
                            interval = interval.saturating_add(Duration::from_secs(5));
                            self.wait_for_poll(interval).await;
                        }
                        status => {
                            return Err(Anomaly::from_code(crate::errors::FAILED, format!("Device authentication failed with status {status}"))
                            .with_context("status", status.into()));
                        }
                    }
                }
            })
            .await
            .ok_or_else(|| Anomaly::from_code(crate::errors::CANCELLED, "Device authorization cancelled"))?
    }

    async fn wait_for_poll(&self, interval: Duration) {
        let clock = &self.provider.monotonic;
        clock.sleep_until(clock.now().checked_add(interval).unwrap_or(self.expires_at).min(self.expires_at)).await;
    }
}

fn fields<const N: usize>(pairs: [(&str, &str); N]) -> BTreeMap<String, Secret> {
    pairs.into_iter().map(|(key, value)| (key.into(), Secret::new(value))).collect()
}

fn form_component(value: &str) -> String {
    let mut buffer = url::form_urlencoded::Serializer::new(String::new());
    buffer.append_key_only(value);
    buffer.finish()
}

fn token_time(body: &Value, field: &str) -> Result<Option<WallTime>> {
    body.get(field)
        .map(|value| value.as_i64().filter(|seconds| *seconds >= 0)
            .and_then(WallTime::from_secs).ok_or_else(proof_refused))
        .transpose()
}

fn proof_refused() -> Anomaly {
    Anomaly::from_code(crate::errors::FAILED, "OIDC token proof was refused")
}

fn string<'a>(body: &'a Value, field: &str) -> Result<&'a str> {
    body.get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid(format!("OIDC response missing required {field}")))
}

fn expires_at(body: &Value, started_at: Tick) -> Result<Tick> {
    let seconds = body.get("expires_in").and_then(Value::as_u64).filter(|seconds| *seconds > 0)
        .ok_or_else(|| invalid("OIDC response requires a positive expires_in"))?;
    started_at.checked_add(Duration::from_secs(seconds))
        .ok_or_else(|| invalid("OIDC expiry overflows"))
}

fn discovery_failed(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::OIDC_DISCOVERY, message)
}

/// A refresh that ended with `error`: only an answer of the issuer ends the login. One it did not give keeps it, and the
/// call asks again.
fn unrefreshed(error: Anomaly, status: Option<u16>) -> Anomaly {
    if error.category().leaves_unjudged() { error } else { refresh_failed(status) }
}

fn refresh_failed(status: Option<u16>) -> Anomaly {
    let error = Anomaly::from_code(crate::errors::REFRESH_FAILED, "Failed to refresh OIDC session");
    match status {
        Some(status) => error.with_context("status", status.into()),
        None => error,
    }
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_RESPONSE, message)
}

struct FormBody {
    bytes: zeroize::Zeroizing<Vec<u8>>,
    _reservation: Arc<MemoryReservation>,
}

impl AsRef<[u8]> for FormBody {
    fn as_ref(&self) -> &[u8] { self.bytes.as_slice() }
}

fn body_limit() -> Anomaly {
    Anomaly::from_code(crate::errors::RESPONSE_TOO_LARGE, "OIDC exchange exceeds its byte limit")
}
fn json_bytes(value: &Value) -> Result<usize> {
    let extra = match value {
        Value::String(value) => value.capacity(),
        Value::Array(values) => values.iter().try_fold(values.capacity() * std::mem::size_of::<Value>(), |bytes, value| bytes.checked_add(json_bytes(value)?).ok_or_else(body_limit))?,
        Value::Object(values) => values.iter().try_fold(values.len() * (std::mem::size_of::<Value>() + 96), |bytes, (key, value)| bytes.checked_add(key.capacity()).and_then(|bytes| bytes.checked_add(json_bytes(value).ok()?)).ok_or_else(body_limit))?,
        _ => 0,
    };
    std::mem::size_of::<Value>().checked_add(extra).ok_or_else(body_limit)
}

#[cfg(test)]
mod issuer_exchange_tests {
    use std::sync::Mutex;

    use serde_json::json;

    use super::*;

    struct Recording {
        token_endpoint: &'static str,
        seen: Mutex<Vec<(String, bool)>>,
    }

    #[async_trait::async_trait]
    impl HttpExchange for Recording {
        async fn execute(&self, request: HttpRequest) -> Result<HttpResponse> {
            let pinned = matches!(&request.security, TransportSecurity::VerifiedTls { server_name: None, client_identity: None, .. });
            self.seen.lock().unwrap().push((request.destination.host().to_owned(), pinned));
            HttpResponse::json(200, &json!({
                "issuer": "https://issuer.example",
                "introspection_endpoint": "https://issuer.example/introspect",
                "token_endpoint": self.token_endpoint,
            }))
        }
    }

    fn config() -> OidcConfig {
        OidcConfig {
            issuer_url: "https://issuer.example".into(),
            issuer_anchors: TrustAnchors::new(vec![vec![1]]).unwrap(),
            endpoint_hosts: vec!["tokens.example".into()],
            allow_private: false,
            audience: Some("rtdb".into()),
            client_id: "client".into(),
            client_secret: Secret::new("configured"),
            max_proof_age: Duration::from_secs(300),
            accepted_client_credentials: Default::default(),
            rules: Vec::new(),
            grants: Default::default(),
        }
    }

    async fn open(token_endpoint: &'static str) -> (Result<Arc<Provider>>, Vec<(String, bool)>) {
        let http = Arc::new(Recording { token_endpoint, seen: Mutex::new(Vec::new()) });
        let transport = OidcTransport { http: http.clone(), wall: rtdb_effects::system::wall() };
        let provider = Provider::open(config(), MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), Some(transport), None).await;
        let seen = http.seen.lock().unwrap().clone();
        (provider, seen)
    }

    #[tokio::test]
    async fn discovery_is_pinned_and_a_discovered_endpoint_outside_the_issuer_scope_is_refused_before_any_secret() {
        let (provider, seen) = open("https://elsewhere.example/token").await;
        assert_eq!(provider.err().unwrap().code, crate::errors::OIDC_DISCOVERY);
        assert_eq!(seen, [("issuer.example".to_owned(), true)]);

        let (provider, seen) = open("https://tokens.example/token").await;
        let provider = provider.unwrap();
        assert_eq!(seen, [("issuer.example".to_owned(), true)]);
        assert_eq!(provider.token_endpoint.0.host(), "tokens.example");
        let request = provider.issuer_exchange.request(&provider.token_endpoint, HttpMethod::Post);
        assert!(matches!(request.security, TransportSecurity::VerifiedTls { server_name: None, client_identity: None, .. }));
    }
}
