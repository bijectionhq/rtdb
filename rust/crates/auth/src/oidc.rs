use std::num::{NonZeroU64, NonZeroUsize};

use std::collections::BTreeSet;
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};
use std::time::Duration;

use rtdb_outbound::{Destination, EgressPolicy, HttpAuth, HttpExchange, HttpMethod, HttpRequest, HttpResponse, NonZeroTimeout, TransportSecurity, TrustAnchors};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use bijection_effects::{Monotonic, Tick, WallClock, WallTime};
use rtdb_effects::HeldSince;
use rtdb_trust::principal::CredentialRefresh;
use rtdb_value::error::{Anomaly, Result};
use serde_json::Value;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::{
    AccessPolicy, AccountIdentity, AccountPolicies, Grants, MethodRule,
    Login, Method, MethodOutcome, OidcSub, ProvedAccount, Secret,
};
use oidc_step::DeviceStepAction;
use proof_step::Left;

mod jwt;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod oidc_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod proof_step;

#[derive(Clone)]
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

/// Tells how many clients may use the client credentials grant, and not which.
impl std::fmt::Debug for OidcConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcConfig")
            .field("issuer_url", &self.issuer_url)
            .field("issuer_anchors", &self.issuer_anchors)
            .field("endpoint_hosts", &self.endpoint_hosts)
            .field("allow_private", &self.allow_private)
            .field("audience", &self.audience)
            .field("client_id", &self.client_id)
            .field("client_secret", &self.client_secret)
            .field("max_proof_age", &self.max_proof_age)
            .field("accepted_clients", &self.accepted_client_credentials.len())
            .field("rules", &self.rules)
            .field("grants", &self.grants)
            .finish()
    }
}

impl OidcConfig {
    /// The issuer and explicitly configured endpoint hosts share a pinned HTTPS scope.
    pub fn egress(&self) -> EgressPolicy {
        let url = Url::parse(&self.issuer_url).ok();
        let issuer = url.as_ref().and_then(Url::host_str).into_iter()
            .map(|host| host.trim_start_matches('[').trim_end_matches(']'));
        EgressPolicy {
            allow_private: self.allow_private,
            ..EgressPolicy::exact_hosts(issuer.chain(self.endpoint_hosts.iter().map(String::as_str)))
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
        if !oidc_step::response_within_limit(response.body.len(), MAXIMUM_RESPONSE_BYTES.get()) {
            return Err(body_limit());
        }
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
        if oidc_step::issuer_status_unavailable(response.status) {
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
    grants: AccountPolicies,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    issuer_exchange: IssuerExchange,
    memory: Arc<MemoryBudget>,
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
        let refresh = proof_step::refresh_secret(
            body.get("refresh_token").and_then(Value::as_str), old_refresh.map(Secret::expose),
        );
        let bytes = oidc_step::token_memory_bytes(
            access.len(),
            refresh.map_or(0, str::len),
            std::mem::size_of::<Self>(),
        )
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

impl RefreshGrant {
    /// The form that asks for the next token of this grant.
    fn form<'a>(&'a self, token: &'a Token, provider: &'a Provider) -> Result<FormFields<'a, 4>> {
        Ok(match self {
            Self::Password => {
                let [id, secret] = provider.base_fields();
                fields([
                    id, secret, ("grant_type", "refresh_token"),
                    ("refresh_token", token.refresh.as_ref().ok_or_else(|| refresh_failed(None))?.expose()),
                ])
            }
            Self::ClientCredentials { id, secret, .. } => client_credentials_form(id, secret.expose()),
        })
    }

    /// The refresh token that stays in use where the issuer returns none.
    fn retained<'a>(&self, token: &'a Token) -> Option<&'a Secret> {
        match self {
            Self::Password => token.refresh.as_ref(),
            Self::ClientCredentials { .. } => None,
        }
    }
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

impl Proof {
    /// The failure that answers a caller without another request: one that it waited for, or one too recent to ask again.
    fn standing_failure(&self, waited: bool, now: Tick) -> Option<Anomaly> {
        self.failed.as_ref().filter(|failed| oidc_step::cached_failure_blocks(waited, now < failed.again_at))
            .map(|failed| failed.error.clone())
    }
}

/// The last failed renewal. Those who waited for it take its answer, and nobody asks again before `again_at`.
struct FailedRenewal {
    error: Anomaly,
    again_at: Tick,
}

impl FailedRenewal {
    fn at(error: &Anomaly, now: Tick) -> Self {
        let pause_secs = oidc_step::retry_backoff_secs(error.category().leaves_unjudged(), UNANSWERED_PAUSE.as_secs());
        Self { error: error.clone(), again_at: now.saturating_add(Duration::from_secs(pause_secs)) }
    }
}

/// How long an issuer that gave no answer is not asked again for the same proof.
const UNANSWERED_PAUSE: Duration = Duration::from_secs(1);

#[async_trait::async_trait]
impl CredentialRefresh for Credentials {
    /// Renews the proof once it has ended. Many callers of one login make one request, and a request that failed answers
    /// each of them that waited for it.
    async fn revalidate(&self, subject: &str) -> Result<()> {
        let seen = self.failures.load(Ordering::Acquire);
        let mut proof = self.proof.lock().await;
        let clock = self.provider.monotonic.as_ref();
        if !proof.token.expired(clock) {
            return Ok(());
        }
        if let Some(error) = proof.standing_failure(self.failures.load(Ordering::Acquire) != seen, clock.now()) {
            return Err(error);
        }
        let renewed = self.renew(&mut proof.token, subject).await;
        proof.failed = renewed.as_ref().err().map(|error| FailedRenewal::at(error, clock.now()));
        if renewed.is_err() { self.failures.fetch_add(1, Ordering::Release); }
        renewed
    }
}

impl Credentials {
    async fn renew(&self, token: &mut Token, subject: &str) -> Result<()> {
        let body = self.grant.form(token, &self.provider)?;
        let (started_at, response) = self.provider.token(body).await.map_err(|error| unrefreshed(error, None))?;
        if !oidc_step::http_status_ok(response.status) {
            return Err(refresh_failed(Some(response.status)));
        }
        let next = Token::parse(&response.body, started_at, self.grant.retained(token), &self.provider.memory)
            .map_err(|error| unrefreshed(error, Some(response.status)))?;
        let mut next = proof_step::renewal_candidate(next.access.expose() == token.access.expose(), next)
            .ok_or_else(|| refresh_failed(None))?;
        let verified = self.provider.prove(&mut next, self.provider.client_for(&self.grant))
            .await.map_err(|error| unrefreshed(error, None))?;
        *token = proof_step::renewed(verified.as_str().as_bytes(), subject.as_bytes(), next)
            .ok_or_else(|| refresh_failed(None))?;
        Ok(())
    }
}

struct DiscoveredEndpoints {
    token_endpoint: IssuerEndpoint,
    introspection_endpoint: IssuerEndpoint,
    userinfo_endpoint: Option<IssuerEndpoint>,
    jwks_endpoint: Option<IssuerEndpoint>,
    device_endpoint: Option<IssuerEndpoint>,
}

impl Provider {
    pub async fn open(
        config: OidcConfig,
        memory: Arc<MemoryBudget>,
        monotonic: Arc<dyn Monotonic>,
        transport: Option<OidcTransport>,
    ) -> Result<Arc<Self>> {
        let audience = config.audience.as_ref().filter(|audience| !audience.trim().is_empty()).cloned()
            .ok_or_else(|| Anomaly::from_code(crate::errors::OIDC_CONFIGURATION, "OIDC requires an audience"))?;
        let OidcTransport { http, wall } =
            transport.ok_or_else(|| Anomaly::from_code(crate::errors::HTTP, "OIDC requires an external HTTP exchange"))?;
        Self::validate_open_config(&config)?;
        let exchange = IssuerExchange::bind(&config, http, Arc::clone(&memory));
        let discovery_url = Self::discovery_url(&exchange, &config.issuer_url)?;
        let discovery = exchange.request(&exchange.admit(&discovery_url)?, HttpMethod::Get);
        let discovered = Self::discover_endpoints(&exchange, discovery, &config).await?;
        Ok(Arc::new(Self {
            issuer: config.issuer_url,
            audience,
            token_endpoint: discovered.token_endpoint,
            introspection_endpoint: discovered.introspection_endpoint,
            userinfo_endpoint: discovered.userinfo_endpoint,
            jwks_endpoint: discovered.jwks_endpoint,
            device_endpoint: discovered.device_endpoint,
            client_id: config.client_id,
            client_secret: config.client_secret,
            max_proof_age: config.max_proof_age,
            accepted_client_credentials: config.accepted_client_credentials,
            rules: config.rules,
            grants: AccountPolicies::new(config.grants),
            monotonic,
            wall,
            issuer_exchange: exchange,
            memory,
        }))
    }

    fn validate_open_config(config: &OidcConfig) -> Result<()> {
        if !oidc_step::config_bounds_valid(
            config.client_id.is_empty(),
            config.client_secret.expose().is_empty(),
            config.max_proof_age.as_nanos(),
            config.accepted_client_credentials.iter().any(|id| id.is_empty()),
        ) {
            return Err(Anomaly::from_code(crate::errors::OIDC_CONFIGURATION, "OIDC requires a client and a bounded proof lifetime"));
        }
        Ok(())
    }

    fn discovery_url(exchange: &IssuerExchange, raw_issuer: &str) -> Result<String> {
        exchange.admit(raw_issuer)?;
        let issuer_url = Url::parse(raw_issuer).map_err(|_| discovery_failed("Invalid OIDC issuer URL"))?;
        if !oidc_step::issuer_url_clean(issuer_url.query().is_some(), issuer_url.fragment().is_some()) {
            return Err(discovery_failed("OIDC issuer must be an HTTPS URL without a query or fragment"));
        }
        Ok(format!("{}/.well-known/openid-configuration", raw_issuer.trim_end_matches('/')))
    }

    async fn discover_endpoints(
        exchange: &IssuerExchange,
        discovery: HttpRequest,
        config: &OidcConfig,
    ) -> Result<DiscoveredEndpoints> {
        let response = exchange.exchange(discovery).await
            .map_err(|_| discovery_failed("Error fetching OIDC configuration"))?;
        if !oidc_step::http_status_ok(response.status) {
            return Err(discovery_failed("Failed to discover OIDC configuration")
                .with_context("status", response.status.into()));
        }
        Self::endpoints_of(exchange, &response, config)
    }

    /// The endpoints that the configured issuer names, each within the egress grant of the exchange.
    fn endpoints_of(exchange: &IssuerExchange, response: &JsonResponse, config: &OidcConfig) -> Result<DiscoveredEndpoints> {
        let issuer = string(&response.body, "issuer").ok().map(str::as_bytes);
        if !proof_step::is_text(issuer, config.issuer_url.as_bytes()) {
            return Err(discovery_failed("OIDC discovery returned a different issuer"));
        }
        let endpoint = |name: &str| -> Result<IssuerEndpoint> {
            let url = response.body.get(name).and_then(Value::as_str).ok_or_else(|| {
                discovery_failed(format!("OIDC configuration missing required {name}"))
            })?;
            exchange.admit(url)
        };
        let device_endpoint = response.body.get("device_authorization_endpoint").map(|_| endpoint("device_authorization_endpoint")).transpose()?;
        let jwks_endpoint = response.body.get("jwks_uri").map(|_| endpoint("jwks_uri")).transpose()?;
        let token_endpoint = endpoint("token_endpoint")?;
        let introspection_endpoint = endpoint("introspection_endpoint")?;
        let userinfo_endpoint = response.body.get("userinfo_endpoint").map(|_| endpoint("userinfo_endpoint")).transpose()?;
        Ok(DiscoveredEndpoints { token_endpoint, introspection_endpoint, userinfo_endpoint, jwks_endpoint, device_endpoint })
    }

    fn audience_matches(&self, body: &Value) -> bool {
        let members = match body.get("aud") {
            Some(Value::Array(items)) => items.as_slice(),
            Some(single) => std::slice::from_ref(single),
            None => &[],
        };
        members.iter().try_fold(false, |found, item| {
            proof_step::audience_member(found, item.as_str().map(str::as_bytes), self.audience.as_bytes())
        }) == Some(true)
    }

    fn base_fields(&self) -> [FormField<'_>; 2] {
        [("client_id", self.client_id.as_str()), ("client_secret", self.client_secret.expose())]
    }

    async fn token<const N: usize>(&self, body: FormFields<'_, N>) -> Result<(HeldSince, JsonResponse)> {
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

    async fn post_form<const N: usize>(
        &self, endpoint: &IssuerEndpoint, fields: FormFields<'_, N>, auth: HttpAuth,
    ) -> Result<JsonResponse> {
        let body = FormBody::encode(&fields.0, &self.memory)?;
        let mut request = self.issuer_exchange.request(endpoint, HttpMethod::Post);
        request.auth = auth;
        request.headers.push(("content-type".into(), "application/x-www-form-urlencoded".into()));
        request.body = bytes::Bytes::from_owner(body);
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
        let response = self.introspect(token).await?;
        let status = &response.body;
        let asked = proof_step::Asked { issuer: self.issuer.as_bytes(), client: client.as_bytes() };
        let active = status.get("active").and_then(Value::as_bool) == Some(true);
        if !proof_step::vouched(response.status == 200, active, self.said(status), asked) {
            return Err(proof_refused());
        }
        let subject = OidcSub::new(string(status, "sub")?)?;
        let wall = self.wall.now();
        let proof_limit = token.started_at.tick().saturating_add(self.max_proof_age);
        token.expires_at = token.expires_at.min(self.proof_deadline(Self::token_times(status)?, now, wall, proof_limit)?);
        if let Some(claims) = jwt_claims {
            token.expires_at = token.expires_at.min(self.claims_deadline(claims, asked, &subject, now, wall, proof_limit)?);
        }
        self.require_live(token)?;
        self.verify_userinfo(token, &subject).await?;
        Ok(subject)
    }

    /// When the proof by the claims of a signed token ends. They have to agree with the status that the issuer gave it.
    fn claims_deadline(
        &self, claims: Value, asked: proof_step::Asked<'_>, subject: &OidcSub, now: Tick, wall: WallTime, proof_limit: Tick,
    ) -> Result<Tick> {
        let times = Self::token_times(&claims)?;
        if !proof_step::claims_agree(times, self.said(&claims), asked, subject.as_str().as_bytes()) {
            return Err(proof_refused());
        }
        let deadline = self.proof_deadline(times, now, wall, proof_limit)?;
        Ok(deadline)
    }

    async fn introspect(&self, token: &Token) -> Result<JsonResponse> {
        self.post_form(
            &self.introspection_endpoint,
            fields([("token", token.access.expose()), ("token_type_hint", "access_token")]),
            HttpAuth::Basic {
                username: form_component(&self.client_id),
                password: zeroize::Zeroizing::new(form_component(self.client_secret.expose())),
            },
        ).await
    }

    async fn verify_userinfo(&self, token: &Token, subject: &OidcSub) -> Result<()> {
        if let Some(endpoint) = &self.userinfo_endpoint {
            let userinfo = self.userinfo(endpoint, token).await?;
            if !proof_step::user_agrees(userinfo.status == 200, self.said(&userinfo.body), subject.as_str().as_bytes()) {
                return Err(proof_refused());
            }
        }
        Ok(())
    }

    /// What an answer or a set of claims says of a token.
    fn said<'a>(&self, body: &'a Value) -> proof_step::Said<'a> {
        let part = |name| string(body, name).ok().map(str::as_bytes);
        proof_step::Said { issuer: part("iss"), client: part("client_id"), subject: part("sub"), for_us: self.audience_matches(body) }
    }

    fn token_times(claims: &Value) -> Result<proof_step::Times> {
        let time = |name| Ok::<_, Anomaly>(token_time(claims, name)?.map(WallTime::as_micros));
        Ok(proof_step::Times { not_before: time("nbf")?, issued: time("iat")?, expires: time("exp")? })
    }

    fn proof_deadline(&self, times: proof_step::Times, now: Tick, wall: WallTime, proof_limit: Tick) -> Result<Tick> {
        let most = u64::try_from(self.max_proof_age.as_micros()).map_err(|_| proof_refused())?;
        match proof_step::time_left(wall.as_micros(), times, most) {
            Left::Refused => Err(proof_refused()),
            Left::Unstated => Ok(proof_limit),
            Left::AtMost(left) => Ok(proof_limit.min(now.saturating_add(Duration::from_micros(left)))),
        }
    }

    async fn jwt_claims(&self, token: &Secret) -> Result<Option<Value>> {
        let Some(header) = jwt::read_header(token.expose())? else { return Ok(None); };
        let endpoint = self.jwks_endpoint.as_ref().ok_or_else(proof_refused)?;
        let response = self.issuer_exchange.exchange(self.issuer_exchange.request(endpoint, HttpMethod::Get)).await?;
        if !oidc_step::http_status_ok(response.status) {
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
        Ok(ProvedAccount { identity, refresh: Some(refresh), entry: None })
    }

    pub(crate) fn configured_policy(&self, account: &AccountIdentity) -> Arc<AccessPolicy> {
        let subject = match account {
            AccountIdentity::Oidc { issuer, sub } =>
                proof_step::grant_subject(issuer.as_bytes(), self.issuer.as_bytes(), sub.as_str()),
            _ => None,
        };
        self.grants.for_subject(subject)
    }

    pub async fn authenticate_password(self: &Arc<Self>, user: &str, password: &str) -> Result<ProvedAccount> {
        let [id, secret] = self.base_fields();
        let (started_at, response) = self.token(fields([
            id, secret,
            ("grant_type", "password"),
            ("scope", "openid"),
            ("username", user),
            ("password", password),
        ]))
        .await?;
        if !oidc_step::http_status_ok(response.status) {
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
        if !oidc_step::client_admitted(
            self.accepted_client_credentials.is_empty(),
            self.accepted_client_credentials.contains(id),
            id == self.client_id.as_str(),
        ) {
            return Err(proof_refused());
        }
        let (started_at, response) = self.token(client_credentials_form(id, secret)).await?;
        if !oidc_step::http_status_ok(response.status) {
            return Err(Anomaly::from_code(crate::errors::FAILED, format!("Client credentials authentication failed for client: {id}"))
            .with_context("status", response.status.into()));
        }
        let grant = self.client_grant(id, secret)?;
        let token = Token::parse(&response.body, started_at, None, &self.memory)?;
        self.authenticate_token(token, grant).await
    }

    /// Keeps the credentials of a client for the renewals of its token.
    fn client_grant(&self, id: &str, secret: &str) -> Result<RefreshGrant> {
        let bytes = oidc_step::client_credentials_bytes(id.len(), secret.len(), std::mem::size_of::<RefreshGrant>())
            .ok_or_else(|| invalid("Client credentials are too large"))?;
        let reservation = self.memory.reserve(bytes)?;
        Ok(RefreshGrant::ClientCredentials { id: id.into(), secret: Secret::new(secret), _reservation: reservation })
    }

    /// Asks the issuer for a device code. The time is that from before the request.
    async fn device_code(&self, endpoint: &IssuerEndpoint) -> Result<(Tick, JsonResponse)> {
        let [id, secret] = self.base_fields();
        let body = fields([id, secret, ("scope", "openid")]);
        let started_at = self.monotonic.now();
        let response = self.post_form(endpoint, body, HttpAuth::None).await?;
        if !oidc_step::http_status_ok(response.status) {
            return Err(Anomaly::from_code(crate::errors::FAILED, format!("Failed to obtain device info from {}", endpoint.0.authority()))
                .with_context("status", response.status.into()));
        }
        Ok((started_at, response))
    }

    pub async fn device(self: &Arc<Self>, user: &str, remote_address: Option<&str>) -> Result<DeviceAuthorization> {
        let endpoint = self.device_endpoint.as_ref().ok_or_else(|| {
            Anomaly::from_code(crate::errors::DEVICE_AUTH_UNSUPPORTED, "OIDC provider does not support device authorization flow - missing device_authorization_endpoint")
        })?;
        let (started_at, response) = self.device_code(endpoint).await?;
        let interval = oidc_step::device_interval_secs(response.body.get("interval").map(Value::as_u64))
            .ok_or_else(|| invalid("OIDC device polling interval is invalid"))?;
        let url = string(&response.body, "verification_uri_complete")?;
        let code = string(&response.body, "device_code")?;
        let expires_at = expires_at(&response.body, started_at)?;
        let bytes = oidc_step::device_memory_bytes(
            url.len(), code.len(), user.len(), remote_address.map_or(0, str::len),
            std::mem::size_of::<DeviceAuthorization>(),
        ).ok_or_else(|| invalid("Device authorization is too large"))?;
        let reservation = self.memory.reserve(bytes)?;
        Ok(DeviceAuthorization {
            provider: Arc::clone(self),
            url: Url::parse(url).map_err(|_| invalid("OIDC verification URL is invalid"))?,
            code: Secret::new(code),
            interval: Duration::from_secs(interval),
            _reservation: reservation,
            expires_at,
            user: user.to_owned(),
            remote_address: remote_address.map(str::to_owned),
        })
    }
}

pub struct DeviceAuthorization {
    provider: Arc<Provider>,
    url: Url,
    code: Secret,
    interval: Duration,
    expires_at: Tick,
    user: String,
    remote_address: Option<String>,
    _reservation: Arc<MemoryReservation>,
}

impl DeviceAuthorization {
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// Polls on the caller's task until authorized, expired, rejected or cancelled. The outcome is the account that was proved,
    /// which the login rules still have to let in.
    pub async fn await_login(self, cancellation: &CancellationToken) -> Result<MethodOutcome> {
        cancellation
            .run_until_cancelled(async {
                let mut interval = self.interval;
                loop {
                    if self.provider.monotonic.now() >= self.expires_at {
                        return Err(Anomaly::from_code(crate::errors::FAILED, "Device authorization has expired"));
                    }
                    let [id, secret] = self.provider.base_fields();
                    let (started_at, response) = self.provider.token(fields([
                        id, secret,
                        ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                        ("device_code", self.code.expose()),
                    ]))
                    .await?;
                    if let Some(outcome) = self.step_device_response(started_at, response, &mut interval).await? {
                        return Ok(outcome);
                    }
                }
            })
            .await
            .ok_or_else(|| Anomaly::from_code(crate::errors::CANCELLED, "Device authorization cancelled"))?
    }

    async fn step_device_response(
        &self,
        started_at: HeldSince,
        response: JsonResponse,
        interval: &mut Duration,
    ) -> Result<Option<MethodOutcome>> {
        let error = response.body.get("error").and_then(Value::as_str);
        match oidc_step::device_step_action(response.status, error == Some("authorization_pending"), error == Some("slow_down")) {
            DeviceStepAction::Authorized => self.authorized(started_at, &response).await.map(Some),
            DeviceStepAction::WaitPending => {
                self.wait_for_poll(*interval).await;
                Ok(None)
            }
            DeviceStepAction::SlowDown => {
                *interval = Duration::from_secs(oidc_step::device_slow_down_interval(interval.as_secs()));
                self.wait_for_poll(*interval).await;
                Ok(None)
            }
            DeviceStepAction::Failed => Err(
                Anomaly::from_code(crate::errors::FAILED, format!("Device authentication failed with status {}", response.status))
                    .with_context("status", response.status.into()),
            ),
        }
    }

    async fn authorized(&self, started_at: HeldSince, response: &JsonResponse) -> Result<MethodOutcome> {
        let token = Token::parse(&response.body, started_at, None, &self.provider.memory)?;
        let account = self.provider.authenticate_token(token, RefreshGrant::Password).await?;
        Ok(MethodOutcome::Proved(Login::new(account, Method::DeviceAuth, Some(&self.user), self.remote_address.as_deref())))
    }

    async fn wait_for_poll(&self, interval: Duration) {
        let clock = &self.provider.monotonic;
        clock.sleep_until(clock.now().saturating_add(interval).min(self.expires_at)).await;
    }
}

type FormField<'a> = (&'static str, &'a str);

/// Each grant supplies its own distinct names once, with values borrowed until encoding.
struct FormFields<'a, const N: usize>([FormField<'a>; N]);

fn fields<'a, const N: usize>(mut pairs: [FormField<'a>; N]) -> FormFields<'a, N> {
    pairs.sort_unstable_by_key(|&(key, _)| key);
    FormFields(pairs)
}

fn client_credentials_form<'a>(id: &'a str, secret: &'a str) -> FormFields<'a, 4> {
    fields([
        ("client_id", id), ("client_secret", secret),
        ("grant_type", "client_credentials"), ("scope", "openid"),
    ])
}

fn form_component(value: &str) -> String {
    let mut buffer = url::form_urlencoded::Serializer::new(String::new());
    buffer.append_key_only(value);
    buffer.finish()
}

fn token_time(body: &Value, field: &str) -> Result<Option<WallTime>> {
    body.get(field)
        .map(|value| value.as_i64().filter(|seconds| oidc_step::token_time_secs_valid(*seconds))
            .and_then(WallTime::from_secs).ok_or_else(proof_refused))
        .transpose()
}

fn proof_refused() -> Anomaly {
    Anomaly::from_code(crate::errors::FAILED, "OIDC token proof was refused")
}

fn string<'a>(body: &'a Value, field: &str) -> Result<&'a str> {
    proof_step::required_text(body.get(field).and_then(Value::as_str))
        .ok_or_else(|| invalid(format!("OIDC response missing required {field}")))
}

fn expires_at(body: &Value, started_at: Tick) -> Result<Tick> {
    let seconds = proof_step::lifetime(body.get("expires_in").and_then(Value::as_u64))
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

impl FormBody {
    fn encode(fields: &[FormField<'_>], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let capacity = fields.iter().try_fold(0usize, |size, (key, value)| {
            oidc_step::form_capacity_step(size, key.len(), value.len())
        }).and_then(oidc_step::form_encoded_capacity).ok_or_else(body_limit)?;
        let reservation = memory.reserve(capacity)?;
        let mut encoder = url::form_urlencoded::Serializer::new(String::with_capacity(capacity));
        for &(key, value) in fields { encoder.append_pair(key, value); }
        Ok(Self {
            bytes: zeroize::Zeroizing::new(encoder.finish().into_bytes()),
            _reservation: reservation,
        })
    }
}

impl AsRef<[u8]> for FormBody {
    fn as_ref(&self) -> &[u8] { self.bytes.as_slice() }
}

fn body_limit() -> Anomaly {
    Anomaly::from_code(crate::errors::RESPONSE_TOO_LARGE, "OIDC exchange exceeds its byte limit")
}

fn json_bytes(value: &Value) -> Result<usize> {
    let header = std::mem::size_of::<Value>();
    match value {
        Value::String(text) => oidc_step::json_storage(header, text.capacity(), 1).ok_or_else(body_limit),
        Value::Array(values) => {
            let storage = oidc_step::json_storage(header, values.capacity(), header).ok_or_else(body_limit)?;
            values.iter().try_fold(storage, |held, child| {
                oidc_step::json_member(held, 0, json_bytes(child)?).ok_or_else(body_limit)
            })
        }
        Value::Object(values) => {
            let storage = oidc_step::json_storage(header, values.len(), header + 96).ok_or_else(body_limit)?;
            values.iter().try_fold(storage, |held, (key, child)| {
                oidc_step::json_member(held, key.capacity(), json_bytes(child)?).ok_or_else(body_limit)
            })
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => Ok(header),
    }
}

#[cfg(test)]
mod issuer_exchange_tests {
    use std::sync::Mutex;

    use serde_json::json;

    use super::*;

    #[test]
    fn form_fields_borrow_until_encoding_and_the_last_body_owner_releases_the_charge() {
        let token = Secret::new("+ é&=");
        let form = fields([("token_type_hint", "access_token"), ("token", token.expose())]);
        let [(_, value), _] = form.0;
        assert!(std::ptr::eq(value, token.expose()));
        let charge = 3 * ("token".len() + value.len() + "token_type_hint".len() + "access_token".len() + 4);
        let short = MemoryBudget::new(charge - 1);
        assert!(FormBody::encode(&form.0, &short).is_err());
        assert_eq!(short.used_bytes(), 0);
        let memory = MemoryBudget::new(charge);
        let bytes = bytes::Bytes::from_owner(FormBody::encode(&form.0, &memory).unwrap());
        assert_eq!(bytes.as_ref(), b"token=%2B+%C3%A9%26%3D&token_type_hint=access_token");
        let retained = bytes.clone();
        drop(bytes);
        assert_eq!(memory.used_bytes(), charge);
        drop(retained);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn renewal_borrows_only_the_client_of_the_active_grant() {
        let provider = open("https://tokens.example/token").await.0.unwrap();
        let mut token = Token::parse(
            &json!({"access_token":"access", "refresh_token":"rotate", "expires_in":30}),
            HeldSince::now(&provider.monotonic), None, &provider.memory,
        ).unwrap();
        let password = RefreshGrant::Password;
        let refresh = password.form(&token, &provider).unwrap();
        let body = FormBody::encode(&refresh.0, &provider.memory).unwrap();
        assert_eq!(body.as_ref(), b"client_id=client&client_secret=configured&grant_type=refresh_token&refresh_token=rotate");
        token.refresh = None;
        assert!(password.form(&token, &provider).is_err());
        let service = provider.client_grant("job", "job secret").unwrap();
        let renewal = service.form(&token, &provider).unwrap();
        let body = FormBody::encode(&renewal.0, &provider.memory).unwrap();
        assert_eq!(body.as_ref(), b"client_id=job&client_secret=job+secret&grant_type=client_credentials&scope=openid");
    }

    #[test]
    fn an_explicit_list_can_exclude_the_configured_client() {
        assert!(oidc_step::client_admitted(true, false, true));
        assert!(!oidc_step::client_admitted(true, false, false));
        assert!(!oidc_step::client_admitted(false, false, true));
        assert!(oidc_step::client_admitted(false, true, false));
    }

    #[test]
    fn an_invalid_poll_interval_is_distinct_from_an_omitted_one() {
        assert_eq!(oidc_step::device_interval_secs(None), Some(5));
        assert_eq!(oidc_step::device_interval_secs(Some(None)), None);
        assert_eq!(oidc_step::device_interval_secs(Some(Some(0))), Some(5));
        assert_eq!(oidc_step::device_interval_secs(Some(Some(u64::MAX))), Some(u64::MAX));
    }

    #[test]
    fn json_reservation_counts_containers_keys_and_nested_values_without_wrapping() {
        let header = std::mem::size_of::<Value>();
        let value = json!({"aud": [true, null]});
        let (key, array) = value.as_object().unwrap().iter().next().unwrap();
        let slots = array.as_array().unwrap().capacity();
        let expected = header + (header + 96) + key.capacity() + header + slots * header + 2 * header;
        assert_eq!(json_bytes(&value).unwrap(), expected);
        assert_eq!(oidc_step::json_storage(1, usize::MAX, 2), None);
        assert_eq!(oidc_step::json_storage(1, usize::MAX, 1), None);
        assert_eq!(oidc_step::json_member(usize::MAX - 2, 1, 1), Some(usize::MAX));
        assert_eq!(oidc_step::json_member(usize::MAX - 2, 1, 2), None);
        assert_eq!(oidc_step::json_member(usize::MAX, 1, 0), None);
    }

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

    #[test]
    fn a_printed_config_counts_the_accepted_clients_and_names_none() {
        let mut config = config();
        config.accepted_client_credentials = ["batch-service".to_owned()].into();
        let printed = format!("{config:?}");
        assert!(printed.contains("accepted_clients: 1"), "{printed}");
        assert!(!printed.contains("batch-service") && !printed.contains("configured"), "{printed}");
    }

    #[test]
    fn proof_age_includes_both_endpoints_without_rounding() {
        let mut config = config();
        for (age, accepted) in [
            (Duration::from_nanos(999_999_999), false),
            (Duration::from_secs(1), true),
            (Duration::new(86_399, 999_999_999), true),
            (Duration::from_secs(86_400), true),
            (Duration::new(86_400, 1), false),
        ] {
            config.max_proof_age = age;
            assert_eq!(Provider::validate_open_config(&config).is_ok(), accepted, "{age:?}");
        }
    }

    #[test]
    fn device_reservation_counts_the_peer_and_rejects_overflow() {
        assert_eq!(oidc_step::device_memory_bytes(2, 3, 5, 7, 11), Some(28));
        assert_eq!(oidc_step::device_memory_bytes(2, 3, 5, 7, usize::MAX - 17), Some(usize::MAX));
        assert_eq!(oidc_step::device_memory_bytes(2, 3, 5, 7, usize::MAX - 16), None);
        assert_eq!(oidc_step::device_memory_bytes(2, 3, 5, usize::MAX, 0), None);
    }

    async fn open(token_endpoint: &'static str) -> (Result<Arc<Provider>>, Vec<(String, bool)>) {
        let http = Arc::new(Recording { token_endpoint, seen: Mutex::new(Vec::new()) });
        let transport = OidcTransport { http: http.clone(), wall: rtdb_effects::system::wall() };
        let provider = Provider::open(config(), MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), Some(transport)).await;
        let seen = http.seen.lock().unwrap().clone();
        (provider, seen)
    }

    #[tokio::test]
    async fn policy_sharing_requires_the_same_issuer_and_exact_subject() {
        use crate::{PolicyGrant, Right, RightSet};

        let http = Arc::new(Recording { token_endpoint: "https://tokens.example/token", seen: Mutex::new(Vec::new()) });
        let transport = OidcTransport { http, wall: rtdb_effects::system::wall() };
        let rights = RightSet::only(Right::Read);
        let mut config = config();
        config.grants.insert("alice".to_owned(), [("*".to_owned(), PolicyGrant::rights(rights))].into());
        let provider = Provider::open(config, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), Some(transport)).await.unwrap();
        let account = |issuer: &str, sub: &str| AccountIdentity::Oidc {
            issuer: issuer.to_owned(), sub: OidcSub::new(sub).unwrap(),
        };
        let issuer = "https://issuer.example";
        let alice = account(issuer, "alice");
        let policy = provider.configured_policy(&alice);
        assert_eq!(policy.rights_on("orders"), rights);
        assert!(Arc::ptr_eq(&policy, &provider.configured_policy(&alice)));
        for other in [account("https://issuer.example/", "alice"), account(issuer, "Alice"), AccountIdentity::root().unwrap()] {
            assert_eq!(provider.configured_policy(&other).rights_on("orders"), RightSet::NONE);
        }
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
