use std::num::NonZeroUsize;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rtdb_outbound::{Destination, EgressPolicy, HostRule, HttpAuth, HttpExchange, HttpMethod, HttpRequest, NonZeroTimeout, TransportSecurity, TrustAnchors};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_effects::{Monotonic, Tick};
use rtdb_value::error::{Anomaly, Result};
use serde_json::Value;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::{
    AccessPolicy, AccountIdentity, Authority, Grants, MethodRule,
    OidcSub, Principal, Secret,
};

#[derive(Clone, Debug)]
pub struct OidcConfig {
    pub issuer_url: Url,
    pub issuer_anchors: TrustAnchors,
    pub endpoint_hosts: Vec<String>,
    pub audience: Option<String>,
    pub client_id: String,
    pub client_secret: Secret,
    pub rules: Vec<MethodRule>,
    /// Grants indexed by the exact UserInfo subject of this configured issuer.
    pub grants: Grants,
}

impl OidcConfig {
    /// The issuer and explicitly configured endpoint hosts share a pinned HTTPS scope.
    pub fn egress(&self) -> EgressPolicy {
        let issuer = self.issuer_url.host_str().into_iter()
            .map(|host| host.trim_start_matches('[').trim_end_matches(']'));
        EgressPolicy {
            allowed_hosts: issuer.chain(self.endpoint_hosts.iter().map(String::as_str))
                .map(|host| HostRule::Exact(host.to_owned())).collect(),
            allow_private: true,
            ..EgressPolicy::default()
        }
    }
}

const MAXIMUM_RESPONSE_BYTES: NonZeroUsize = NonZeroUsize::new(4 << 20).unwrap();

struct JsonResponse {
    status: u16,
    body: Value,
    _reservation: Arc<MemoryReservation>,
}

impl JsonResponse {
    async fn exchange(http: &dyn HttpExchange, memory: &Arc<MemoryBudget>, request: HttpRequest) -> Result<Self> {
        let response = http.execute(request).await?;
        if response.body.len() > MAXIMUM_RESPONSE_BYTES.get() { return Err(body_limit()); }
        let body = serde_json::from_slice(&response.body)
            .map_err(|_| Anomaly::from_code(crate::errors::INVALID_RESPONSE, "OIDC endpoint returned invalid JSON"))?;
        let reservation = memory.reserve(json_bytes(&body)?)?;
        Ok(Self { status: response.status, body, _reservation: reservation })
    }
}

fn request(destination: Destination, security: TransportSecurity, method: HttpMethod) -> HttpRequest {
    HttpRequest {
        destination, security, method, headers: Vec::new(), body: Vec::new().into(), auth: HttpAuth::None,
        timeout: NonZeroTimeout::from_secs(30).expect("positive OIDC deadline"),
        maximum_response_bytes: MAXIMUM_RESPONSE_BYTES,
    }
}

pub(crate) struct Provider {
    issuer: Url,
    audience: String,
    token_endpoint: Destination,
    userinfo_endpoint: Destination,
    device_endpoint: Option<Destination>,
    client_id: String,
    client_secret: Secret,
    pub rules: Vec<MethodRule>,
    grants: Grants,
    monotonic: Arc<dyn Monotonic>,
    http: Arc<dyn HttpExchange>,
    security: TransportSecurity,
    memory: Arc<MemoryBudget>,
}

struct Token {
    access: Secret,
    refresh: Option<Secret>,
    expires_at: Tick,
    _reservation: Arc<MemoryReservation>,
}

impl Token {
    fn parse(body: &Value, started_at: Tick, old_refresh: Option<&Secret>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let expires_at = expires_at(body, started_at)?;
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
            _reservation: reservation,
        })
    }

    fn expired(&self, now: Tick) -> bool {
        now >= self.expires_at
    }
}

enum RefreshGrant {
    Password,
    ClientCredentials { id: String, secret: Secret, _reservation: Arc<MemoryReservation> },
}

pub(crate) struct Credentials {
    provider: Arc<Provider>,
    grant: RefreshGrant,
    token: Mutex<Token>,
}

impl Credentials {
    pub async fn revalidate(&self, subject: &str) -> Result<()> {
        let mut token = self.token.lock().await;
        if !token.expired(self.provider.monotonic.now()) {
            return Ok(());
        }
        let fields = match &self.grant {
            RefreshGrant::Password => fields([
                ("grant_type", "refresh_token"),
                ("refresh_token", token.refresh.as_ref().map_or("", Secret::expose)),
            ]),
            RefreshGrant::ClientCredentials { id, secret, .. } => fields([
                ("grant_type", "client_credentials"),
                ("scope", "openid"),
                ("client_id", id.as_str()),
                ("client_secret", secret.expose()),
            ]),
        };
        let (started_at, response) = self.provider.token(fields).await.map_err(|_| refresh_failed(None))?;
        if response.status != 200 {
            return Err(refresh_failed(Some(response.status)));
        }
        let old_refresh = match &self.grant {
            RefreshGrant::Password => token.refresh.as_ref(),
            RefreshGrant::ClientCredentials { .. } => None,
        };
        let next = Token::parse(&response.body, started_at, old_refresh, &self.provider.memory)
            .map_err(|_| refresh_failed(Some(response.status)))?;
        let userinfo = self.provider.userinfo(&next).await.map_err(|_| refresh_failed(None))?;
        if userinfo.status != 200
            || string(&userinfo.body, "sub").ok() != Some(subject)
            || !self.provider.audience_matches(&userinfo.body)
        {
            return Err(refresh_failed(Some(userinfo.status)));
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
        http: Option<Arc<dyn HttpExchange>>,
    ) -> Result<Arc<Self>> {
        let policy = config.egress();
        let audience = config.audience.filter(|audience| !audience.trim().is_empty())
            .ok_or_else(|| Anomaly::from_code(crate::errors::OIDC_CONFIGURATION, "OIDC requires an audience"))?;
        let http = http.ok_or_else(|| Anomaly::from_code(crate::errors::HTTP, "OIDC requires an external HTTP exchange"))?;
        let admit = |url: &str| -> Result<Destination> {
            policy.admit_url(url).map_err(|_| discovery_failed("OIDC endpoint is outside its HTTPS egress grant"))
        };
        admit(config.issuer_url.as_str())?;
        if config.issuer_url.query().is_some() || config.issuer_url.fragment().is_some() {
            return Err(discovery_failed("OIDC issuer must be an HTTPS URL without a query or fragment"));
        }
        let discovery_url = format!("{}/.well-known/openid-configuration", config.issuer_url.as_str().trim_end_matches('/'));
        let security = TransportSecurity::VerifiedTls {
            anchors: config.issuer_anchors, server_name: None, client_identity: None,
        };
        let discovery = request(admit(&discovery_url)?, security.clone(), HttpMethod::Get);
        let response = JsonResponse::exchange(http.as_ref(), &memory, discovery).await
            .map_err(|_| discovery_failed("Error fetching OIDC configuration"))?;
        if response.status != 200 {
            return Err(discovery_failed("Failed to discover OIDC configuration")
                .with_context("status", response.status.into()));
        }
        let endpoint = |name: &str| -> Result<Destination> {
            let url = response.body.get(name).and_then(Value::as_str).ok_or_else(|| {
                discovery_failed(format!("OIDC configuration missing required {name}"))
            })?;
            admit(url)
        };
        let device_endpoint = response.body.get("device_authorization_endpoint")
            .map(|_| endpoint("device_authorization_endpoint"))
            .transpose()?;
        if response.body.get("jwks_uri").is_some() { endpoint("jwks_uri")?; }
        let token_endpoint = endpoint("token_endpoint")?;
        let userinfo_endpoint = endpoint("userinfo_endpoint")?;
        Ok(Arc::new(Self {
            issuer: config.issuer_url,
            audience,
            token_endpoint,
            userinfo_endpoint,
            device_endpoint,
            client_id: config.client_id,
            client_secret: config.client_secret,
            rules: config.rules,
            grants: config.grants,
            monotonic,
            http,
            security,
            memory,
        }))
    }

    fn audience_matches(&self, body: &Value) -> bool {
        let expected = &self.audience;
        match body.get("aud") {
            Some(Value::String(actual)) => actual == expected,
            Some(Value::Array(items)) => items.iter().any(|item| item.as_str() == Some(expected.as_str())),
            _ => false,
        }
    }

    fn base_fields(&self) -> BTreeMap<String, Secret> {
        fields([("client_id", self.client_id.as_str()), ("client_secret", self.client_secret.expose())])
    }

    async fn token(&self, fields: BTreeMap<String, Secret>) -> Result<(Tick, JsonResponse)> {
        let mut body = self.base_fields();
        body.extend(fields);
        let started_at = self.monotonic.now();
        let response = self.post_form(&self.token_endpoint, body).await?;
        Ok((started_at, response))
    }

    async fn userinfo(&self, token: &Token) -> Result<JsonResponse> {
        self.require_live(token)?;
        let mut request = request(self.userinfo_endpoint.clone(), self.security.clone(), HttpMethod::Get);
        request.auth = HttpAuth::Bearer(zeroize::Zeroizing::new(token.access.expose().to_owned()));
        let response = JsonResponse::exchange(self.http.as_ref(), &self.memory, request).await?;
        self.require_live(token)?;
        Ok(response)
    }

    fn require_live(&self, token: &Token) -> Result<()> {
        if token.expired(self.monotonic.now()) {
            return Err(Anomaly::from_code(crate::errors::FAILED, "OIDC access token has expired"));
        }
        Ok(())
    }

    async fn post_form(&self, destination: &Destination, fields: BTreeMap<String, Secret>) -> Result<JsonResponse> {
        let capacity = fields.iter().try_fold(0usize, |size, (key, value)| {
            size.checked_add(key.len())?.checked_add(value.expose().len())?.checked_add(2)
        }).and_then(|size| size.checked_mul(3)).ok_or_else(body_limit)?;
        let reservation = self.memory.reserve(capacity)?;
        let bytes = {
            let mut encoder = url::form_urlencoded::Serializer::new(String::with_capacity(capacity));
            for (key, value) in &fields { encoder.append_pair(key, value.expose()); }
            zeroize::Zeroizing::new(encoder.finish().into_bytes())
        };
        let mut request = request(destination.clone(), self.security.clone(), HttpMethod::Post);
        request.headers.push(("content-type".into(), "application/x-www-form-urlencoded".into()));
        request.body = bytes::Bytes::from_owner(FormBody {
            bytes, _reservation: reservation,
        });
        JsonResponse::exchange(self.http.as_ref(), &self.memory, request).await
    }

    /// The UserInfo account of `token` and its refreshable credentials.
    /// RTDB reads only the UserInfo `sub` and `aud` claims.
    async fn authenticate_token(self: &Arc<Self>, token: Token, grant: RefreshGrant) -> Result<(AccountIdentity, Credentials)> {
        let response = self.userinfo(&token).await?;
        if response.status != 200 {
            return Err(Anomaly::from_code(crate::errors::FAILED, format!("Failed to obtain user info from {}", self.userinfo_endpoint.authority()))
            .with_context("status", response.status.into()));
        }
        if !self.audience_matches(&response.body) {
            return Err(Anomaly::from_code(crate::errors::FAILED, "OIDC userinfo audience does not match configuration"));
        }
        let user = string(&response.body, "sub")?;
        let account = AccountIdentity::Oidc { issuer: self.issuer.clone(), sub: OidcSub::new(user)? };
        let credentials = Credentials { provider: Arc::clone(self), grant, token: Mutex::new(token) };
        Ok((account, credentials))
    }

    /// The configured principal of an authenticated OIDC account.
    fn admit(&self, account: AccountIdentity, credentials: Credentials) -> Result<Arc<Principal>> {
        let policy = self.configured_policy(&account);
        Principal::admit(
            Authority::Configured { account, policy, proof: crate::AccountProof::Proved, refresh: Some(credentials) },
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
        let (account, credentials) = self.authenticate_token(token, grant).await?;
        self.admit(account, credentials)
    }

    pub async fn authenticate_password(self: &Arc<Self>, user: &str, password: &str) -> Result<(AccountIdentity, Credentials)> {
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

    pub async fn password(self: &Arc<Self>, user: &str, password: &str) -> Result<Arc<Principal>> {
        let (account, credentials) = self.authenticate_password(user, password).await?;
        self.admit(account, credentials)
    }

    pub async fn authenticate_client_credentials(
        self: &Arc<Self>,
        id: &str,
        secret: &str,
    ) -> Result<(AccountIdentity, Credentials)> {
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

    pub async fn client_credentials(self: &Arc<Self>, id: &str, secret: &str) -> Result<Arc<Principal>> {
        let (account, credentials) = self.authenticate_client_credentials(id, secret).await?;
        self.admit(account, credentials)
    }

    pub async fn device(self: &Arc<Self>) -> Result<DeviceAuthorization> {
        let endpoint = self.device_endpoint.as_ref().ok_or_else(|| {
            Anomaly::from_code(crate::errors::DEVICE_AUTH_UNSUPPORTED, "OIDC provider does not support device authorization flow - missing device_authorization_endpoint")
        })?;
        let mut body = self.base_fields();
        body.insert("scope".into(), Secret::new("openid"));
        let started_at = self.monotonic.now();
        let response = self.post_form(endpoint, body).await?;
        if response.status != 200 {
            return Err(Anomaly::from_code(crate::errors::FAILED, format!("Failed to obtain device info from {}", endpoint.authority()))
                .with_context("status", response.status.into()));
        }
        let interval = response.body.get("interval").and_then(Value::as_u64)
            .ok_or_else(|| invalid("OIDC device response has no polling interval"))?;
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
            interval: Duration::from_secs(interval),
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
                            self.provider.monotonic.sleep(self.interval).await;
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
}

fn fields<const N: usize>(pairs: [(&str, &str); N]) -> BTreeMap<String, Secret> {
    pairs.into_iter().map(|(key, value)| (key.into(), Secret::new(value))).collect()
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

fn discovery_failed(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::OIDC_DISCOVERY, message)
}

fn refresh_failed(status: Option<u16>) -> Anomaly {
    let error = Anomaly::from_code(crate::errors::REFRESH_FAILED, "Failed to refresh OIDC session");
    match status {
        Some(status) => error.with_context("status", status.into()),
        None => error,
    }
}

fn invalid(message: impl Into<String>) -> Anomaly {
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
