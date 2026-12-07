use std::sync::Arc;
use base64::Engine;
use rtdb_auth::{AccountIdentity, Authenticator, CAPABILITY_CHAIN_HEADER, MAX_CAPABILITY_CHAIN_HEADER_BYTES, Method, MethodOutcome, Principal};
use rtdb_auth::SessionIdentity;
use rtdb_value::error::{Anomaly, AnomalyCategory};
use subtle::ConstantTimeEq;
use tonic::{Request, Status};
use uuid::Uuid;
use zeroize::Zeroizing;
use rtdb_session::{connection::{Caller, CallerOwner, ClientSessionKeys}};
use crate::protocol::XTDB_BASE64;

pub(crate) const COOKIE: &str = "arrow_flight_session_id";

pub(crate) fn capability_chain(metadata: &tonic::metadata::MetadataMap) -> Result<Option<&[u8]>, Status> {
    let mut values = metadata.get_all(CAPABILITY_CHAIN_HEADER).iter();
    let Some(value) = values.next() else { return Ok(None); };
    if values.next().is_some() { return Err(unauthenticated("more than one capability chain header")); }
    let bytes = value.as_encoded_bytes();
    if bytes.len() > MAX_CAPABILITY_CHAIN_HEADER_BYTES {
        return Err(unauthenticated("capability chain header exceeds 7168 bytes"));
    }
    Ok(Some(bytes))
}

fn decode_pair(encoded: &str, scheme: &str) -> Result<(Zeroizing<String>, Zeroizing<String>), Status> {
    let malformed = || unauthenticated(format!("malformed {scheme} credentials"));
    let bytes = Zeroizing::new(XTDB_BASE64.decode(encoded).map_err(|_| malformed())?);
    let decoded = std::str::from_utf8(&bytes).map_err(|_| malformed())?;
    let (user, secret) = decoded.split_once(':').filter(|(user, _)| !user.is_empty()).ok_or_else(malformed)?;
    Ok((Zeroizing::new(user.into()), Zeroizing::new(secret.into())))
}

pub(crate) enum Credentials<'a> { None, Basic { raw: &'a str, user: Zeroizing<String>, secret: Zeroizing<String> }, Client { raw: &'a str, id: Zeroizing<String>, secret: Zeroizing<String> }, Bearer(&'a str) }
impl<'a> Credentials<'a> {
    pub fn parse<T>(request: &'a Request<T>) -> Result<Self, Status> {
        let mut values = request.metadata().get_all("authorization").iter();
        let Some(value) = values.next() else { return Ok(Self::None); };
        if values.next().is_some() { return Err(unauthenticated("more than one authorization header")); }
        let raw = value.to_str().map_err(|_| unauthenticated("invalid authorization header"))?;
        let trimmed = raw.trim();
        let (scheme, encoded) = match trimmed.split_once(' ') {
            Some((scheme, value)) => (scheme, value.trim()),
            None => (trimmed, ""),
        };
        if scheme.eq_ignore_ascii_case("basic") {
            let (user, secret) = decode_pair(encoded, "Basic")?;
            return Ok(Self::Basic { raw, user, secret });
        }
        if scheme.eq_ignore_ascii_case("client") {
            let (id, secret) = decode_pair(encoded, "Client")?;
            return Ok(Self::Client { raw, id, secret });
        }
        if scheme.eq_ignore_ascii_case("bearer") && !encoded.is_empty() {
            return Ok(Self::Bearer(encoded));
        }
        Err(unauthenticated("unsupported authorization scheme"))
    }
    pub fn raw(&self) -> Option<&str> { match self { Self::Basic { raw, .. } | Self::Client { raw, .. } => Some(raw), _ => None } }
    pub fn bearer(&self) -> Option<&str> { if let Self::Bearer(id) = self { Some(id) } else { None } }
}
pub(crate) fn cookie<T>(request: &Request<T>) -> Option<&str> {
    request.metadata().get_all("cookie").iter().filter_map(|value| value.to_str().ok()).flat_map(|value| value.split(';')).filter_map(|part| part.trim().split_once('=')).find_map(|(name, value)| (name == COOKIE && !value.is_empty()).then_some(value))
}
pub(crate) fn equal(left: &[u8], right: &[u8]) -> bool { bool::from(left.ct_eq(right)) }
pub(crate) struct Authentication {
    authenticator: Arc<Authenticator>,
    pub keys: ClientSessionKeys,
}
impl Authentication {
    pub fn new(authenticator: Arc<Authenticator>) -> Self {
        Self { authenticator, keys: ClientSessionKeys::default() }
    }

    #[cfg(feature = "multi")]
    pub fn subscription_principal(
        &self, raw: &[u8], certificate: Option<[u8; 32]>, now: rtdb_value::timestamp::Timestamp,
    ) -> rtdb_value::error::Result<Arc<Principal>> {
        self.authenticator.authenticate_capability_chain(raw, certificate, now)
    }

    pub fn authenticate_capability_chain(
        &self, raw: &[u8], certificate: Option<[u8; 32]>, now: rtdb_value::timestamp::Timestamp,
    ) -> Result<Arc<Caller<Principal>>, Status> {
        let principal = self.authenticator.authenticate_capability_chain(raw, certificate, now).map_err(auth_error)?;
        Ok(Arc::new(Caller { owner: CallerOwner::Authenticated(Uuid::new_v4()), principal, mac: None, verified_credential: true }))
    }
    fn trust(&self, user: Option<&str>, peer: Option<&str>) -> Result<Arc<Principal>, Status> {
        let account = match self.authenticator.trust_outcome(user, peer).map_err(auth_error)? {
            MethodOutcome::Named(name) => AccountIdentity::Local(name),
            MethodOutcome::Proved(account) => account,
            MethodOutcome::NoRule => return Err(unauthenticated("authentication required")),
        };
        self.authenticator.configured(account).map_err(auth_error)
    }

    pub async fn authenticate(&self, credentials: &Credentials<'_>, peer: Option<&str>) -> Result<Arc<Caller<Principal>>, Status> {
        let (principal, verified_credential) = match credentials {
            Credentials::None => (self.trust(None, peer)?, false),
            Credentials::Bearer(_) => return Err(unauthenticated("unknown session")),
            Credentials::Basic { user, secret, .. } => match self.authenticator.method_for(Some(user), peer) {
                Some(Method::Trust) => (self.trust(Some(user), peer)?, false),
                Some(Method::Password) => (self.authenticator.verify_password(user, secret).await.map_err(auth_error)?, true),
                Some(Method::ClientCredentials) => return Err(unauthenticated("send client credentials as `authorization: Client <base64(client-id:client-secret)>`")),
                Some(Method::DeviceAuth) => return Err(Status::unimplemented("device authorisation isn't supported over Flight SQL")),
                None => return Err(unauthenticated(format!("no authentication record found for user: {}", user.as_str()))),
            },
            Credentials::Client { id, secret, .. } => {
                let principal = self.authenticator.verify_client_credentials(id, secret).await.map_err(auth_error)?;
                if self.authenticator.method_for(principal.user(), peer) != Some(Method::ClientCredentials) { return Err(unauthenticated(format!("Client credentials authentication failed for client: {}", id.as_str()))); } (principal, true)
            }
        };
        let owner = if matches!(credentials, Credentials::None) { CallerOwner::Anonymous } else { CallerOwner::Authenticated(Uuid::new_v4()) };
        Ok(Arc::new(Caller { owner, principal, mac: credentials.raw().map(|raw| self.keys.credential_mac(raw)), verified_credential }))
    }

    pub fn authenticate_resumed(&self, user: Option<&str>, peer: Option<&str>) -> Result<Arc<Caller<Principal>>, Status> {
        let (principal, owner) = match user {
            None => {
                (self.trust(None, peer)?, CallerOwner::Anonymous)
            }
            Some(user) => {
                if !matches!(self.authenticator.method_for(Some(user), peer), Some(Method::Trust | Method::Password)) {
                    return Err(unauthenticated(format!("no resumable authentication record found for user: {user}")));
                }
                (self.authenticator.authenticate_trusted(user).map_err(auth_error)?, CallerOwner::Authenticated(Uuid::new_v4()))
            }
        };
        Ok(Arc::new(Caller { owner, principal, mac: None, verified_credential: false }))
    }
}
pub(crate) fn auth_error(error: Anomaly) -> Status { match error.category { AnomalyCategory::Fault => Status::internal("authentication failed"), AnomalyCategory::Unsupported => Status::unimplemented(error.message.unwrap_or_default()), _ => unauthenticated(error.message.unwrap_or_else(|| "authentication failed".into())) } }
pub(crate) fn unauthenticated(message: impl Into<String>) -> Status { Status::unauthenticated(message) }

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::STANDARD;

    #[test]
    fn a_capability_chain_header_is_single_and_bounded() {
        let mut metadata = tonic::metadata::MetadataMap::new();
        assert_eq!(capability_chain(&metadata).unwrap(), None);
        let largest = "a".repeat(MAX_CAPABILITY_CHAIN_HEADER_BYTES);
        metadata.insert(CAPABILITY_CHAIN_HEADER, largest.parse().unwrap());
        assert_eq!(capability_chain(&metadata).unwrap(), Some(largest.as_bytes()));
        metadata.append(CAPABILITY_CHAIN_HEADER, "{}".parse().unwrap());
        assert!(capability_chain(&metadata).is_err());
        let oversized = "a".repeat(MAX_CAPABILITY_CHAIN_HEADER_BYTES + 1);
        metadata.remove(CAPABILITY_CHAIN_HEADER);
        metadata.insert(CAPABILITY_CHAIN_HEADER, oversized.parse().unwrap());
        assert!(capability_chain(&metadata).is_err());
    }

    #[tokio::test]
    async fn label_scope_survives_flight_credential_authentication() {
        use rtdb_auth::{AuthConfig, HttpRequest, HttpResponse, HttpTransport, MethodRule, OidcConfig, Secret};
        use rtdb_budget::memory::MemoryBudget;
        use serde_json::json;

        struct Issuer(Arc<MemoryBudget>);

        #[async_trait::async_trait]
        impl HttpTransport for Issuer {
            async fn request(&self, request: HttpRequest) -> rtdb_value::error::Result<HttpResponse> {
                let body = match request {
                    HttpRequest::Get { bearer: None, .. } => json!({
                        "token_endpoint": "https://issuer.example/token",
                        "userinfo_endpoint": "https://issuer.example/userinfo",
                    }),
                    HttpRequest::Form { .. } => json!({"access_token":"token", "expires_in":60}),
                    HttpRequest::Get { bearer: Some(_), .. } => {
                        let database_id = [1; 16];
                        json!({ "sub":"client", "rtdb_label_scope": {
                            "database":"main", "database_id":database_id, "read":[[1]], "write":[],
                        } })
                    }
                };
                HttpResponse::new(200, body, &self.0)
            }
        }

        let memory = MemoryBudget::new(8 << 20);
        let authenticator = Authenticator::open(AuthConfig::OpenIdConnect(OidcConfig {
            issuer_url: "https://issuer.example".parse().unwrap(),
            issuer_ca_pem: None,
            client_id: "rtdb".into(),
            client_secret: Secret::new("configured"),
            rules: vec![MethodRule::any(Method::ClientCredentials)],
            workload_grants: None,
        }), memory.clone(), Arc::new(rtdb_auth::SystemClock), Arc::new(Issuer(memory))).await.unwrap();
        let mut request = Request::new(());
        request.metadata_mut().insert("authorization", "Client Y2xpZW50OnNlY3JldA==".parse().unwrap());
        let credentials = Credentials::parse(&request).unwrap();
        let caller = Authentication::new(authenticator).authenticate(&credentials, None).await.unwrap();
        assert!(caller.principal.label_scope().is_some());
        assert!(caller.principal.authorize_database("main", rtdb_auth::DatabaseAccess::Read).is_err());
    }

    #[tokio::test]
    async fn trusted_login_has_no_verified_custody_credential() {
        use rtdb_auth::{AuthConfig, NativeHttp, Secret};
        use rtdb_budget::memory::MemoryBudget;
        use std::time::Duration;

        let memory = MemoryBudget::new(1 << 20);
        let mut request = Request::new(());
        request.metadata_mut().insert("authorization", "Basic eHRkYjpzZWNyZXQ=".parse().unwrap());
        let credentials = Credentials::parse(&request).unwrap();
        for password in [None, Some(Secret::new("secret"))] {
            let verified = password.is_some();
            let http = Arc::new(NativeHttp::new(memory.clone(), Duration::from_secs(1), 1024).unwrap());
            let auth = Authenticator::open(AuthConfig::SingleRootUser { password }, memory.clone(), Arc::new(rtdb_auth::SystemClock), http).await.unwrap();
            let caller = Authentication::new(auth).authenticate(&credentials, None).await.unwrap();
            assert_eq!(caller.principal.user_id(), Some("xtdb"));
            assert_eq!(caller.verified_credential, verified);
        }
    }

    #[test]
    fn absent_authentication_messages_follow_category_specific_policy() {
        for (category, code, absent, present) in [(AnomalyCategory::Fault, tonic::Code::Internal, "authentication failed", "authentication failed"), (AnomalyCategory::Unsupported, tonic::Code::Unimplemented, "", ""), (AnomalyCategory::Forbidden, tonic::Code::Unauthenticated, "authentication failed", "")] {
            let status = auth_error(Anomaly::new_nullable(category, "test/auth", None));
            assert_eq!(status.code(), code); assert_eq!(status.message(), absent);
            assert_eq!(auth_error(Anomaly::new(category, "test/auth", "")).message(), present);
        }
        let response = auth_error(Anomaly::new_nullable(AnomalyCategory::Unsupported, "test/auth", None)).into_http::<()>();
        assert!(!response.headers().contains_key("grpc-message"));
    }
    #[test]
    fn verifiable_credentials_preserve_raw_header_and_empty_secret() {
        let mut request = Request::new(()); request.metadata_mut().insert("authorization", "  bAsIc dXNlcjo=  ".parse().unwrap());
        let Credentials::Basic { raw, user, secret } = Credentials::parse(&request).unwrap() else { panic!("basic credentials"); };
        assert_eq!(raw, "  bAsIc dXNlcjo=  "); assert_eq!(&*user, "user"); assert!(secret.is_empty());
        request.metadata_mut().insert("authorization", "Client aWQ6c2VjcmV0OnRhaWw".parse().unwrap());
        let Credentials::Client { id, secret, .. } = Credentials::parse(&request).unwrap() else { panic!("client credentials"); };
        assert_eq!(&*id, "id"); assert_eq!(&*secret, "secret:tail");
    }
    #[test]
    fn duplicate_auth_headers_and_empty_id_are_rejected() {
        let mut request = Request::new(()); request.metadata_mut().append("authorization", "Basic Og==".parse().unwrap());
        let err = Credentials::parse(&request).err().unwrap();
        assert_eq!((err.code(), err.message()), (tonic::Code::Unauthenticated, "malformed Basic credentials"));
        request.metadata_mut().append("authorization", "Bearer token".parse().unwrap());
        let err = Credentials::parse(&request).err().unwrap();
        assert_eq!((err.code(), err.message()), (tonic::Code::Unauthenticated, "more than one authorization header"));
    }

    #[test]
    fn authorization_parsing_matches_xtdb_whitespace_and_error_messages() {
        let mut request = Request::new(());
        request.metadata_mut().insert("authorization", "Basic   dXNlcjpwdw".parse().unwrap());
        let Credentials::Basic { user, secret, .. } = Credentials::parse(&request).ok().unwrap() else { panic!("basic") };
        assert_eq!((user.as_str(), secret.as_str()), ("user", "pw"));
        request.metadata_mut().insert("authorization", "Bearer   tok-1".parse().unwrap());
        let Credentials::Bearer(token) = Credentials::parse(&request).ok().unwrap() else { panic!("bearer") };
        assert_eq!(token, "tok-1");
        let parse_err = |header: &str| -> Status {
            let mut request = Request::new(());
            request.metadata_mut().insert("authorization", header.parse().unwrap());
            Credentials::parse(&request).err().unwrap()
        };
        for (header, expected) in [
            ("Basic", "malformed Basic credentials"),
            ("Basic !!!", "malformed Basic credentials"),
            ("Client", "malformed Client credentials"),
            ("Client bm9jb2xvbg==", "malformed Client credentials"),
            ("Bearer", "unsupported authorization scheme"),
            ("Bearer   ", "unsupported authorization scheme"),
            ("Digest abc", "unsupported authorization scheme"),
        ] {
            let err = parse_err(header);
            assert_eq!((err.code(), err.message()), (tonic::Code::Unauthenticated, expected), "{header}");
        }
    }

    #[tokio::test]
    async fn authentication_rejection_messages_match_xtdb_authn() {
        use rtdb_auth::{AuthConfig, HttpRequest, HttpResponse, HttpTransport, MethodRule, OidcConfig, Secret};
        use rtdb_budget::memory::MemoryBudget;
        use serde_json::json;

        struct Issuer(Arc<MemoryBudget>);
        #[async_trait::async_trait]
        impl HttpTransport for Issuer {
            async fn request(&self, request: HttpRequest) -> rtdb_value::error::Result<HttpResponse> {
                let body = match request {
                    HttpRequest::Get { bearer: None, .. } => json!({
                        "token_endpoint": "https://issuer.example/token",
                        "userinfo_endpoint": "https://issuer.example/userinfo",
                    }),
                    HttpRequest::Form { .. } => json!({"access_token": "token", "expires_in": 60}),
                    HttpRequest::Get { bearer: Some(_), .. } => json!({"sub": "client"}),
                };
                HttpResponse::new(200, body, &self.0)
            }
        }

        let memory = MemoryBudget::new(8 << 20);
        let authenticator = Authenticator::open(AuthConfig::OpenIdConnect(OidcConfig {
            issuer_url: "https://issuer.example".parse().unwrap(),
            issuer_ca_pem: None,
            client_id: "rtdb".into(),
            client_secret: Secret::new("configured"),
            rules: vec![
                MethodRule { method: Method::ClientCredentials, user: Some("svc".into()), remote_address: None },
                MethodRule { method: Method::DeviceAuth, user: Some("dev".into()), remote_address: None },
                MethodRule { method: Method::Password, user: Some("client".into()), remote_address: None },
            ],
            workload_grants: None,
        }), memory.clone(), Arc::new(rtdb_auth::SystemClock), Arc::new(Issuer(memory))).await.unwrap();
        let auth = Authentication::new(authenticator);

        let err = auth.authenticate(&Credentials::None, None).await.err().unwrap();
        assert_eq!((err.code(), err.message()), (tonic::Code::Unauthenticated, "authentication required"));

        let basic = |user: &str| Credentials::Basic { raw: "", user: Zeroizing::new(user.into()), secret: Zeroizing::new("pw".into()) };
        let err = auth.authenticate(&basic("svc"), None).await.err().unwrap();
        assert_eq!((err.code(), err.message()), (tonic::Code::Unauthenticated, "send client credentials as `authorization: Client <base64(client-id:client-secret)>`"));
        let err = auth.authenticate(&basic("dev"), None).await.err().unwrap();
        assert_eq!((err.code(), err.message()), (tonic::Code::Unimplemented, "device authorisation isn't supported over Flight SQL"));
        let err = auth.authenticate(&basic("ghost"), None).await.err().unwrap();
        assert_eq!((err.code(), err.message()), (tonic::Code::Unauthenticated, "no authentication record found for user: ghost"));

        let client = Credentials::Client { raw: "", id: Zeroizing::new("client".into()), secret: Zeroizing::new("secret".into()) };
        let err = auth.authenticate(&client, None).await.err().unwrap();
        assert_eq!((err.code(), err.message()), (tonic::Code::Unauthenticated, "Client credentials authentication failed for client: client"));
    }

    #[test]
    fn credential_parsing_trims_scheme_separator_and_matches_xtdb_errors() {
        let mut request = Request::new(());
        request.metadata_mut().insert("authorization", "  bAsIc   dXNlcjpwYXNz  ".parse().unwrap());
        let Credentials::Basic { raw, user, secret } = Credentials::parse(&request).unwrap() else { panic!("basic credentials"); };
        assert_eq!((raw, user.as_str(), secret.as_str()), ("  bAsIc   dXNlcjpwYXNz  ", "user", "pass"));

        request.metadata_mut().insert("authorization", "  Bearer   sess-1  ".parse().unwrap());
        assert_eq!(Credentials::parse(&request).unwrap().bearer(), Some("sess-1"));

        for (header, expected) in [
            ("Basic", "malformed Basic credentials"),
            ("Basic   ", "malformed Basic credentials"),
            ("Basic not-base64", "malformed Basic credentials"),
            ("Basic /w==", "malformed Basic credentials"),
            ("Basic bm9jb2xvbg==", "malformed Basic credentials"),
            ("Basic Og==", "malformed Basic credentials"),
            ("Client", "malformed Client credentials"),
            ("Client Og==", "malformed Client credentials"),
            ("Bearer", "unsupported authorization scheme"),
            ("Bearer   ", "unsupported authorization scheme"),
            ("Digest abc", "unsupported authorization scheme"),
            ("", "unsupported authorization scheme"),
        ] {
            request.metadata_mut().insert("authorization", header.parse().unwrap());
            let error = Credentials::parse(&request).err().unwrap();
            assert_eq!((error.code(), error.message()), (tonic::Code::Unauthenticated, expected), "{header:?}");
        }
    }

    #[tokio::test]
    async fn authentication_rejections_match_xtdb_messages() {
        use rtdb_auth::{AuthConfig, HttpRequest, HttpResponse, HttpTransport, MethodRule, OidcConfig, Secret};
        use rtdb_budget::memory::MemoryBudget;
        use serde_json::json;

        struct Issuer(Arc<MemoryBudget>);

        #[async_trait::async_trait]
        impl HttpTransport for Issuer {
            async fn request(&self, request: HttpRequest) -> rtdb_value::error::Result<HttpResponse> {
                let body = match request {
                    HttpRequest::Get { bearer: None, .. } => json!({
                        "token_endpoint": "https://issuer.example/token",
                        "userinfo_endpoint": "https://issuer.example/userinfo",
                    }),
                    HttpRequest::Form { .. } => json!({"access_token": "token", "expires_in": 60}),
                    HttpRequest::Get { bearer: Some(_), .. } => json!({"sub": "alice"}),
                };
                HttpResponse::new(200, body, &self.0)
            }
        }

        let memory = MemoryBudget::new(8 << 20);
        let oidc = |rules: Vec<MethodRule>| {
            let memory = Arc::clone(&memory);
            async move {
                let authenticator = Authenticator::open(AuthConfig::OpenIdConnect(OidcConfig {
                    issuer_url: "https://issuer.example".parse().unwrap(),
                    issuer_ca_pem: None,
                    client_id: "rtdb".into(),
                    client_secret: Secret::new("configured"),
                    rules,
                    workload_grants: None,
                }), Arc::clone(&memory), Arc::new(rtdb_auth::SystemClock), Arc::new(Issuer(memory))).await.unwrap();
                Authentication::new(authenticator)
            }
        };

        let mut basic_req = Request::new(());
        basic_req.metadata_mut().insert("authorization", "Basic YWxpY2U6c2VjcmV0".parse().unwrap());
        let basic = Credentials::parse(&basic_req).unwrap();

        let mut client_req = Request::new(());
        client_req.metadata_mut().insert("authorization", "Client Y2xpZW50OnNlY3JldA==".parse().unwrap());
        let client = Credentials::parse(&client_req).unwrap();

        let no_rules = oidc(Vec::new()).await;
        let error = no_rules.authenticate(&Credentials::None, None).await.err().unwrap();
        assert_eq!((error.code(), error.message()), (tonic::Code::Unauthenticated, "authentication required"));
        let error = no_rules.authenticate(&basic, None).await.err().unwrap();
        assert_eq!((error.code(), error.message()), (tonic::Code::Unauthenticated, "no authentication record found for user: alice"));

        let client_only = oidc(vec![MethodRule::any(Method::ClientCredentials)]).await;
        let error = client_only.authenticate(&basic, None).await.err().unwrap();
        assert_eq!((error.code(), error.message()), (tonic::Code::Unauthenticated, "send client credentials as `authorization: Client <base64(client-id:client-secret)>`"));

        let device_only = oidc(vec![MethodRule::any(Method::DeviceAuth)]).await;
        let error = device_only.authenticate(&basic, None).await.err().unwrap();
        assert_eq!((error.code(), error.message()), (tonic::Code::Unimplemented, "device authorisation isn't supported over Flight SQL"));

        let password_only = oidc(vec![MethodRule { method: Method::Password, user: Some("alice".into()), remote_address: None }]).await;
        let error = password_only.authenticate(&client, None).await.err().unwrap();
        assert_eq!((error.code(), error.message()), (tonic::Code::Unauthenticated, "Client credentials authentication failed for client: client"));
    }

    #[test]
    fn cookie_parser_selects_first_nonempty_session_cookie() {
        let mut request = Request::new(()); request.metadata_mut().append("cookie", "x=y; arrow_flight_session_id=".parse().unwrap()); request.metadata_mut().append("cookie", " arrow_flight_session_id=one; arrow_flight_session_id=two".parse().unwrap());
        assert_eq!(cookie(&request), Some("one"));
    }
}
