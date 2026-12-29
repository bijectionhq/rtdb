use std::sync::Arc;
use bijection_effects::Entropy;
use rtdb_auth::{Authenticator, ListenerAuth, Principal};
use rtdb_crypto::ConnectionProof;
use tonic::{Request, Status};
use uuid::Uuid;
use rtdb_grpc::login::{self, Credentials};
use rtdb_session::{caller::{Caller, CallerOwner}, portable::SessionStateKeyring};
use rtdb_value::error::Anomaly;
use crate::sessions::FlightSessionKeyring;

#[path = "auth_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod auth_step;
use auth_step::Owner;

pub(crate) const COOKIE: &str = "arrow_flight_session_id";

pub(crate) fn cookie<T>(request: &Request<T>) -> Option<&str> {
    request.metadata().get_all("cookie").iter().find_map(|header| session_in(header.to_str().ok()?))
}
/// The session that one header names. A header has visible ASCII, blanks and tabs only, so a place in it parts no character.
fn session_in(header: &str) -> Option<&str> {
    let (start, end) = auth_step::first_value(header.as_bytes(), COOKIE.as_bytes())?;
    header.get(start..end)
}
pub(crate) struct Authentication {
    pub(crate) authenticator: Arc<Authenticator>,
    pub keyring: FlightSessionKeyring,
    entropy: Arc<dyn Entropy>,
}
impl Authentication {
    /// `entropy` draws the owners, the sessions and the handles that this service gives out, and the key of its credential MACs.
    pub fn new(authenticator: Arc<Authenticator>, keyring: Arc<SessionStateKeyring>, entropy: Arc<dyn Entropy>) -> Result<Self, Anomaly> {
        let keyring = FlightSessionKeyring::new(keyring, entropy.as_ref())?;
        Ok(Self { authenticator, keyring, entropy })
    }

    pub(crate) fn draw_owner(&self) -> Result<CallerOwner, Status> {
        CallerOwner::from_entropy(self.entropy.as_ref()).map_err(rtdb_wire::grpc::anomaly)
    }

    /// An identifier that nobody can guess.
    pub(crate) fn unguessable(&self) -> Result<Uuid, Status> {
        rtdb_effects::entropy::uuid_from(self.entropy.as_ref()).map(Uuid::from_bytes)
            .map_err(|_| rtdb_wire::grpc::anomaly(rtdb_value::errors::entropy_failed()))
    }

    pub async fn authenticate(
        &self, listener: ListenerAuth, proof: ConnectionProof, credentials: &Credentials<'_>, peer: Option<&str>,
    ) -> Result<Arc<Caller<Principal>>, Status> {
        let principal = login::configured(&self.authenticator, listener, proof, credentials, peer, "Flight SQL").await?;
        let anonymous = matches!(credentials, Credentials::None) && !proof.is_keyed();
        let owner = match auth_step::owner_of(anonymous) {
            Owner::Nobody => CallerOwner::anonymous(),
            Owner::Drawn => self.draw_owner()?,
        };
        Ok(Arc::new(Caller { owner, principal, mac: credentials.raw().map(|raw| self.keyring.credential_mac(raw)) }))
    }
}
#[cfg(test)]
mod tests {
    use rtdb_auth::Method;
    use rtdb_grpc::login::auth_error;
    use zeroize::Zeroizing;

    use super::*;

    fn authentication(authenticator: Arc<Authenticator>) -> Authentication {
        let keyring = SessionStateKeyring::new(rtdb_session::portable::SessionStateKey::new(1, [0x46; 32]));
        Authentication::new(authenticator, Arc::new(keyring), rtdb_effects::system::entropy()).unwrap()
    }

    /// A source whose every draw is one byte repeated.
    struct Fixed(u8);

    impl Entropy for Fixed {
        fn fill_bytes(&self, dest: &mut [u8]) -> Result<(), bijection_effects::EntropyFailed> { dest.fill(self.0); Ok(()) }
    }

    #[tokio::test]
    async fn the_owner_of_an_authenticated_caller_comes_from_the_injected_source() {
        let authenticator = Authenticator::open(
            rtdb_auth::AuthConfig::InsecureLocalRoot, rtdb_budget::memory::MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
        ).await.unwrap();
        let keyring = SessionStateKeyring::new(rtdb_session::portable::SessionStateKey::new(1, [0x46; 32]));
        let auth = Authentication::new(authenticator, Arc::new(keyring), Arc::new(Fixed(7))).unwrap();
        let mut request = Request::new(());
        request.metadata_mut().insert("authorization", "Basic cnRkYjpzZWNyZXQ=".parse().unwrap());
        let credentials = Credentials::parse(request.metadata().as_ref()).unwrap();
        let caller = auth.authenticate(ListenerAuth::Tls, ConnectionProof::Anonymous, &credentials, Some("127.0.0.1")).await.unwrap();
        let drawn = Uuid::from_bytes(rtdb_effects::entropy::uuid_from(&Fixed(7)).unwrap());
        assert!(matches!(caller.owner, CallerOwner::Authenticated(owner) if owner == drawn));
    }

    #[tokio::test]
    async fn oidc_client_credentials_ignore_custom_claims_and_authenticate_account() {
        use rtdb_auth::{AuthConfig, MethodRule, OidcConfig, Secret};
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_outbound::{HttpExchange, HttpRequest, HttpResponse};
        use serde_json::json;

        struct Issuer;

        #[async_trait::async_trait]
        impl HttpExchange for Issuer {
            async fn execute(&self, request: HttpRequest) -> rtdb_value::error::Result<HttpResponse> {
                let body = match request.destination.path_and_query() {
                    Some("/.well-known/openid-configuration") => json!({
                        "issuer": "https://issuer.example",
                        "introspection_endpoint": "https://issuer.example/introspect",
                        "token_endpoint": "https://issuer.example/token",
                        "userinfo_endpoint": "https://issuer.example/userinfo",
                    }),
                    Some("/token") => json!({"access_token":"token", "expires_in":60}),
                    Some("/introspect") => json!({"active":true,"iss":"https://issuer.example","client_id":"client","sub":"client","aud":"rtdb"}),
                    Some("/userinfo") => {
                        json!({ "sub":"client", "aud":"rtdb", "rtdb_label_scope": { "ignored": true } })
                    }
                    path => panic!("unexpected OIDC endpoint {path:?}"),
                };
                HttpResponse::json(200, &body)
            }
        }

        let memory = MemoryBudget::new(8 << 20);
        let authenticator = Authenticator::open(AuthConfig::OpenIdConnect(OidcConfig {
            issuer_url: "https://issuer.example".into(),
            issuer_anchors: rtdb_outbound::TrustAnchors::new(vec![vec![1]]).unwrap(),            endpoint_hosts: Vec::new(),
            allow_private: false,
            audience: Some("rtdb".into()),
            client_id: "client".into(),
            client_secret: Secret::new("configured"),
            max_proof_age: std::time::Duration::from_secs(300),
            accepted_client_credentials: Default::default(),
            grants: Default::default(),
            rules: vec![MethodRule::any(Method::ClientCredentials)],
        }), memory.clone(), rtdb_effects::system::monotonic(), Some(rtdb_auth::OidcTransport { http: Arc::new(Issuer), wall: rtdb_effects::system::wall() })).await.unwrap();
        let mut request = Request::new(());
        request.metadata_mut().insert("authorization", "Client Y2xpZW50OnNlY3JldA==".parse().unwrap());
        let credentials = Credentials::parse(request.metadata().as_ref()).unwrap();
        let caller = authentication(authenticator).authenticate(ListenerAuth::Tls, ConnectionProof::Anonymous, &credentials, None).await.unwrap();
        assert_eq!(caller.principal.user_id(), Some("client"));
        assert!(caller.principal.configured_account().is_some());
        assert!(caller.principal.role_session().is_none());
    }

    #[tokio::test]
    async fn trust_and_password_logins_produce_configured_principal() {
        use rtdb_auth::{AuthConfig, Secret};
        use rtdb_budget::memory::MemoryBudget;

        let memory = MemoryBudget::new(1 << 20);
        let mut request = Request::new(());
        request.metadata_mut().insert("authorization", "Basic cnRkYjpzZWNyZXQ=".parse().unwrap());
        let credentials = Credentials::parse(request.metadata().as_ref()).unwrap();
        for config in [AuthConfig::InsecureLocalRoot, AuthConfig::SingleRootUser { password: Secret::new("secret") }] {
            let auth = Authenticator::open(config, memory.clone(), rtdb_effects::system::monotonic(), None).await.unwrap();
            let caller = authentication(auth).authenticate(ListenerAuth::Tls, ConnectionProof::Anonymous, &credentials, Some("127.0.0.1")).await.unwrap();
            assert_eq!(caller.principal.user_id(), Some("rtdb"));
            assert!(caller.principal.role_session().is_none());
            assert!(caller.principal.configured_account().is_some());
        }
    }

    #[tokio::test]
    async fn password_login_requires_tls() {
        let auth = Authenticator::open(
            rtdb_auth::AuthConfig::SingleRootUser { password: rtdb_auth::Secret::new("secret") },
            rtdb_budget::memory::MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
        ).await.unwrap();
        let auth = authentication(auth);
        let mut request = Request::new(());
        request.metadata_mut().insert("authorization", "Basic cnRkYjpzZWNyZXQ=".parse().unwrap());
        let credentials = Credentials::parse(request.metadata().as_ref()).unwrap();

        let error = auth.authenticate(ListenerAuth::Plain, ConnectionProof::Anonymous, &credentials, Some("127.0.0.1")).await.err().unwrap();
        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        assert!(error.message().contains("require a TLS listener"));
        assert!(auth.authenticate(ListenerAuth::Tls, ConnectionProof::Anonymous, &credentials, Some("127.0.0.1")).await.is_ok());
    }

    #[test]
    fn absent_authentication_messages_follow_category_specific_policy() {
        use rtdb_value::error::{Code, FaultKind, ForbiddenKind, Kind, UnsupportedKind};
        let raised = |kind: Kind, message: Option<&str>| {
            Anomaly { message: message.map(str::to_owned), ..Anomaly::from_code(Code::new("test/auth", kind), "") }
        };
        for (kind, code, absent, present) in [(Kind::Fault(FaultKind::Internal), tonic::Code::Internal, "authentication failed", "authentication failed"), (Kind::Unsupported(UnsupportedKind::Unsupported), tonic::Code::Unimplemented, "", ""), (Kind::Forbidden(ForbiddenKind::PermissionDenied), tonic::Code::Unauthenticated, "authentication failed", "")] {
            let status = auth_error(raised(kind.clone(), None));
            assert_eq!(status.code(), code); assert_eq!(status.message(), absent);
            assert_eq!(auth_error(raised(kind, Some(""))).message(), present);
        }
        let response = auth_error(raised(Kind::Unsupported(UnsupportedKind::Unsupported), None)).into_http::<()>();
        assert!(!response.headers().contains_key("grpc-message"));
    }
    #[test]
    fn verifiable_credentials_preserve_raw_header_and_empty_secret() {
        let mut request = Request::new(()); request.metadata_mut().insert("authorization", "  bAsIc dXNlcjo=  ".parse().unwrap());
        let Credentials::Basic { raw, user, secret } = Credentials::parse(request.metadata().as_ref()).unwrap() else { panic!("basic credentials"); };
        assert_eq!(raw, "  bAsIc dXNlcjo=  "); assert_eq!(&*user, "user"); assert!(secret.is_empty());
        request.metadata_mut().insert("authorization", "Client aWQ6c2VjcmV0OnRhaWw".parse().unwrap());
        let Credentials::Client { id, secret, .. } = Credentials::parse(request.metadata().as_ref()).unwrap() else { panic!("client credentials"); };
        assert_eq!(&*id, "id"); assert_eq!(&*secret, "secret:tail");
    }
    #[test]
    fn duplicate_auth_headers_and_empty_id_are_rejected() {
        let mut request = Request::new(()); request.metadata_mut().append("authorization", "Basic Og==".parse().unwrap());
        let err = Credentials::parse(request.metadata().as_ref()).err().unwrap();
        assert_eq!((err.code(), err.message()), (tonic::Code::Unauthenticated, "malformed Basic credentials"));
        request.metadata_mut().append("authorization", "Bearer token".parse().unwrap());
        let err = Credentials::parse(request.metadata().as_ref()).err().unwrap();
        assert_eq!((err.code(), err.message()), (tonic::Code::Unauthenticated, "more than one authorization header"));
    }

    #[test]
    fn authorization_parsing_matches_xtdb_whitespace_and_error_messages() {
        let mut request = Request::new(());
        request.metadata_mut().insert("authorization", "Basic   dXNlcjpwdw".parse().unwrap());
        let Credentials::Basic { user, secret, .. } = Credentials::parse(request.metadata().as_ref()).ok().unwrap() else { panic!("basic") };
        assert_eq!((user.as_str(), secret.as_str()), ("user", "pw"));
        request.metadata_mut().insert("authorization", "Bearer   tok-1".parse().unwrap());
        let Credentials::Bearer(token) = Credentials::parse(request.metadata().as_ref()).ok().unwrap() else { panic!("bearer") };
        assert_eq!(token, "tok-1");
        let parse_err = |header: &str| -> Status {
            let mut request = Request::new(());
            request.metadata_mut().insert("authorization", header.parse().unwrap());
            Credentials::parse(request.metadata().as_ref()).err().unwrap()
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
        use rtdb_auth::{AuthConfig, MethodRule, OidcConfig, Secret};
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_outbound::{HttpExchange, HttpRequest, HttpResponse};
        use serde_json::json;

        struct Issuer;
        #[async_trait::async_trait]
        impl HttpExchange for Issuer {
            async fn execute(&self, request: HttpRequest) -> rtdb_value::error::Result<HttpResponse> {
                let body = match request.destination.path_and_query() {
                    Some("/.well-known/openid-configuration") => json!({
                        "issuer": "https://issuer.example",
                        "introspection_endpoint": "https://issuer.example/introspect",
                        "token_endpoint": "https://issuer.example/token",
                        "userinfo_endpoint": "https://issuer.example/userinfo",
                    }),
                    Some("/token") => json!({"access_token": "token", "expires_in": 60}),
                    Some("/introspect") => json!({"active":true,"iss":"https://issuer.example","client_id":"client","sub":"client","aud":"rtdb"}),
                    Some("/userinfo") => json!({"sub": "client", "aud": "rtdb"}),
                    path => panic!("unexpected OIDC endpoint {path:?}"),
                };
                HttpResponse::json(200, &body)
            }
        }

        let memory = MemoryBudget::new(8 << 20);
        let authenticator = Authenticator::open(AuthConfig::OpenIdConnect(OidcConfig {
            issuer_url: "https://issuer.example".into(),
            issuer_anchors: rtdb_outbound::TrustAnchors::new(vec![vec![1]]).unwrap(),            endpoint_hosts: Vec::new(),
            allow_private: false,
            audience: Some("rtdb".into()),
            client_id: "client".into(),
            client_secret: Secret::new("configured"),
            max_proof_age: std::time::Duration::from_secs(300),
            accepted_client_credentials: Default::default(),
            grants: Default::default(),
            rules: vec![
                MethodRule { method: Method::ClientCredentials, user: Some("svc".into()), remote_address: None },
                MethodRule { method: Method::DeviceAuth, user: Some("dev".into()), remote_address: None },
                MethodRule { method: Method::Password, user: Some("client".into()), remote_address: None },
            ],
        }), memory.clone(), rtdb_effects::system::monotonic(), Some(rtdb_auth::OidcTransport { http: Arc::new(Issuer), wall: rtdb_effects::system::wall() })).await.unwrap();
        let auth = authentication(authenticator);

        let err = auth.authenticate(ListenerAuth::Tls, ConnectionProof::Anonymous, &Credentials::None, None).await.err().unwrap();
        assert_eq!((err.code(), err.message()), (tonic::Code::Unauthenticated, "authentication required"));

        let basic = |user: &str| Credentials::Basic { raw: "", user: Zeroizing::new(user.into()), secret: Zeroizing::new("pw".into()) };
        let err = auth.authenticate(ListenerAuth::Tls, ConnectionProof::Anonymous, &basic("svc"), None).await.err().unwrap();
        assert_eq!((err.code(), err.message()), (tonic::Code::Unauthenticated, "send client credentials as `authorization: Client <base64(client-id:client-secret)>`"));
        let err = auth.authenticate(ListenerAuth::Tls, ConnectionProof::Anonymous, &basic("dev"), None).await.err().unwrap();
        assert_eq!((err.code(), err.message()), (tonic::Code::Unimplemented, "device authorisation isn't supported over Flight SQL"));
        let err = auth.authenticate(ListenerAuth::Tls, ConnectionProof::Anonymous, &basic("ghost"), None).await.err().unwrap();
        assert_eq!((err.code(), err.message()), (tonic::Code::Unauthenticated, "no authentication record found for user: ghost"));

        let client = Credentials::Client { raw: "", id: Zeroizing::new("client".into()), secret: Zeroizing::new("secret".into()) };
        let err = auth.authenticate(ListenerAuth::Tls, ConnectionProof::Anonymous, &client, None).await.err().unwrap();
        assert_eq!((err.code(), err.message()), (tonic::Code::Unauthenticated, "Client credentials authentication failed for client: client"));
    }

    #[test]
    fn credential_parsing_trims_scheme_separator_and_matches_xtdb_errors() {
        let mut request = Request::new(());
        request.metadata_mut().insert("authorization", "  bAsIc   dXNlcjpwYXNz  ".parse().unwrap());
        let Credentials::Basic { raw, user, secret } = Credentials::parse(request.metadata().as_ref()).unwrap() else { panic!("basic credentials"); };
        assert_eq!((raw, user.as_str(), secret.as_str()), ("  bAsIc   dXNlcjpwYXNz  ", "user", "pass"));

        request.metadata_mut().insert("authorization", "  Bearer   sess-1  ".parse().unwrap());
        assert_eq!(Credentials::parse(request.metadata().as_ref()).unwrap().bearer(), Some("sess-1"));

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
            let error = Credentials::parse(request.metadata().as_ref()).err().unwrap();
            assert_eq!((error.code(), error.message()), (tonic::Code::Unauthenticated, expected), "{header:?}");
        }
    }

    #[tokio::test]
    async fn authentication_rejections_match_xtdb_messages() {
        use rtdb_auth::{AuthConfig, MethodRule, OidcConfig, Secret};
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_outbound::{HttpExchange, HttpRequest, HttpResponse};
        use serde_json::json;

        struct Issuer;

        #[async_trait::async_trait]
        impl HttpExchange for Issuer {
            async fn execute(&self, request: HttpRequest) -> rtdb_value::error::Result<HttpResponse> {
                let body = match request.destination.path_and_query() {
                    Some("/.well-known/openid-configuration") => json!({
                        "issuer": "https://issuer.example",
                        "introspection_endpoint": "https://issuer.example/introspect",
                        "token_endpoint": "https://issuer.example/token",
                        "userinfo_endpoint": "https://issuer.example/userinfo",
                    }),
                    Some("/token") => json!({"access_token": "token", "expires_in": 60}),
                    Some("/introspect") => json!({"active":true,"iss":"https://issuer.example","client_id":"client","sub":"alice","aud":"rtdb"}),
                    Some("/userinfo") => json!({"sub": "alice", "aud": "rtdb"}),
                    path => panic!("unexpected OIDC endpoint {path:?}"),
                };
                HttpResponse::json(200, &body)
            }
        }

        let memory = MemoryBudget::new(8 << 20);
        let oidc = |rules: Vec<MethodRule>| {
            let memory = Arc::clone(&memory);
            async move {
                let authenticator = Authenticator::open(AuthConfig::OpenIdConnect(OidcConfig {
                    issuer_url: "https://issuer.example".into(),
                    issuer_anchors: rtdb_outbound::TrustAnchors::new(vec![vec![1]]).unwrap(),                    endpoint_hosts: Vec::new(),
                    allow_private: false,
                    audience: Some("rtdb".into()),
                    client_id: "client".into(),
                    client_secret: Secret::new("configured"),
            max_proof_age: std::time::Duration::from_secs(300),
            accepted_client_credentials: Default::default(),
                    grants: Default::default(),
                    rules,
                }), Arc::clone(&memory), rtdb_effects::system::monotonic(), Some(rtdb_auth::OidcTransport { http: Arc::new(Issuer), wall: rtdb_effects::system::wall() })).await.unwrap();
                authentication(authenticator)
            }
        };

        let mut basic_req = Request::new(());
        basic_req.metadata_mut().insert("authorization", "Basic YWxpY2U6c2VjcmV0".parse().unwrap());
        let basic = Credentials::parse(basic_req.metadata().as_ref()).unwrap();

        let mut client_req = Request::new(());
        client_req.metadata_mut().insert("authorization", "Client Y2xpZW50OnNlY3JldA==".parse().unwrap());
        let client = Credentials::parse(client_req.metadata().as_ref()).unwrap();

        let no_rules = oidc(Vec::new()).await;
        let error = no_rules.authenticate(ListenerAuth::Tls, ConnectionProof::Anonymous, &Credentials::None, None).await.err().unwrap();
        assert_eq!((error.code(), error.message()), (tonic::Code::Unauthenticated, "authentication required"));
        let error = no_rules.authenticate(ListenerAuth::Tls, ConnectionProof::Anonymous, &basic, None).await.err().unwrap();
        assert_eq!((error.code(), error.message()), (tonic::Code::Unauthenticated, "no authentication record found for user: alice"));

        let client_only = oidc(vec![MethodRule::any(Method::ClientCredentials)]).await;
        let error = client_only.authenticate(ListenerAuth::Tls, ConnectionProof::Anonymous, &basic, None).await.err().unwrap();
        assert_eq!((error.code(), error.message()), (tonic::Code::Unauthenticated, "send client credentials as `authorization: Client <base64(client-id:client-secret)>`"));

        let device_only = oidc(vec![MethodRule::any(Method::DeviceAuth)]).await;
        let error = device_only.authenticate(ListenerAuth::Tls, ConnectionProof::Anonymous, &basic, None).await.err().unwrap();
        assert_eq!((error.code(), error.message()), (tonic::Code::Unimplemented, "device authorisation isn't supported over Flight SQL"));

        let password_only = oidc(vec![MethodRule { method: Method::Password, user: Some("alice".into()), remote_address: None }]).await;
        let error = password_only.authenticate(ListenerAuth::Tls, ConnectionProof::Anonymous, &client, None).await.err().unwrap();
        assert_eq!((error.code(), error.message()), (tonic::Code::Unauthenticated, "Client credentials authentication failed for client: client"));
    }

    #[test]
    fn cookie_parser_selects_first_nonempty_session_cookie() {
        let mut request = Request::new(()); request.metadata_mut().append("cookie", "x=y; arrow_flight_session_id=".parse().unwrap()); request.metadata_mut().append("cookie", " arrow_flight_session_id=one; arrow_flight_session_id=two".parse().unwrap());
        assert_eq!(cookie(&request), Some("one"));
    }

    #[tokio::test]
    async fn mtls_certificate_takes_precedence_over_trust_and_anonymous_trust_admits_loopback() {
        use std::collections::BTreeMap;
        use rtdb_auth::{AccountIncarnation, AuthConfig, Grants, LocalAccount, MethodRule, PasswordHash};
        use rtdb_budget::memory::MemoryBudget;

        let memory = MemoryBudget::new(1 << 20);
        let key = [0x33u8; 32];
        let mtls_user = format!("mtls-{}", "33".repeat(32));
        let hash = PasswordHash::BCrypt("$2y$04$bZE2x3EFl5/PyaiWqtN86.5/DQFsDWoUnWAyEPpiT6oJDUpWxzhq.".into());
        let authenticator = Authenticator::open(
            AuthConfig::UserList {
                users: BTreeMap::from([(mtls_user.clone(), LocalAccount::new(hash, AccountIncarnation::new([1; 16]).unwrap()))]),
                rules: vec![MethodRule::any(Method::Trust)],
                grants: Grants::new(),
            },
            Arc::clone(&memory),
            rtdb_effects::system::monotonic(),
            None,
        )
        .await
        .unwrap();
        let auth = authentication(authenticator);

        let cert_caller = auth
            .authenticate(ListenerAuth::Tls, ConnectionProof::Keyed(key), &Credentials::None, Some("127.0.0.1"))
            .await
            .unwrap();
        assert_eq!(cert_caller.principal.user_id(), Some(mtls_user.as_str()));
        assert!(matches!(cert_caller.owner, CallerOwner::Authenticated(_)));

        let err = auth
            .authenticate(ListenerAuth::Tls, ConnectionProof::Keyed([0x99; 32]), &Credentials::None, Some("127.0.0.1"))
            .await
            .err()
            .unwrap();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);

        let local = Authenticator::open(
            AuthConfig::InsecureLocalRoot,
            Arc::clone(&memory),
            rtdb_effects::system::monotonic(),
            None,
        )
        .await
        .unwrap();
        let trusted = authentication(local)
            .authenticate(ListenerAuth::Plain, ConnectionProof::Anonymous, &Credentials::None, Some("127.0.0.1"))
            .await
            .unwrap();
        assert_eq!(trusted.principal.user_id(), Some("rtdb"));
        assert!(matches!(trusted.owner, CallerOwner::Anonymous));
    }
}
