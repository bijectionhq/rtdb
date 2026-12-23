//! An identity provider in memory, for tests of what follows once it withdraws an account or gives no answer.

use std::sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering}};
use std::time::Duration;

use logkeeper_contract::effects::{Monotonic, WallClock};
use rtdb_budget::memory::MemoryBudget;
use rtdb_outbound::{HttpExchange, HttpRequest, HttpResponse, TrustAnchors};
use rtdb_trust::rights::{Right, RightSet};
use rtdb_value::error::Result;
use serde_json::json;

use crate::{AuthConfig, Authenticator, Method, MethodRule, OidcConfig, OidcTransport, PolicyGrant, Principal, Secret};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IssuerAnswer {
    Vouches,
    Refuses,
    Silent,
}

pub struct TestIssuer {
    answer: Mutex<IssuerAnswer>,
    /// The token requests so far, the login's own included.
    asked: AtomicUsize,
}

impl TestIssuer {
    pub fn vouching() -> Arc<Self> {
        Arc::new(Self { answer: Mutex::new(IssuerAnswer::Vouches), asked: AtomicUsize::new(0) })
    }

    /// Takes the account `subject` from this provider by password. It may read and write each database, and its proof is asked for
    /// again after `proof_age`.
    pub fn config(proof_age: Duration) -> OidcConfig {
        OidcConfig {
            issuer_url: "https://issuer.example".into(),
            issuer_anchors: TrustAnchors::new(vec![vec![1]]).unwrap(),
            endpoint_hosts: Vec::new(),
            allow_private: false,
            audience: Some("rtdb".into()),
            client_id: "client".into(),
            client_secret: Secret::new("secret"),
            max_proof_age: proof_age,
            accepted_client_credentials: Default::default(),
            rules: vec![MethodRule::any(Method::Password)],
            grants: [("subject".into(), [("*".into(), PolicyGrant::rights(RightSet::only(Right::Read).with(Right::Write)))].into())].into(),
        }
    }

    /// Logs in the account of [`Self::config`].
    pub async fn login(monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>, proof_age: Duration) -> (Arc<Self>, Arc<Principal>) {
        let issuer = Self::vouching();
        let authenticator = Authenticator::open(
            AuthConfig::OpenIdConnect(Self::config(proof_age)), MemoryBudget::new(8 << 20), monotonic,
            Some(OidcTransport { http: Arc::clone(&issuer) as Arc<dyn HttpExchange>, wall }),
        ).await.unwrap();
        let principal = authenticator.verify_password("login", "secret").await.unwrap();
        (issuer, principal)
    }

    pub fn answers(&self, answer: IssuerAnswer) {
        *self.answer.lock().unwrap() = answer;
    }

    pub fn asked(&self) -> usize {
        self.asked.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl HttpExchange for TestIssuer {
    async fn execute(&self, request: HttpRequest) -> Result<HttpResponse> {
        let asked = match request.destination.path_and_query() {
            Some("/token") => self.asked.fetch_add(1, Ordering::SeqCst) + 1,
            Some("/introspect") => return HttpResponse::json(200, &json!({
                "active": true, "iss": "https://issuer.example", "client_id": "client", "aud": "rtdb", "sub": "subject",
            })),
            _ => return HttpResponse::json(200, &json!({
                "issuer": "https://issuer.example",
                "introspection_endpoint": "https://issuer.example/introspect",
                "token_endpoint": "https://issuer.example/token",
            })),
        };
        match *self.answer.lock().unwrap() {
            IssuerAnswer::Vouches => HttpResponse::json(200, &json!({
                "access_token": format!("access-{asked}"), "refresh_token": "refresh", "expires_in": 86_400,
            })),
            IssuerAnswer::Refuses => HttpResponse::json(400, &json!({"error": "invalid_grant"})),
            IssuerAnswer::Silent => HttpResponse::json(503, &json!({"error": "overloaded"})),
        }
    }
}
