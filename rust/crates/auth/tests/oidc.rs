use std::collections::VecDeque;
use std::sync::{Arc, atomic::{AtomicU64, AtomicUsize, Ordering}};
use std::time::Duration;

use async_trait::async_trait;
use rtdb_auth::*;
use rtdb_outbound::{HttpExchange, HttpRequest, HttpResponse, HttpMethod};
use rtdb_budget::memory::MemoryBudget;
use logkeeper_contract::effects::{Monotonic, Pause, Tick, WallClock, WallTime};
use rtdb_value::{error::Result, timestamp::Timestamp};
use serde_json::{Value, json};
use tokio::sync::{Mutex, Semaphore};
use tokio_util::sync::CancellationToken;

struct TestClock {
    epoch: Tick,
    elapsed_micros: AtomicU64,
    /// Host suspend, which neither the tick nor this test's wall clock shows.
    suspended_micros: AtomicU64,
}

impl TestClock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            epoch: rtdb_effects::system::monotonic().now(),
            elapsed_micros: AtomicU64::new(0),
            suspended_micros: AtomicU64::new(0),
        })
    }

    fn set(&self, micros: u64) {
        self.elapsed_micros.store(micros, Ordering::SeqCst);
    }
}

impl Monotonic for TestClock {
    fn now(&self) -> Tick {
        self.epoch + Duration::from_micros(self.elapsed_micros.load(Ordering::SeqCst))
    }

    fn sleep_until(&self, deadline: Tick) -> Pause<'_> {
        Box::pin(tokio::time::sleep(deadline.saturating_duration_since(Monotonic::now(self))))
    }

    fn yield_now(&self) -> Pause<'_> {
        Box::pin(tokio::task::yield_now())
    }

    fn cooperate(&self) -> Pause<'_> {
        Box::pin(rtdb_effects::consume_budget())
    }

    fn through_suspend(&self) -> Option<Duration> {
        Some(Duration::from_micros(self.elapsed_micros.load(Ordering::SeqCst) + self.suspended_micros.load(Ordering::SeqCst)))
    }
}

impl WallClock for TestClock {
    fn now(&self) -> WallTime {
        WallTime::from_micros(1_000_000 + self.elapsed_micros.load(Ordering::SeqCst) as i64)
    }
}

struct Script {
    memory: Arc<MemoryBudget>,
    responses: Mutex<VecDeque<(u16, Value)>>,
    forms: Mutex<Vec<Vec<(String, String)>>>,
    refreshes: AtomicUsize,
    refresh_gate: Option<Semaphore>,
    clock: Arc<TestClock>,
    advance_on_path: Mutex<Option<(&'static str, u64)>>,
    exchanged: Mutex<Option<(String, String)>>,
    statuses: Mutex<VecDeque<(u16, Value)>>,
    jwks: Mutex<Option<Value>>,
}

#[async_trait]
impl HttpExchange for Script {
    async fn execute(&self, request: HttpRequest) -> Result<HttpResponse> {
        let endpoint = request.destination.path_and_query();
        if endpoint == Some("/jwks") {
            let keys = self.jwks.lock().await;
            return HttpResponse::json(200, keys.as_ref().expect("signed test has a pinned issuer key"));
        }
        if endpoint == Some("/introspect") {
            let exchanged = self.exchanged.lock().await;
            let (access, client) = exchanged.as_ref().expect("status follows the exact exchange");
            let form = url::form_urlencoded::parse(&request.body).collect::<std::collections::BTreeMap<_, _>>();
            assert_eq!(form.get("token").map(|token| token.as_ref()), Some(access.as_str()));
            assert!(matches!(request.auth, rtdb_outbound::HttpAuth::Basic { username, password }
                if username == "configured-client" && password.as_str() == "configured-secret"));
            if let Some((code, body)) = self.statuses.lock().await.pop_front() {
                return HttpResponse::json(code, &body);
            }
            let remaining = self.responses.lock().await;
            let userinfo = &remaining.front().expect("status before UserInfo").1;
            return HttpResponse::json(200, &json!({
                "active": true, "iss": "https://issuer.example", "client_id": client, "aud": "rtdb",
                "sub": userinfo.get("sub").and_then(Value::as_str).unwrap_or("subject"),
            }));
        }
        let mut client = None;
        if request.method == HttpMethod::Post {
            let fields: Vec<_> = url::form_urlencoded::parse(&request.body).into_owned().collect();
            if fields.iter().any(|(key, value)| key == "grant_type" && value == "refresh_token") {
                self.refreshes.fetch_add(1, Ordering::SeqCst);
                if let Some(gate) = &self.refresh_gate {
                    gate.acquire().await.unwrap().forget();
                }
            }
            if endpoint == Some("/token") {
                client = fields.iter().find(|(key, _)| key == "client_id").map(|(_, client)| client.clone());
            }
            self.forms.lock().await.push(fields);
        }
        if let Some((path, micros)) = *self.advance_on_path.lock().await {
            if request.destination.path_and_query() == Some(path) {
                self.clock.set(micros);
            }
        }
        let (status, body) = self.responses.lock().await.pop_front().expect("unexpected OIDC HTTP request");
        if let (Some(client), Some(access)) = (client, body.get("access_token").and_then(Value::as_str)) {
            *self.exchanged.lock().await = Some((access.into(), client));
        }
        HttpResponse::json(status, &body)
    }
}

async fn setup(extra: Vec<(u16, Value)>, gate: bool) -> (Arc<Authenticator>, Arc<Script>, Arc<TestClock>) {
    setup_with(vec![MethodRule::any(Method::Password)], extra, gate).await
}

async fn setup_with(
    rules: Vec<MethodRule>, extra: Vec<(u16, Value)>, gate: bool,
) -> (Arc<Authenticator>, Arc<Script>, Arc<TestClock>) {
    let memory = MemoryBudget::new(8 << 20);
    let mut responses = VecDeque::from([(
        200,
        json!({
            "issuer": "https://issuer.example",
            "introspection_endpoint": "https://issuer.example/introspect",
            "jwks_uri": "https://issuer.example/jwks",
            "token_endpoint": "https://issuer.example/token",
            "userinfo_endpoint": "https://issuer.example/userinfo",
            "device_authorization_endpoint": "https://issuer.example/device"
        }),
    )]);
    responses.extend(extra);
    let clock = TestClock::new();
    let script = Arc::new(Script {
        memory: memory.clone(),
        responses: Mutex::new(responses),
        forms: Mutex::new(Vec::new()),
        refreshes: AtomicUsize::new(0),
        refresh_gate: gate.then(|| Semaphore::new(0)),
        clock: clock.clone(),
        advance_on_path: Mutex::new(None),
        exchanged: Mutex::new(None),
        statuses: Mutex::new(VecDeque::new()),
        jwks: Mutex::new(None),
    });
    let auth = Authenticator::open(
        AuthConfig::OpenIdConnect(OidcConfig { rules, ..config(Some("rtdb".into())) }),
        memory,
        clock.clone(),
        Some(OidcTransport { http: script.clone(), wall: clock.clone() }),
    )
    .await
    .unwrap();
    (auth, script, clock)
}

fn config(audience: Option<String>) -> OidcConfig {
    OidcConfig {
        issuer_url: "https://issuer.example".into(),
        issuer_anchors: rtdb_outbound::TrustAnchors::new(vec![vec![1]]).unwrap(),
        endpoint_hosts: Vec::new(),
        allow_private: false,
        audience,
        client_id: "configured-client".into(),
        client_secret: Secret::new("configured-secret"),
        max_proof_age: Duration::from_secs(300),
        accepted_client_credentials: ["client".to_owned(), "service".to_owned()].into(),
        grants: [("granted".into(), [("tenant".into(), rtdb_auth::PolicyGrant::scoped(
            rtdb_trust::rights::RightSet::only(rtdb_trust::rights::Right::Read).with(rtdb_trust::rights::Right::ReadProtected),
            rtdb_value::labels::LabelScope { read: [b"private".to_vec()].into(), write: Default::default() },
        ))].into())].into(),
        rules: vec![MethodRule::any(Method::Password)],
    }
}

#[tokio::test]
async fn oidc_refuses_to_open_without_an_audience_before_discovery() {
    let (_, script, clock) = setup(vec![], false).await;
    for audience in [None, Some(String::new()), Some("  ".into())] {
        let result = Authenticator::open(
            AuthConfig::OpenIdConnect(config(audience)),
            script.memory.clone(),
            clock.clone(),
            Some(OidcTransport { http: script.clone(), wall: clock.clone() }),
        ).await;
        assert_eq!(result.err().unwrap().code, errors::OIDC_CONFIGURATION);
    }
}

#[tokio::test]
async fn oidc_login_requires_a_positive_finite_token_lifetime() {
    for response in [
        json!({"access_token":"access"}),
        json!({"access_token":"access", "expires_in":0}),
        json!({"access_token":"access", "expires_in":-1}),
        json!({"access_token":"access", "expires_in":"60"}),
        json!({"access_token":"access", "expires_in":u64::MAX}),
    ] {
        let (auth, _, _) = setup(vec![(200, response)], false).await;
        assert_eq!(auth.verify_password("login", "secret").await.err().unwrap().code, errors::INVALID_RESPONSE);
    }
}

#[tokio::test]
async fn oidc_exchange_time_counts_against_the_token_lifetime() {
    for path in ["/token", "/userinfo"] {
        let mut responses = vec![(200, json!({"access_token":"access", "expires_in":1}))];
        if path == "/userinfo" {
            responses.push((200, json!({"sub":"subject", "aud":"rtdb"})));
        }
        let (auth, script, _) = setup(responses, false).await;
        *script.advance_on_path.lock().await = Some((path, 1_000_000));
        assert_eq!(auth.verify_password("login", "secret").await.err().unwrap().code, errors::FAILED);
        assert!(script.responses.lock().await.is_empty());
    }
}

#[tokio::test]
async fn expired_password_token_without_a_refresh_token_refuses_before_http() {
    let (auth, script, clock) = setup(vec![
        (200, json!({"access_token":"access", "expires_in":1})),
        (200, json!({"sub":"subject", "aud":"rtdb"})),
    ], false).await;
    assert!(auth.known_users().is_empty());

    let principal = auth.verify_password("login", "secret").await.unwrap();
    clock.set(1_000_000);
    let error = principal.revalidate(Timestamp(0)).await.unwrap_err();
    assert_eq!(error.code, errors::REFRESH_FAILED);
    assert_eq!(script.refreshes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_token_expires_during_a_host_suspend_though_the_ticks_did_not_move() {
    let (auth, script, clock) = setup(vec![
        (200, json!({"access_token":"access", "expires_in":1})),
        (200, json!({"sub":"subject", "aud":"rtdb"})),
    ], false).await;

    let principal = auth.verify_password("login", "secret").await.unwrap();
    clock.suspended_micros.store(999_999, Ordering::SeqCst);
    principal.revalidate(Timestamp(0)).await.unwrap();
    clock.suspended_micros.store(1_000_000, Ordering::SeqCst);
    assert_eq!(principal.revalidate(Timestamp(0)).await.unwrap_err().code, errors::REFRESH_FAILED);
    assert_eq!(script.refreshes.load(Ordering::SeqCst), 0);
}

#[test]
fn private_oidc_addresses_require_explicit_opt_in() {
    let mut issuer = config(Some("rtdb".into()));
    issuer.issuer_url = "https://10.0.0.1".parse().unwrap();
    assert!(issuer.egress().admit_url(issuer.issuer_url.as_str()).is_err());
    issuer.allow_private = true;
    assert!(issuer.egress().admit_url(issuer.issuer_url.as_str()).is_ok());
}

#[tokio::test]
async fn simultaneous_revalidations_refresh_once_at_exact_expiry() {
    let (auth, script, clock) = setup(
        vec![
            (200, json!({"access_token":"access-0", "refresh_token":"refresh-0", "expires_in":1})),
            (200, json!({"sub":"subject", "aud":"rtdb"})),
            (200, json!({"access_token":"access-1", "refresh_token":"refresh-1", "expires_in":3600})),
            (200, json!({"sub":"subject", "aud":"rtdb"})),
        ],
        true,
    )
    .await;
    let principal = auth.verify_password("login", "secret").await.unwrap();
    assert_eq!(principal.user_id(), Some("subject"));
    assert!(matches!(
        principal.configured_account(),
        Some(rtdb_auth::AccountIdentity::Oidc { issuer, sub })
            if issuer == "https://issuer.example" && sub.as_str() == "subject"
    ));
    clock.set(999_999);
    principal.revalidate(Timestamp(i64::MAX)).await.unwrap();
    assert_eq!(script.refreshes.load(Ordering::SeqCst), 0);
    clock.set(1_000_000);
    let first = {
        let principal = principal.clone();
        tokio::spawn(async move { principal.revalidate(Timestamp(i64::MIN)).await })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while script.refreshes.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
    let second = {
        let principal = principal.clone();
        tokio::spawn(async move { principal.revalidate(Timestamp(i64::MIN)).await })
    };
    script.refresh_gate.as_ref().unwrap().add_permits(1);
    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();
    assert_eq!(script.refreshes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_refused_renewal_answers_all_that_waited_for_it_and_no_later_login() {
    let (auth, script, clock) = setup(
        vec![
            (200, json!({"access_token":"access-0", "refresh_token":"refresh-0", "expires_in":1})),
            (200, json!({"sub":"subject", "aud":"rtdb"})),
            (400, json!({"error":"invalid_grant"})),
            (200, json!({"access_token":"access-1", "refresh_token":"refresh-1", "expires_in":3600})),
            (200, json!({"sub":"subject", "aud":"rtdb"})),
        ],
        true,
    )
    .await;
    let principal = auth.verify_password("login", "secret").await.unwrap();
    clock.set(1_000_000);
    let waiting = async {
        let ask = || principal.revalidate(Timestamp(1_000_000));
        let told = tokio::join!(ask(), ask(), ask());
        [told.0, told.1, told.2]
    };
    let answered = async {
        while script.refreshes.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        script.refresh_gate.as_ref().unwrap().add_permits(1);
    };
    let (told, ()) = tokio::time::timeout(Duration::from_secs(2), async { tokio::join!(waiting, answered) }).await.unwrap();
    for refused in told {
        assert_eq!(refused.unwrap_err().code, errors::REFRESH_FAILED);
    }
    assert_eq!(script.refreshes.load(Ordering::SeqCst), 1);
    let again = auth.verify_password("login", "secret").await.unwrap();
    again.revalidate(Timestamp(1_000_000)).await.unwrap();
}

#[tokio::test]
async fn refresh_rotation_omission_and_failure_leave_a_retryable_complete_token() {
    let (auth, script, clock) = setup(
        vec![
            (200, json!({"access_token":"access-0", "refresh_token":"refresh-0", "expires_in":1})),
            (200, json!({"sub":"subject", "aud":"rtdb"})),
            (200, json!({"access_token":"access-1", "refresh_token":"refresh-1", "expires_in":1})),
            (200, json!({"sub":"subject", "aud":"rtdb"})),
            (400, json!({"error":"temporarily_unavailable"})),
            (503, json!({"error":"overloaded"})),
            (200, json!({"access_token":"access-2", "expires_in":1})),
            (200, json!({"sub":"subject", "aud":"rtdb"})),
            (200, json!({"access_token":"access-3", "expires_in":100})),
            (200, json!({"sub":"subject", "aud":"rtdb"})),
        ],
        false,
    )
    .await;
    let principal = auth.verify_password("login", "secret").await.unwrap();
    clock.set(1_000_000);
    principal.revalidate(Timestamp(1_000_000)).await.unwrap();
    clock.set(2_000_000);
    assert_eq!(principal.revalidate(Timestamp(2_000_000)).await.unwrap_err().code.name, "rtdb.auth/refresh-failed");
    let unanswered = principal.revalidate(Timestamp(2_000_000)).await.unwrap_err();
    assert_eq!(unanswered.code, errors::HTTP, "an issuer that is down ends no login");
    clock.set(2_999_999);
    assert_eq!(principal.revalidate(Timestamp(2_999_999)).await.unwrap_err().code, errors::HTTP);
    assert_eq!(script.refreshes.load(Ordering::SeqCst), 3, "an issuer that gave no answer is asked once a second");
    clock.set(3_000_000);
    principal.revalidate(Timestamp(3_000_000)).await.unwrap();
    clock.set(4_000_000);
    principal.revalidate(Timestamp(4_000_000)).await.unwrap();
    let sent = script
        .forms
        .lock()
        .await
        .iter()
        .filter_map(|fields| fields.iter().find(|(key, _)| key == "refresh_token").map(|(_, value)| value.clone()))
        .collect::<Vec<_>>();
    assert_eq!(sent, ["refresh-0", "refresh-1", "refresh-1", "refresh-1", "refresh-1"]);
}

#[tokio::test]
async fn client_credentials_refresh_requires_expiry_and_uses_its_own_client() {
    let (auth, script, clock) = setup(
        vec![
            (200, json!({"access_token":"access-0", "expires_in":1})),
            (200, json!({"sub":"service-subject", "aud":"rtdb"})),
            (200, json!({"access_token":"access-1"})),
            (200, json!({"access_token":"access-2", "expires_in":1})),
            (200, json!({"sub":"service-subject", "aud":"rtdb"})),
        ],
        false,
    )
    .await;
    let principal = auth.verify_client_credentials("service", "service-secret").await.unwrap();
    clock.set(1_000_000);
    assert_eq!(principal.revalidate(Timestamp(1_000_000)).await.unwrap_err().code, errors::INVALID_RESPONSE);
    clock.set(2_000_000);
    principal.revalidate(Timestamp(2_000_000)).await.unwrap();
    for fields in script.forms.lock().await.iter() {
        assert!(fields.contains(&("client_id".into(), "service".into())));
        assert!(fields.contains(&("client_secret".into(), "service-secret".into())));
    }
    assert!(!auth.is_superuser("rtdb"));
}

#[tokio::test]
async fn login_outcomes_and_account_capabilities_keep_the_oidc_proof() {
    use rtdb_crypto::ConnectionProof;
    use logkeeper_contract::effects::WallTime;
    use rtdb_trust::{
        capability::{PoolRoots, PoolSigner, RootSet},
        trust_roots::TrustRootFreshness,
    };
    use rtdb_domain::names::{CellName, PoolName};

    let (auth, script, clock) = setup(
        vec![
            (200, json!({"access_token":"access-0", "refresh_token":"refresh-0", "expires_in":1})),
            (200, json!({"sub":"subject", "aud":"rtdb"})),
            (200, json!({"access_token":"access-1", "expires_in":1})),
            (200, json!({"sub":"foreign-subject", "aud":"rtdb"})),
            (200, json!({"access_token":"access-2", "expires_in":1})),
            (200, json!({"sub":"subject", "aud":"rtdb"})),
        ],
        false,
    ).await;
    let outcome = auth.resolve_password("login", "secret", None).await.unwrap();
    let configured = auth.admit_login(outcome, None, ConnectionProof::Anonymous, None, Timestamp(1)).await.unwrap();

    let pool = PoolName::try_from("pool".to_owned()).unwrap();
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let signer = PoolSigner::new(1, &[7; 32]);
    let roots = Arc::new(TrustRootFreshness::new(clock.clone()));
    roots.install(PoolRoots::new(cell.clone(), pool.clone(), RootSet::genesis(), Some(signer.slot())).in_stream(rtdb_trust::capability::RootStream::new([9; 32], [9; 16]).unwrap()), rtdb_effects::HeldSince::now(clock.as_ref()));
    let key = [8; 32];
    let chain = signer.issue(&cell, &pool, [1; 16], vec![7], key, Timestamp(1)).unwrap();
    let capability = auth.admit_capability_chain(
        &chain.encode_cbor(), ConnectionProof::Keyed(key),
        ChainBearer::Account(configured.proved_account().unwrap()), &roots, WallTime::from_micros(1),
    ).unwrap();
    assert_eq!(capability.account(), configured.account());
    clock.set(1_000_000);
    assert_eq!(capability.revalidate(Timestamp(1_000_000)).await.unwrap_err().code, errors::REFRESH_FAILED);
    configured.revalidate(Timestamp(1_000_000)).await.unwrap();
    capability.revalidate(Timestamp(1_000_000)).await.unwrap();
    assert_eq!(script.refreshes.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn oidc_exact_issuer_client_audience_and_active_status_are_required() {
    let active = json!({
        "active": true, "iss": "https://issuer.example", "client_id": "configured-client", "aud": "rtdb", "sub": "subject",
    });
    for (field, wrong) in [
        ("active", json!(false)), ("active", json!("true")),
        ("iss", json!("https://issuer.example/")), ("client_id", json!("other-client")),
        ("aud", json!("another-resource")), ("sub", json!("another-subject")),
        ("exp", json!(1)), ("nbf", json!(2)),
    ] {
        let (auth, script, _) = setup(
            vec![
                (200, json!({"access_token":"access", "expires_in":60})),
                (200, json!({"sub":"subject", "aud":"rtdb"})),
            ],
            false,
        ).await;
        let mut status = active.clone();
        status[field] = wrong;
        script.statuses.lock().await.push_back((200, status));
        assert!(auth.verify_password("login", "secret").await.is_err(), "{field}");
    }
}

#[tokio::test]
async fn a_valid_signed_access_token_still_requires_active_status() {
    use aws_lc_rs::{
        rand::SystemRandom,
        rsa::{KeyPair, KeySize},
        signature::{KeyPair as _, RSA_PKCS1_SHA256},
    };
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

    let key = KeyPair::generate(KeySize::Rsa2048).unwrap();
    let public = key.public_key();
    let jwks = json!({"keys":[{
        "kid":"fixture-key", "kty":"RSA", "alg":"RS256", "use":"sig",
        "n":URL_SAFE_NO_PAD.encode(public.modulus().big_endian_without_leading_zero()),
        "e":URL_SAFE_NO_PAD.encode(public.exponent().big_endian_without_leading_zero()),
    }]});
    let header = json!({"alg":"RS256", "typ":"at+jwt", "kid":"fixture-key"});
    let claims = json!({
        "iss":"https://issuer.example", "client_id":"configured-client", "sub":"subject", "aud":"rtdb",
        "iat":1, "exp":60, "jti":"fixture-jwt",
    });
    let signed = format!("{}.{}", URL_SAFE_NO_PAD.encode(header.to_string()), URL_SAFE_NO_PAD.encode(claims.to_string()));
    let mut signature = vec![0; key.public_modulus_len()];
    key.sign(&RSA_PKCS1_SHA256, &SystemRandom::new(), signed.as_bytes(), &mut signature).unwrap();
    for (active, valid_signature, expected) in [(true, true, true), (false, true, false), (true, false, false)] {
        let mut sig = signature.clone();
        if !valid_signature { sig[0] ^= 1; }
        let token = format!("{signed}.{}", URL_SAFE_NO_PAD.encode(sig));
        let (auth, script, _) = setup(
            vec![(200, json!({"access_token":token, "expires_in":60})), (200, json!({"sub":"subject", "aud":"rtdb"}))],
            false,
        ).await;
        *script.jwks.lock().await = Some(jwks.clone());
        script.statuses.lock().await.push_back((200, json!({
            "active":active, "iss":"https://issuer.example", "client_id":"configured-client", "sub":"subject", "aud":"rtdb",
        })));
        assert_eq!(auth.verify_password("login", "secret").await.is_ok(), expected);
    }
}

#[tokio::test]
async fn chain_admission_revalidates_its_account_after_waiting_for_roots() {
    use rtdb_crypto::ConnectionProof;
    use logkeeper_contract::effects::WallTime;
    use rtdb_trust::{
        capability::{PoolRoots, PoolSigner, RootSet, RootVersions},
        trust_roots::TrustRootFreshness,
    };
    use rtdb_domain::names::{CellName, PoolName};

    struct Lookup {
        clock: Arc<TestClock>,
        roots: Arc<TrustRootFreshness>,
    }

    impl std::fmt::Debug for Lookup {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("Lookup") }
    }

    #[async_trait]
    impl TrustRootLookup for Lookup {
        async fn roots_for(&self, _: &str, _: RootVersions) -> Result<Arc<TrustRootFreshness>> {
            self.clock.set(1_000_000);
            Ok(Arc::clone(&self.roots))
        }

        fn configured_position(&self, _: &str, digest: &[u8; 32]) -> Result<rtdb_domain::admission::AuthorityPosition> {
            self.roots.observed()?.configured_position(digest)
        }
    }

    let (auth, _, clock) = setup(vec![
        (200, json!({"access_token":"access", "expires_in":1})),
        (200, json!({"sub":"subject", "aud":"rtdb"})),
    ], false).await;
    let principal = auth.verify_password("login", "secret").await.unwrap();
    let cell = CellName::try_from("cell".to_owned()).unwrap();
    let pool = PoolName::try_from("pool".to_owned()).unwrap();
    let signer = PoolSigner::new(1, &[7; 32]);
    let roots = Arc::new(TrustRootFreshness::new(clock.clone()));
    roots.install(PoolRoots::new(cell.clone(), pool.clone(), RootSet::genesis(), Some(signer.slot())).in_stream(rtdb_trust::capability::RootStream::new([9; 32], [9; 16]).unwrap()), rtdb_effects::HeldSince::now(&clock));
    let key = [8; 32];
    let chain = signer.issue(&cell, &pool, [1; 16], vec![7], key, Timestamp(1)).unwrap();
    let error = auth.admit_capability_chain_with_lookup(
        &chain.encode_cbor(), ConnectionProof::Keyed(key),
        ChainBearer::Account(principal.proved_account().unwrap()), &Lookup { clock, roots }, WallTime::from_micros(1),
    ).await.err().unwrap();
    assert_eq!(error.code, errors::REFRESH_FAILED);
}

#[tokio::test]
async fn oidc_checks_configured_audience_and_ignores_custom_issuer_claims() {
    let (auth, _, _) = setup(
        vec![
            (200, json!({"access_token":"access-0", "expires_in":60})),
            (200, json!({"sub":"service", "aud":["other","rtdb"], "rtdb_workload_grant":{"ignored":true}, "rtdb_label_scope":{"ignored":true}})),
            (200, json!({"access_token":"access-1", "expires_in":60})),
            (200, json!({"sub":"service", "aud":"wrong"})),
            (200, json!({"access_token":"access-2", "expires_in":60})),
            (200, json!({"sub":"service"})),
        ],
        false,
    )
    .await;
    let principal = auth.verify_client_credentials("client", "secret").await.unwrap();
    assert_eq!(principal.user_id(), Some("service"));
    assert!(principal.configured_account().is_some());
    assert!(principal.capability().is_none());
    for _ in 0..2 {
        assert_eq!(auth.verify_client_credentials("client", "secret").await.err().unwrap().code, errors::FAILED);
    }
}

fn provisioning_grant(version: u32) -> Value {
    let db_id = [1u8; 16];
    let grant_id = [2u8; 16];
    json!({
        "version": version, "audience": "rtdb", "database": "tenant", "database_id": db_id, "grant_id": grant_id,
        "expires_at_micros": 300_000_000,
        "scope": {"audience": "rtdb", "pool": "pool", "database_id": db_id, "writer_epoch": 3, "ops": ["read", "submit"], "expiry": 300_000_000},
        "store_provisioning": {"role": "install-declarations", "database_id": db_id, "writer_epoch": 3,
            "scope": {"reads": ["sys.catalog"], "writes": ["sys.catalog"]}},
    })
}

#[tokio::test]
async fn a_provisioning_grant_claim_confers_nothing_and_the_login_is_configured_access() {
    let (auth, _, _) = setup(
        vec![
            (200, json!({"access_token":"access-0", "expires_in":60})),
            (200, json!({"sub":"provisioner", "aud":"rtdb", "rtdb_workload_grant": provisioning_grant(9)})),
            (200, json!({"access_token":"access-1", "expires_in":60})),
            (200, json!({"sub":"provisioner", "aud":"rtdb", "rtdb_workload_grant": provisioning_grant(8)})),
        ],
        false,
    )
    .await;
    for _ in 0..2 {
        let principal = auth.verify_client_credentials("client", "secret").await.unwrap();
        assert_eq!(principal.user_id(), Some("provisioner"));
        assert!(principal.configured_account().is_some());
        assert!(principal.capability().is_none());
        assert_eq!(principal.rights_on("tenant"), rtdb_trust::rights::RightSet::NONE);
    }
}

#[tokio::test]
async fn oidc_uses_only_the_configured_subjects_database_and_label_grant() {
    use rtdb_trust::rights::{Right, RightSet};
    use rtdb_value::labels::{LabelScope, ReaderScope};

    let (auth, _, _) = setup(
        vec![
            (200, json!({"access_token":"access", "expires_in":60})),
            (200, json!({"sub":"granted", "aud":"rtdb"})),
        ],
        false,
    ).await;
    let principal = auth.verify_password("different-login-name", "secret").await.unwrap();
    assert_eq!(principal.rights_on("other"), RightSet::NONE);
    assert_eq!(principal.rights_on(rtdb_domain::names::DEFAULT_DATABASE), RightSet::NONE);
    assert_eq!(principal.rights_on("tenant"), RightSet::only(Right::Read).with(Right::ReadProtected));
    assert_eq!(principal.reader_scope("tenant"), ReaderScope::Scoped {
        labels: LabelScope { read: [b"private".to_vec()].into(), write: Default::default() },
    });
}

/// The typed name only picks the method. Who is let in is the proved name, by its own rule and method.
#[tokio::test(start_paused = true)]
async fn a_rule_for_another_name_lets_nobody_in() {
    let rule = |user: &str, method| MethodRule { user: Some(user.into()), ..MethodRule::any(method) };
    let device = || vec![
        (200, json!({"device_code":"device", "verification_uri_complete":"https://issuer.example/activate", "interval":0, "expires_in":60})),
        (200, json!({"access_token":"device-token", "expires_in":60})),
        (200, json!({"sub":"mallory", "aud":"rtdb"})),
    ];
    for (rules, let_in) in [
        (vec![rule("svc", Method::DeviceAuth)], false),
        (vec![rule("svc", Method::DeviceAuth), rule("mallory", Method::Password)], false),
        (vec![rule("svc", Method::DeviceAuth), rule("mallory", Method::DeviceAuth)], true),
    ] {
        let (auth, _, _) = setup_with(rules, device(), false).await;
        let outcome = auth.start_device_auth("svc", None).await.unwrap().await_login(&CancellationToken::new()).await.unwrap();
        assert_eq!(auth.admit_configured(outcome).is_ok(), let_in);
    }
    let password = || vec![
        (200, json!({"access_token":"access", "expires_in":60})),
        (200, json!({"sub":"alice", "aud":"rtdb"})),
    ];
    let rules = vec![rule("alice", Method::DeviceAuth), MethodRule::any(Method::Password)];
    let (auth, _, _) = setup_with(rules, password(), false).await;
    let outcome = auth.password_login("alice@example.com", "secret", None).await.unwrap();
    assert!(auth.admit_configured(outcome).is_err());
}

#[tokio::test(start_paused = true)]
async fn device_flow_throttles_all_later_polls_on_slow_down_and_supports_cancellation() {
    let (auth, _, _) = setup_with(
        vec![MethodRule::any(Method::DeviceAuth)],
        vec![
            (200, json!({"device_code":"device", "verification_uri_complete":"https://issuer.example/activate?code=1", "interval":0, "expires_in":60})),
            (400, json!({"error":"slow_down"})),
            (400, json!({"error":"authorization_pending"})),
            (200, json!({"access_token":"device-token", "refresh_token":"device-refresh", "expires_in":60})),
            (200, json!({"sub":"device-subject", "aud":"rtdb"})),
            (200, json!({"device_code":"other-device", "verification_uri_complete":"https://issuer.example/activate", "interval":10, "expires_in":60})),
        ],
        false,
    )
    .await;
    let device = auth.start_device_auth("typed-login", None).await.unwrap();
    assert!(device.url().as_str().contains("code=1"));
    let start = tokio::time::Instant::now();
    let principal = auth.admit_configured(device.await_login(&CancellationToken::new()).await.unwrap()).unwrap();
    assert!((Duration::from_secs(20)..Duration::from_secs(21)).contains(&start.elapsed()));
    assert_eq!(principal.user_id(), Some("device-subject"));
    let device = auth.start_device_auth("typed-login", None).await.unwrap();
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    assert_eq!(device.await_login(&cancellation).await.err().unwrap().code.name, "rtdb.auth/cancelled");
}

#[tokio::test]
async fn principals_and_device_requests_keep_response_payloads_charged_until_their_last_owner_drops() {
    let subject = "s".repeat(4096);
    let device_code = "d".repeat(4096);
    let (auth, script, _) = setup(
        vec![
            (200, json!({"access_token":"access", "refresh_token":"refresh", "expires_in":60})),
            (200, json!({"sub":subject, "aud":"rtdb"})),
            (200, json!({"device_code":device_code, "verification_uri_complete":"https://issuer.example/activate", "interval":1, "expires_in":60})),
        ],
        false,
    )
    .await;
    assert_eq!(script.memory.used_bytes(), 0);
    let principal = auth.verify_password("login", "secret").await.unwrap();
    assert!(script.memory.used_bytes() >= 4096);
    let clone = Arc::clone(&principal);
    drop(principal);
    assert!(script.memory.used_bytes() >= 4096);
    drop(clone);
    assert_eq!(script.memory.used_bytes(), 0);
    let device = auth.start_device_auth("login", None).await.unwrap();
    assert!(script.memory.used_bytes() >= 4096);
    drop(device);
    assert_eq!(script.memory.used_bytes(), 0);
}

#[tokio::test]
async fn discovered_plaintext_or_metadata_token_endpoints_never_receive_secrets() {
    for (field, destination) in [
        ("token_endpoint", "http://issuer.example/token"),
        ("token_endpoint", "https://169.254.169.254/token"),
        ("token_endpoint", "https://[fd00:ec2::254]/token"),
        ("userinfo_endpoint", "http://issuer.example/userinfo"),
        ("introspection_endpoint", "http://issuer.example/introspect"),
        ("jwks_uri", "https://unlisted.example/jwks"),
        ("device_authorization_endpoint", "http://issuer.example/device"),
    ] {
        let mut discovery = json!({
            "issuer": "https://issuer.example",
            "introspection_endpoint": "https://issuer.example/introspect",
            "token_endpoint": "https://issuer.example/token",
            "userinfo_endpoint": "https://issuer.example/userinfo",
        });
        discovery[field] = json!(destination);
        let script = Arc::new(Script {
            memory: MemoryBudget::new(8 << 20),
            responses: Mutex::new(VecDeque::from([(200, discovery)])),
            forms: Mutex::new(Vec::new()),
            refreshes: AtomicUsize::new(0),
            refresh_gate: None,
            clock: TestClock::new(),
            advance_on_path: Mutex::new(None),
            exchanged: Mutex::new(None),
            statuses: Mutex::new(VecDeque::new()),
            jwks: Mutex::new(None),
        });
        let auth = Authenticator::open(
            AuthConfig::OpenIdConnect(OidcConfig {
                issuer_url: "https://issuer.example".into(),
                issuer_anchors: rtdb_outbound::TrustAnchors::new(vec![vec![1]]).unwrap(),
                endpoint_hosts: vec!["169.254.169.254".into(), "fd00:ec2::254".into()],
                allow_private: false,
                audience: Some("rtdb".into()),
                client_id: "configured-client".into(),
                client_secret: Secret::new("never sent"),
                max_proof_age: Duration::from_secs(300),
                accepted_client_credentials: Default::default(),
                grants: Default::default(),
                rules: vec![MethodRule::any(Method::Password)],
            }),
            script.memory.clone(),
            rtdb_effects::system::monotonic(),
            Some(OidcTransport { http: script.clone(), wall: rtdb_effects::system::wall() }),
        ).await;
        assert_eq!(auth.err().unwrap().code.name, "rtdb.auth/oidc-discovery", "{field} {destination}");
        assert!(script.responses.lock().await.is_empty());
        assert!(script.forms.lock().await.is_empty());
    }
}

#[tokio::test]
async fn discovery_over_memory_network_verifies_the_pinned_issuer() {
    use std::time::Duration;
    use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
    use rtdb_net::{Acceptance, MemoryNetwork, NetAddress, Network};
    use rtdb_outbound::{External, HttpClient, TrustAnchors};
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_key = KeyPair::generate().unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let key = KeyPair::generate().unwrap();
    let certificate = CertificateParams::new(vec!["issuer.example".into()]).unwrap()
        .signed_by(&key, &issuer).unwrap();
    let tls = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions().unwrap().with_no_client_auth()
        .with_single_cert(vec![certificate.der().clone()], PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()))).unwrap();
    let acceptance = Acceptance::Tls(Arc::new(tls));
    let network = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
    let mut listener = network.bind(NetAddress::memory("issuer.example:443")).await.unwrap();
    let config = OidcConfig {
        issuer_url: "https://issuer.example".into(),
        issuer_anchors: TrustAnchors::new(vec![ca.der().as_ref().to_vec()]).unwrap(),
        endpoint_hosts: vec!["login.example".into()],
        allow_private: false,
        audience: Some("rtdb".into()),
        client_id: "client".into(),
        client_secret: Secret::new("secret"),
        max_proof_age: Duration::from_secs(300),
        accepted_client_credentials: Default::default(),
        grants: Default::default(),
        rules: vec![MethodRule::any(Method::Password)],
    };
    let memory = MemoryBudget::new(8 << 20);
    let connector = External::new(Arc::new(config.egress()), network);
    let http = Arc::new(HttpClient::new(connector, memory.clone()));
    let auth = Authenticator::open(AuthConfig::OpenIdConnect(config), memory,
        rtdb_effects::system::monotonic(), Some(OidcTransport { http, wall: rtdb_effects::system::wall() }));
    let server = async {
        let mut stream = listener.accept().await.unwrap()
            .secure_server(&acceptance, Duration::from_secs(2)).await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") { head.push(stream.read_u8().await.unwrap()); }
        assert!(head.starts_with(b"GET /.well-known/openid-configuration HTTP/1.1\r\n"));
        let body = r#"{"issuer":"https://issuer.example","token_endpoint":"https://login.example/token","introspection_endpoint":"https://issuer.example/introspect","userinfo_endpoint":"https://issuer.example/userinfo","jwks_uri":"https://issuer.example/jwks"}"#;
        let response = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}", body.len());
        stream.write_all(response.as_bytes()).await.unwrap();
    };
    let (auth, ()) = tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(auth, server) }).await.unwrap();
    assert!(auth.is_ok());
}
