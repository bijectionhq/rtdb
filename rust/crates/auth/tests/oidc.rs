use std::collections::VecDeque;
use std::sync::{Arc, atomic::{AtomicI64, AtomicUsize, Ordering}};

use async_trait::async_trait;
use rtdb_auth::*;
use rtdb_budget::memory::MemoryBudget;
use rtdb_effects::{WallClock, WallTime};
use rtdb_value::{error::Result, timestamp::Timestamp};
use serde_json::{Value, json};
use tokio::sync::{Mutex, Semaphore};
use tokio_util::sync::CancellationToken;

struct TestClock(AtomicI64);
impl WallClock for TestClock {
    fn now(&self) -> WallTime {
        WallTime::from_micros(self.0.load(Ordering::SeqCst))
    }
}

struct Script {
    memory: Arc<MemoryBudget>,
    responses: Mutex<VecDeque<(u16, Value)>>,
    forms: Mutex<Vec<Vec<(String, String)>>>,
    refreshes: AtomicUsize,
    refresh_gate: Option<Semaphore>,
}

#[async_trait]
impl HttpTransport for Script {
    async fn request(&self, request: HttpRequest) -> Result<HttpResponse> {
        if let HttpRequest::Form { fields, .. } = request {
            if fields.get("grant_type").is_some_and(|value| value.expose() == "refresh_token") {
                self.refreshes.fetch_add(1, Ordering::SeqCst);
                if let Some(gate) = &self.refresh_gate {
                    gate.acquire().await.unwrap().forget();
                }
            }
            self.forms.lock().await.push(fields.into_iter().map(|(key, value)| (key, value.expose().into())).collect());
        }
        let (status, body) = self.responses.lock().await.pop_front().expect("unexpected OIDC HTTP request");
        HttpResponse::new(status, body, &self.memory)
    }
}

async fn setup(extra: Vec<(u16, Value)>, gate: bool) -> (Arc<Authenticator>, Arc<Script>, Arc<TestClock>) {
    setup_with_audience(extra, gate, None).await
}

async fn setup_with_audience(
    extra: Vec<(u16, Value)>,
    gate: bool,
    audience: Option<String>,
) -> (Arc<Authenticator>, Arc<Script>, Arc<TestClock>) {
    let memory = MemoryBudget::new(8 << 20);
    let mut responses = VecDeque::from([(
        200,
        json!({
            "issuer": "https://issuer.example",
            "token_endpoint": "https://issuer.example/token",
            "userinfo_endpoint": "https://issuer.example/userinfo",
            "device_authorization_endpoint": "https://issuer.example/device"
        }),
    )]);
    responses.extend(extra);
    let script = Arc::new(Script {
        memory: Arc::clone(&memory),
        responses: Mutex::new(responses),
        forms: Mutex::new(Vec::new()),
        refreshes: AtomicUsize::new(0),
        refresh_gate: gate.then(|| Semaphore::new(0)),
    });
    let clock = Arc::new(TestClock(AtomicI64::new(0)));
    let auth = Authenticator::open(
        AuthConfig::OpenIdConnect(OidcConfig {
            issuer_url: "https://issuer.example".parse().unwrap(),
            issuer_ca_pem: None,
            audience,
            client_id: "configured-client".into(),
            client_secret: Secret::new("configured-secret"),
            rules: vec![MethodRule::any(Method::Password)],
        }),
        memory,
        clock.clone(),
        script.clone(),
    )
    .await
    .unwrap();
    (auth, script, clock)
}

#[tokio::test]
async fn simultaneous_revalidations_refresh_once_and_exact_expiry_is_still_valid() {
    let (auth, script, clock) = setup(
        vec![
            (200, json!({"access_token":"access-0", "refresh_token":"refresh-0", "expires_in":1})),
            (200, json!({"sub":"subject"})),
            (200, json!({"access_token":"access-1", "refresh_token":"refresh-1", "expires_in":3600})),
            (200, json!({"sub":"subject"})),
        ],
        true,
    )
    .await;
    let principal = auth.verify_password("login", "secret").await.unwrap();
    assert_eq!(principal.user_id(), Some("subject"));
    assert!(matches!(
        principal.configured_account(),
        Some(rtdb_auth::AccountIdentity::Oidc { issuer, sub })
            if issuer.as_str() == "https://issuer.example/" && sub.as_str() == "subject"
    ));
    principal.revalidate(Timestamp(1_000_000)).await.unwrap();
    assert_eq!(script.refreshes.load(Ordering::SeqCst), 0);
    clock.0.store(2_000_000, Ordering::SeqCst);
    let first = {
        let principal = principal.clone();
        tokio::spawn(async move { principal.revalidate(Timestamp(2_000_000)).await })
    };
    while script.refreshes.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let second = {
        let principal = principal.clone();
        tokio::spawn(async move { principal.revalidate(Timestamp(2_000_000)).await })
    };
    script.refresh_gate.as_ref().unwrap().add_permits(1);
    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();
    assert_eq!(script.refreshes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn refresh_rotation_omission_and_failure_leave_a_retryable_complete_token() {
    let (auth, script, clock) = setup(
        vec![
            (200, json!({"access_token":"access-0", "refresh_token":"refresh-0", "expires_in":0})),
            (200, json!({"sub":"subject"})),
            (200, json!({"access_token":"access-1", "refresh_token":"refresh-1", "expires_in":0})),
            (200, json!({"sub":"subject"})),
            (400, json!({"error":"temporarily_unavailable"})),
            (200, json!({"access_token":"access-2", "expires_in":0})),
            (200, json!({"sub":"subject"})),
            (200, json!({"access_token":"access-3", "expires_in":100})),
            (200, json!({"sub":"subject"})),
        ],
        false,
    )
    .await;
    let principal = auth.verify_password("login", "secret").await.unwrap();
    clock.0.store(1_000_000, Ordering::SeqCst);
    principal.revalidate(Timestamp(1_000_000)).await.unwrap();
    clock.0.store(2_000_000, Ordering::SeqCst);
    assert_eq!(principal.revalidate(Timestamp(2_000_000)).await.unwrap_err().code, "xtdb.authn/refresh-failed");
    principal.revalidate(Timestamp(2_000_000)).await.unwrap();
    clock.0.store(3_000_000, Ordering::SeqCst);
    principal.revalidate(Timestamp(3_000_000)).await.unwrap();
    let sent = script
        .forms
        .lock()
        .await
        .iter()
        .filter_map(|fields| fields.iter().find(|(key, _)| key == "refresh_token").map(|(_, value)| value.clone()))
        .collect::<Vec<_>>();
    assert_eq!(sent, ["refresh-0", "refresh-1", "refresh-1", "refresh-1"]);
}

#[tokio::test]
async fn client_credentials_refreshes_with_its_own_client_and_no_expiry_never_refreshes() {
    let (auth, script, clock) = setup(
        vec![
            (200, json!({"access_token":"access-0", "expires_in":0})),
            (200, json!({"sub":"service-subject"})),
            (200, json!({"access_token":"access-1"})),
            (200, json!({"sub":"service-subject"})),
        ],
        false,
    )
    .await;
    let principal = auth.verify_client_credentials("service", "service-secret").await.unwrap();
    clock.0.store(1_000_000, Ordering::SeqCst);
    principal.revalidate(Timestamp(1_000_000)).await.unwrap();
    principal.revalidate(Timestamp(i64::MAX)).await.unwrap();
    for fields in script.forms.lock().await.iter() {
        assert!(fields.contains(&("client_id".into(), "service".into())));
        assert!(fields.contains(&("client_secret".into(), "service-secret".into())));
    }
    assert!(!auth.is_superuser("xtdb"));
}

#[tokio::test]
async fn oidc_checks_configured_audience_and_ignores_unknown_issuer_claims() {
    let (auth, _, _) = setup_with_audience(
        vec![
            (200, json!({"access_token":"access-0", "expires_in":60})),
            (200, json!({"sub":"service", "aud":"rtdb", "rtdb_label_scope":{"ignored":true}})),
            (200, json!({"access_token":"access-1", "expires_in":60})),
            (200, json!({"sub":"service", "aud":"wrong"})),
        ],
        false,
        Some("rtdb".into()),
    )
    .await;
    let principal = auth.verify_client_credentials("client", "secret").await.unwrap();
    assert_eq!(principal.user_id(), Some("service"));
    assert!(principal.configured_account().is_some());
    assert!(principal.capability().is_none());
    assert!(auth.verify_client_credentials("client", "secret").await.is_err());
}

fn provisioning_grant(version: u32) -> Value {
    json!({
        "version": version, "audience": "rtdb", "database": "tenant", "database_id": [1; 16], "grant_id": [2; 16],
        "expires_at_micros": 300_000_000,
        "scope": {"audience": "rtdb", "pool": "pool", "database_id": [1; 16], "writer_epoch": 3, "ops": ["read", "submit"], "expiry": 300_000_000},
        "store_provisioning": {"role": "install-declarations", "database_id": [1; 16], "writer_epoch": 3,
            "scope": {"reads": ["sys.catalog"], "writes": ["sys.catalog"]}},
    })
}

#[tokio::test]
async fn a_version_9_workload_grant_confines_the_principal_to_its_typed_tables() {
    let (auth, _, _) = setup_with_audience(
        vec![
            (200, json!({"access_token":"access-0", "expires_in":60})),
            (200, json!({"sub":"provisioner", "aud":"rtdb", "rtdb_workload_grant": provisioning_grant(9)})),
            (200, json!({"access_token":"access-1", "expires_in":60})),
            (200, json!({"sub":"provisioner", "aud":"rtdb", "rtdb_workload_grant": provisioning_grant(8)})),
        ],
        false,
        Some("rtdb".into()),
    )
    .await;
    let principal = auth.verify_client_credentials("client", "secret").await.unwrap();
    assert_eq!(principal.user_id(), Some("provisioner"));
    assert!(principal.configured_account().is_none() && principal.capability().is_none());
    let scope = principal.workload().unwrap();
    assert_eq!((scope.database.as_str(), scope.database_id, scope.pool.as_str(), scope.writer_epoch), ("tenant", [1; 16], "pool", 3));
    let catalog = rtdb_value::id::TableRef::new("sys", "catalog");
    let orders = rtdb_value::id::TableRef::new("app", "orders");
    principal.authorize_tables([1; 16], [&catalog], [&catalog], Timestamp(0)).unwrap();
    assert!(principal.authorize_tables([1; 16], [&orders], [], Timestamp(0)).is_err());
    assert!(principal.authorize_tables([1; 16], [], [&orders], Timestamp(0)).is_err());
    assert!(principal.authorize_tables([9; 16], [&catalog], [], Timestamp(0)).is_err());
    assert!(principal.authorize_right("tenant", Right::Read).is_err(), "no SQL or native surface serves a grant");
    assert_eq!(principal.rights_on("tenant"), RightSet::NONE);
    assert!(principal.revalidate(Timestamp(300_000_000)).await.is_err(), "the grant expiry is exclusive");
    let error = auth.verify_client_credentials("client", "secret").await.err().unwrap();
    assert_eq!(error.code, "rtdb.auth/workload-grant");
}

#[tokio::test]
async fn a_workload_grant_requires_the_configured_audience() {
    let (auth, _, _) = setup(
        vec![
            (200, json!({"access_token":"access-0", "expires_in":60})),
            (200, json!({"sub":"provisioner", "rtdb_workload_grant": provisioning_grant(9)})),
        ],
        false,
    )
    .await;
    assert_eq!(auth.verify_client_credentials("client", "secret").await.err().unwrap().code, "rtdb.auth/workload-grant");
}

#[tokio::test]
async fn device_flow_polls_pending_then_returns_userinfo_subject_and_supports_cancellation() {
    let (auth, _, _) = setup(
        vec![
            (200, json!({"device_code":"device", "verification_uri_complete":"https://issuer.example/activate?code=1", "interval":0, "expires_in":60})),
            (400, json!({"error":"authorization_pending"})),
            (200, json!({"access_token":"device-token", "refresh_token":"device-refresh"})),
            (200, json!({"sub":"device-subject"})),
            (200, json!({"device_code":"other-device", "verification_uri_complete":"https://issuer.example/activate", "interval":10, "expires_in":60})),
        ],
        false,
    )
    .await;
    let device = auth.start_device_auth("ignored-login").await.unwrap();
    assert!(device.url().as_str().contains("code=1"));
    let principal = device.await_principal(&CancellationToken::new()).await.unwrap();
    assert_eq!(principal.user_id(), Some("device-subject"));
    let device = auth.start_device_auth("ignored-login").await.unwrap();
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    assert_eq!(device.await_principal(&cancellation).await.err().unwrap().code, "rtdb.auth/cancelled");
}

#[tokio::test]
async fn principals_and_device_requests_keep_response_payloads_charged_until_their_last_owner_drops() {
    let subject = "s".repeat(4096);
    let device_code = "d".repeat(4096);
    let (auth, script, _) = setup(
        vec![
            (200, json!({"access_token":"access", "refresh_token":"refresh"})),
            (200, json!({"sub":subject})),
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
    let device = auth.start_device_auth("login").await.unwrap();
    assert!(script.memory.used_bytes() >= 4096);
    drop(device);
    assert_eq!(script.memory.used_bytes(), 0);
}
