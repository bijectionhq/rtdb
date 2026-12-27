#![recursion_limit = "256"]
#![allow(dead_code)]

#[path = "../tests/fixtures/mod.rs"]
mod fixtures;
#[path = "../tests/wire_support/mod.rs"]
mod support;

fn main() {
    tokio::runtime::Builder::new_multi_thread()
        .thread_stack_size(rtdb_engine::process_runtime::WORKER_STACK_BYTES)
        .enable_all()
        .build()
        .expect("start RTDB acceptance runtime")
        .block_on(serve());
}

async fn serve() {
    let mut args = std::env::args_os().skip(1);
    let ready = args.next().expect("a path for the ready port");
    let isolated = args.next().map(|value| value.to_str().unwrap().parse::<u32>().expect("an isolated database count")).unwrap_or(0);
    let (front, authentication, tls) = match args.next() {
        None => (support::Front::Plain, rtdb_auth::AuthConfig::InsecureLocalRoot, None),
        Some(flag) if flag == "--tls" => {
            let (front, authentication, tls) = authenticated_fixture();
            (front, authentication, Some(tls))
        }
        Some(flag) => panic!("unexpected acceptance fixture argument: {flag:?}"),
    };
    assert!(args.next().is_none(), "unexpected trailing fixture arguments");
    let running = start_fixture(front, authentication, isolated).await;
    let port = running.server.address().as_tcp().expect("a TCP listener").port();
    if let Some(tls) = tls {
        use std::{io::Write, path::Path};
        let ready = Path::new(&ready);
        let mut receipt = tempfile::NamedTempFile::new_in(ready.parent().expect("the receipt has a parent"))
            .expect("stage fixture readiness");
        writeln!(receipt, "{}", serde_json::json!({"port": port, "tls": tls})).expect("write fixture readiness");
        receipt.persist(ready).expect("publish fixture readiness");
    } else {
        std::fs::write(ready, port.to_string()).expect("write fixture readiness");
    }
    let shutdown = tokio::signal::ctrl_c();
    tokio::pin!(shutdown);
    let mut ticks = tokio::time::interval(std::time::Duration::from_millis(100));
    let wall = rtdb_effects::system::wall().now().as_micros();
    let start = tokio::time::Instant::now();
    loop {
        tokio::select! {
            biased;
            result = &mut shutdown => {
                result.expect("wait for fixture shutdown");
                break;
            }
            _ = ticks.tick() => running.advance_keeper_clock(wall + i64::try_from(start.elapsed().as_micros()).unwrap()),
        }
    }
    running.stop().await;
}

async fn start_fixture(front: support::Front, authentication: rtdb_auth::AuthConfig, isolated: u32) -> support::Running {
    let clock = rtdb_effects::system::wall();
    let cell = fixtures::hosted_cell::HostedCell::placed(std::sync::Arc::clone(&clock));
    support::Running::start_on(
        clock, cell, rtdb_pgwire::ServerConfig::default(), front, authentication, None, |_| {}, isolated,
    ).await
}

fn authenticated_fixture() -> (support::Front, rtdb_auth::AuthConfig, serde_json::Value) {
    use std::sync::Arc;
    use rtdb_auth::{AuthConfig, Method, MethodRule, PasswordHash, PolicyGrant, Right, RightSet};
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

    let rcgen::CertifiedKey { cert, signing_key } = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()])
        .expect("issue a fixture certificate");
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(signing_key.serialize_der()));
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions().expect("fixture TLS versions")
        .with_no_client_auth().with_single_cert(vec![cert.der().clone()], key).expect("fixture TLS configuration");

    let mut random = [0; 24];
    rtdb_effects::system::entropy().fill_bytes(&mut random).expect("generate a private fixture password");
    let password = rtdb_value::ordered_hex::hex_bytes(&random);
    // The password is random and valid only for this short-lived fixture.
    let password_hash = bcrypt::hash(&password, 4).expect("hash the fixture password");
    let grant = PolicyGrant::rights(RightSet::only(Right::Read).with(Right::ReadProtected).with(Right::Write).with(Right::Erase));
    let authentication = AuthConfig::UserList {
        users: [("rtdb".into(), rtdb_auth::LocalAccount::new(PasswordHash::BCrypt(password_hash), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [("rtdb".into(), [("rtdb".into(), grant)].into())].into(),
    };
    let tls = serde_json::json!({"certificate": cert.der().as_ref(), "password": password});
    (support::Front::Tls(Arc::new(config)), authentication, tls)
}

#[tokio::test]
async fn acceptance_can_declare_another_table_after_a_wide_load() {
    let running = start_fixture(support::Front::Plain, rtdb_auth::AuthConfig::InsecureLocalRoot, 0).await;
    let mut client = support::Client::connect(&running.server, None).await;
    let columns = "(_id BIGINT, pk INTEGER, a INTEGER, b FLOAT, c TEXT, d INTEGER, e FLOAT, f TEXT)";
    assert_eq!(support::tags(&client.query(&format!("CREATE TABLE first_load{columns}")).await), b"CZ");
    for start in (0..8000).step_by(400) {
        let values = (start..start + 400).map(|id| format!(
            "({id}, CAST({id} AS INTEGER), CAST(61822 AS INTEGER), CAST(29055.37 AS FLOAT), 'kiqma', CAST(12539 AS INTEGER), CAST(11563.34 AS FLOAT), 'rjxdv')"
        )).collect::<Vec<_>>().join(", ");
        let insert = format!("INSERT INTO first_load (_id, pk, a, b, c, d, e, f) VALUES {values}");
        assert_eq!(support::tags(&client.query(&insert).await), b"CZ");
    }
    assert_eq!(support::rows(&client.query("SELECT COUNT(*) FROM first_load").await), vec![vec![Some(b"8000".to_vec())]]);
    let create = format!("CREATE TABLE next_load{columns}");
    let frames = tokio::time::timeout(std::time::Duration::from_secs(30), client.query(&create)).await.unwrap();
    assert_eq!(support::tags(&frames), b"CZ");
    drop(client);
    running.stop().await;
}
