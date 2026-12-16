#![recursion_limit = "256"]
#![allow(dead_code)]

#[path = "../tests/fixtures/mod.rs"]
mod fixtures;
#[path = "../tests/wire_support/mod.rs"]
mod support;

fn main() {
    tokio::runtime::Builder::new_multi_thread()
        .thread_stack_size(rtdb_host::process_runtime::WORKER_STACK_BYTES)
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
    let running = support::Running::start_with_databases(
        rtdb_pgwire::ServerConfig::default(), front, authentication, None, |_| {}, isolated,
    ).await;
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
    tokio::signal::ctrl_c().await.expect("wait for fixture shutdown");
    running.stop().await;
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
        users: [("rtdb".into(), PasswordHash::BCrypt(password_hash))].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [("rtdb".into(), [("rtdb".into(), grant)].into())].into(),
    };
    let tls = serde_json::json!({"certificate": cert.der().as_ref(), "password": password});
    (support::Front::Tls(Arc::new(config)), authentication, tls)
}
