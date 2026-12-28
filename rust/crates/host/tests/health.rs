#![recursion_limit = "256"]

use std::{sync::Arc, time::Duration};
use rtdb_budget::memory::MemoryBudget;
use rtdb_host::health::{HealthConfig, HealthDriver};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn probe_listener_serves_only_three_public_checks_and_joins_idle_connections() {
    let config = HealthConfig { drain_timeout: Duration::from_millis(100), ..Default::default() };
    let network = Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()));
    let (health, driver) = HealthDriver::bind(config, network.as_ref(), MemoryBudget::new(1 << 20), &CancellationToken::new()).await.unwrap();
    let task = tokio::spawn(driver.run());
    let base = format!("http://{}", health.address());
    let endpoint = rtdb_outbound::InfrastructureEndpoint::new(&base, None).unwrap();
    let grant = rtdb_outbound::Infrastructure::new(network, vec![endpoint], None).unwrap();
    let client = rtdb_outbound::HttpClient::new(grant, MemoryBudget::new(1 << 20));
    let send = |method, path: &str, credential: Option<&str>| {
        let mut request = http::Request::builder().method(method).uri(format!("{base}/{path}"));
        if let Some(credential) = credential {
            request = request.header(http::header::AUTHORIZATION, credential);
        }
        client.send(request.body(bytes::Bytes::new()).unwrap(),
            rtdb_outbound::NonZeroTimeout::from_secs(2).unwrap(), std::num::NonZeroUsize::new(1 << 20).unwrap())
    };
    for (path, body) in [("ready", "Ready."), ("alive", "Alive."), ("started", "Started.")] {
        let response = send(http::Method::GET, &format!("healthz/{path}"), None).await.unwrap();
        assert_eq!(response.status(), 200);
        assert!(response.headers().keys().all(|header| !header.as_str().starts_with("x-rtdb-")));
        assert_eq!(String::from_utf8(response.into_body().to_vec()).unwrap(), body);
    }
    for path in ["metrics", "metrics?db=rtdb", "healthz", "healthz/ready/", "healthz/status", "system", "system/unrecognized", "missing"] {
        for credential in [None, Some("Basic cnRkYjpzZWNyZXQ=")] {
            let response = send(http::Method::GET, path, credential).await.unwrap();
            assert_eq!(response.status(), 404, "{path}");
            assert_eq!(String::from_utf8(response.into_body().to_vec()).unwrap(), "Not found");
        }
    }
    assert_eq!(send(http::Method::POST, "healthz/ready", None).await.unwrap().status(), 405);
    for credential in [None, Some("Basic cnRkYjpzZWNyZXQ=")] {
        let response = send(http::Method::POST, "system/finish-block?db=rtdb", credential).await.unwrap();
        assert_eq!(response.status(), 404);
        assert_eq!(String::from_utf8(response.into_body().to_vec()).unwrap(), "Not found");
    }
    let idle = tokio::net::TcpStream::connect(health.address().as_tcp().unwrap()).await.unwrap();
    health.shutdown();
    tokio::time::timeout(Duration::from_secs(5), task).await.unwrap().unwrap().unwrap();
    drop(idle);
    assert!(tokio::net::TcpStream::connect(health.address().as_tcp().unwrap()).await.is_err());
}

#[tokio::test]
async fn probe_bind_refuses_an_occupied_port() {
    let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = HealthConfig { address: occupied.local_addr().unwrap().into(), ..Default::default() };
    let network = rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic());
    assert!(HealthDriver::bind(config, &network, MemoryBudget::new(1 << 20), &CancellationToken::new()).await.is_err());
}
