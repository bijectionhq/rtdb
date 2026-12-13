#![recursion_limit = "256"]

use std::time::Duration;
use rtdb_host::{HostedOptions, ServerDriver, ServerHandle, config::NodeConfiguration};
use rtdb_value::error::Result;
use tokio::net::TcpStream;

async fn open(config: NodeConfiguration) -> Result<(ServerHandle, ServerDriver)> {
    open_with_allocation(config, 128 * 1024 * 1024).await
}

async fn open_with_allocation(config: NodeConfiguration, limit: usize) -> Result<(ServerHandle, ServerDriver)> {
    let memory = rtdb_budget::memory::MemoryBudget::new(config.node_options(limit)?.execution_memory_bytes);
    ServerDriver::open_hosted_application(config, limit, memory, HostedOptions::default(), rtdb_session::portable::SessionStateKeyring::new(rtdb_session::portable::SessionStateKey::new(1, [0x53; 32])), rtdb_effects::system::effects(), std::sync::Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()))).await
}

#[tokio::test]
async fn placed_replay_slots_follow_the_runtime_execution_budget() {
    use rtdb_database::attached::{LocalAttachments, placed_opens_for};

    let mut previous = 0;
    for allocation in [128 << 20, 2 << 30] {
        let config = NodeConfiguration::from_yaml_with_environment(
            "server: null\nflightSql: null\nhealthz: null", &|_| None, false, std::time::UNIX_EPOCH,
        ).unwrap();
        let (server, driver) = open_with_allocation(config, allocation).await.unwrap();
        let node = server.node();
        let expected = placed_opens_for(node.memory().limit_bytes() as u64);
        assert!(expected > previous);
        assert_eq!(node.open_utilization(), 0.0);
        let permits: Vec<_> = (0..expected).map(|_| node.try_reserve_attachment_open().unwrap().unwrap()).collect();
        assert!(node.try_reserve_attachment_open().unwrap().is_none());
        assert_eq!(node.open_utilization(), 1.0);
        drop(permits);
        assert_eq!(node.open_utilization(), 0.0);
        previous = expected;
        driver.close_without_run().await.unwrap();
    }
}

#[test]
fn a_funded_receiver_clock_is_no_longer_configurable() {
    let config = NodeConfiguration::from_yaml_with_environment(
        "fundedReceiverClock: { installationFile: /etc/rtdb/site-receiver-clock.json }", &|_| None, false, std::time::UNIX_EPOCH,
    );
    assert!(config.is_err());
}

#[tokio::test]
async fn client_listeners_refuse_to_start_without_authentication_configuration() {
    let config = NodeConfiguration::from_yaml_with_environment(
        include_str!("../../../release/default.yaml"), &|_| None, false, std::time::UNIX_EPOCH,
    ).unwrap();
    let refused = open(config).await.err().unwrap();
    assert_eq!(refused.code, rtdb_host::errors::INVALID_NODE_CONFIG);
    assert!(refused.message.as_deref().unwrap().contains("RTDB_PASSWORD"));
}

#[tokio::test]
async fn insecure_local_root_refuses_non_loopback_client_listeners() {
    for listeners in [
        "server: {host: 0.0.0.0}\nflightSql: null",
        "server: {host: '::', port: -1, readOnlyPort: 0}\nflightSql: null",
        "server: null\nflightSql: {host: '*'}",
        "server: null\nflightSql: {host: localhost}",
    ] {
        let config = NodeConfiguration::from_yaml_with_environment(
            &format!("authn: !SingleRootUser {{insecureLocal: true}}\n{listeners}"), &|_| None, false, std::time::UNIX_EPOCH,
        ).unwrap();
        let refused = open(config).await.err().unwrap();
        assert_eq!(refused.code, rtdb_host::errors::INVALID_NODE_CONFIG);
        assert!(refused.message.as_deref().unwrap().contains("loopback"));
    }
}

#[tokio::test]
async fn production_composition_binds_drives_and_joins_all_listeners() {
    let config = NodeConfiguration::from_yaml_with_environment("server: {port: 0, readOnlyPort: 0}\nflightSql: {port: 0}\nhealthz: {port: 0}\nauthn: !SingleRootUser {insecureLocal: true}", &|_| None, false, std::time::UNIX_EPOCH).unwrap();
    let (server, driver) = open(config).await.unwrap();
    let addresses = server.addresses().clone();
    let task = tokio::spawn(driver.run());
    let network = rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic());
    let mut health = rtdb_net::Network::dial(&network, addresses.health.as_ref().unwrap(), Duration::from_secs(2)).await.unwrap();
    tokio::io::AsyncWriteExt::write_all(&mut health, b"GET /healthz/ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.unwrap();
    let mut response = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut health, &mut response).await.unwrap();
    assert!(response.starts_with(b"HTTP/1.1 200"));
    let mut health = rtdb_net::Network::dial(&network, addresses.health.as_ref().unwrap(), Duration::from_secs(2)).await.unwrap();
    tokio::io::AsyncWriteExt::write_all(&mut health, b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic cnRkYjpzZWNyZXQ=\r\nConnection: close\r\n\r\n").await.unwrap();
    let mut response = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut health, &mut response).await.unwrap();
    assert!(response.starts_with(b"HTTP/1.1 401"));
    let idle = TcpStream::connect(addresses.pgwire.as_ref().unwrap().as_tcp().unwrap()).await.unwrap();
    let read_only = TcpStream::connect(addresses.read_only_pgwire.as_ref().unwrap().as_tcp().unwrap()).await.unwrap();
    server.shutdown();
    tokio::time::timeout(Duration::from_secs(10), task).await.unwrap().unwrap().unwrap();
    for address in [addresses.pgwire, addresses.read_only_pgwire, addresses.flight_sql, addresses.health].into_iter().flatten() { assert!(TcpStream::connect(address.as_tcp().unwrap()).await.is_err()); }
    assert!(server.node().cancellation().is_cancelled());
    drop((idle, read_only));
}

#[tokio::test]
async fn flight_sql_accepts_the_upstream_wildcard_host() {
    let yaml = "server: null\nflightSql: {host: '*', port: 0}\nauthn: !UserList {users: {}, rules: [], grants: {}}";
    let config = NodeConfiguration::from_yaml_with_environment(yaml, &|_| None, false, std::time::UNIX_EPOCH).unwrap();
    let (server, driver) = open(config).await.unwrap();
    let address = server.addresses().flight_sql.as_ref().unwrap().as_tcp().unwrap();
    assert_eq!(address.ip(), std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));
    assert_ne!(address.port(), 0);
    driver.close_without_run().await.unwrap();
}

#[tokio::test]
async fn bind_failure_drops_previously_opened_listeners_without_starting_node_tasks() {
    let directory = tempfile::tempdir().unwrap();
    let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = occupied.local_addr().unwrap().port();
    let config = NodeConfiguration::from_yaml_with_environment(&format!("server: {{port: 0}}\nflightSql: null\nhealthz: {{port: {port}}}\nauthn: !SingleRootUser {{insecureLocal: true}}\ndiskCache: {{path: {}, maxSizeBytes: 12345}}", directory.path().display()), &|_| None, false, std::time::UNIX_EPOCH).unwrap();
    assert!(open(config).await.is_err());
    assert!(TcpStream::connect(occupied.local_addr().unwrap()).await.is_ok());
    let cache = rtdb_read_tiers::DiskCache::open(directory.path(), 12345, rtdb_budget::memory::MemoryBudget::new(1 << 20), std::sync::Arc::clone(rtdb_effects::system::effects().monotonic())).unwrap(); cache.close_and_wait().await;
}

#[tokio::test]
async fn closing_without_run_releases_bound_listeners_and_resource_owners() {
    let directory = tempfile::tempdir().unwrap();
    let yaml = format!("server: {{port: 0}}\nflightSql: {{port: 0}}\nhealthz: null\nauthn: !SingleRootUser {{insecureLocal: true}}\ndiskCache: {{path: {}, maxSizeBytes: 12345}}", directory.path().display());
    let config = NodeConfiguration::from_yaml_with_environment(&yaml, &|_| None, false, std::time::UNIX_EPOCH).unwrap();
    let (server, driver) = open(config).await.unwrap(); let addresses = server.addresses().clone();
    driver.close_without_run().await.unwrap(); assert!(server.node().cancellation().is_cancelled());
    for address in [addresses.pgwire, addresses.flight_sql].into_iter().flatten() { assert!(TcpStream::connect(address.as_tcp().unwrap()).await.is_err()); }
    drop(server);
    let cache = rtdb_read_tiers::DiskCache::open(directory.path(), 12345, rtdb_budget::memory::MemoryBudget::new(1 << 20), std::sync::Arc::clone(rtdb_effects::system::effects().monotonic())).unwrap(); cache.close_and_wait().await;
}

#[tokio::test]
async fn configured_disk_cache_is_opened_and_registered_without_remote_storage() {
    use rtdb_observe::{CatalogMetric, CatalogMetrics};
    let directory = tempfile::tempdir().unwrap();
    let yaml = format!("server: null\nflightSql: null\nhealthz: null\ndiskCache: {{path: {}, maxSizeBytes: 12345}}", directory.path().display());
    let config = NodeConfiguration::from_yaml_with_environment(&yaml, &|_| None, false, std::time::UNIX_EPOCH).unwrap();
    let (server, driver) = open(config).await.unwrap();
    let metrics = server.metrics().metrics().unwrap();
    assert!(metrics.rows().iter().any(|metric| matches!(metric, CatalogMetric::Gauge { name, value, .. } if name == "disk-cache.maxSizeBytes" && *value == 12345.0)));
    drop(metrics);
    let task = tokio::spawn(driver.run());
    server.shutdown();
    task.await.unwrap().unwrap();
}
