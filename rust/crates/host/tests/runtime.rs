#![recursion_limit = "256"]

use std::time::Duration;
use rtdb_host::{HostedOptions, ServerDriver, ServerHandle, config::NodeConfiguration};
use rtdb_value::error::Result;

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
        let config = NodeConfiguration::from_engine(rtdb_host::config::yaml::parse_yaml("authn: !UserList {users: {}, rules: [], grants: {}}").unwrap(), std::time::UNIX_EPOCH).unwrap();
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
    let config = NodeConfiguration::from_engine(rtdb_host::config::yaml::parse_yaml("fundedReceiverClock: { installationFile: /etc/rtdb/site-receiver-clock.json }").unwrap(), std::time::UNIX_EPOCH);
    assert!(config.is_err());
}

#[tokio::test]
async fn client_services_refuse_to_start_without_authentication_configuration() {
    let config = NodeConfiguration::from_engine(rtdb_host::config::yaml::parse_yaml("{}").unwrap(), std::time::UNIX_EPOCH).unwrap();
    let refused = open(config).await.err().unwrap();
    assert_eq!(refused.code, rtdb_host::errors::INVALID_NODE_CONFIG);
    assert!(refused.message.as_deref().unwrap().contains("authn"));
}

#[tokio::test]
async fn production_composition_opens_client_services_without_sockets() {
    let config = NodeConfiguration::from_engine(rtdb_host::config::yaml::parse_yaml("authn: !SingleRootUser {insecureLocal: true}").unwrap(), std::time::UNIX_EPOCH).unwrap();
    let (server, driver) = open(config).await.unwrap();
    assert!(server.pgwire().is_some() && server.grpc().is_some() && server.flight().is_some());
    let task = tokio::spawn(driver.run());
    server.shutdown();
    tokio::time::timeout(Duration::from_secs(10), task).await.unwrap().unwrap().unwrap();
    assert!(server.node().cancellation().is_cancelled());
}

#[tokio::test]
async fn closing_without_run_releases_resource_owners() {
    let directory = tempfile::tempdir().unwrap();
    let yaml = format!("authn: !SingleRootUser {{insecureLocal: true}}\ndiskCache: {{path: {}, maxSizeBytes: 12345}}", directory.path().display());
    let config = NodeConfiguration::from_engine(rtdb_host::config::yaml::parse_yaml(&yaml).unwrap(), std::time::UNIX_EPOCH).unwrap();
    let (server, driver) = open(config).await.unwrap();
    driver.close_without_run().await.unwrap(); assert!(server.node().cancellation().is_cancelled());
    drop(server);
    let cache = rtdb_read_tiers::DiskCache::open(directory.path(), 12345, rtdb_budget::memory::MemoryBudget::new(1 << 20), std::sync::Arc::clone(rtdb_effects::system::effects().monotonic())).unwrap(); cache.close_and_wait().await;
}

#[tokio::test]
async fn configured_disk_cache_is_opened_and_registered_without_remote_storage() {
    use rtdb_observe::{CatalogMetric, CatalogMetrics};
    let directory = tempfile::tempdir().unwrap();
    let yaml = format!("authn: !UserList {{users: {{}}, rules: [], grants: {{}}}}\ndiskCache: {{path: {}, maxSizeBytes: 12345}}", directory.path().display());
    let config = NodeConfiguration::from_engine(rtdb_host::config::yaml::parse_yaml(&yaml).unwrap(), std::time::UNIX_EPOCH).unwrap();
    let (server, driver) = open(config).await.unwrap();
    let metrics = server.metrics().metrics().unwrap();
    assert!(metrics.rows().iter().any(|metric| matches!(metric, CatalogMetric::Gauge { name, value, .. } if name == "disk-cache.maxSizeBytes" && *value == 12345.0)));
    drop(metrics);
    let task = tokio::spawn(driver.run());
    server.shutdown();
    task.await.unwrap().unwrap();
}
