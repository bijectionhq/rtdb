use std::time::Duration;
use rtdb_host::{PlacedOptions, ServerDriver, ServerHandle, config::NodeConfiguration};
use rtdb_value::error::Result;
use tokio::net::TcpStream;

async fn open(config: NodeConfiguration) -> Result<(ServerHandle, ServerDriver)> {
    let limit = 128 * 1024 * 1024;
    let memory = rtdb_budget::memory::MemoryBudget::new(config.node_options(limit)?.execution_memory_bytes);
    ServerDriver::open_placed_application(config, limit, memory, PlacedOptions::default(), rtdb_host::process_runtime::process_clock()).await
}

#[test]
fn a_funded_receiver_clock_is_no_longer_configurable() {
    let config = NodeConfiguration::from_yaml_with_environment(
        "fundedReceiverClock: { installationFile: /etc/rtdb/site-receiver-clock.json }", &|_| None, false, std::time::UNIX_EPOCH,
    );
    assert!(config.is_err());
}

#[tokio::test]
async fn production_composition_binds_drives_and_joins_all_listeners() {
    let config = NodeConfiguration::from_yaml_with_environment("server: {port: 0, readOnlyPort: 0}\nflightSql: {port: 0}\nhealthz: {port: 0}", &|_| None, false, std::time::UNIX_EPOCH).unwrap();
    let (server, driver) = open(config).await.unwrap();
    let addresses = server.addresses().clone();
    let task = tokio::spawn(driver.run());
    let response = reqwest::get(format!("http://{}/healthz/ready", addresses.health.unwrap())).await.unwrap();
    assert_eq!(response.status(), 200);
    let idle = TcpStream::connect(addresses.pgwire.unwrap()).await.unwrap();
    let read_only = TcpStream::connect(addresses.read_only_pgwire.unwrap()).await.unwrap();
    server.shutdown();
    tokio::time::timeout(Duration::from_secs(10), task).await.unwrap().unwrap().unwrap();
    for address in [addresses.pgwire, addresses.read_only_pgwire, addresses.flight_sql, addresses.health].into_iter().flatten() { assert!(TcpStream::connect(address).await.is_err()); }
    assert!(server.node().cancellation().is_cancelled());
    drop((idle, read_only));
}

#[tokio::test]
async fn flight_sql_accepts_the_upstream_wildcard_host() {
    let yaml = "server: null\nflightSql: {host: '*', port: 0}";
    let config = NodeConfiguration::from_yaml_with_environment(yaml, &|_| None, false, std::time::UNIX_EPOCH).unwrap();
    let (server, driver) = open(config).await.unwrap();
    let address = server.addresses().flight_sql.unwrap();
    assert_eq!(address.ip(), std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));
    assert_ne!(address.port(), 0);
    driver.close_without_run().await.unwrap();
}

#[tokio::test]
async fn bind_failure_drops_previously_opened_listeners_without_starting_node_tasks() {
    let directory = tempfile::tempdir().unwrap();
    let occupied = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = occupied.local_addr().unwrap().port();
    let config = NodeConfiguration::from_yaml_with_environment(&format!("server: {{port: 0}}\nflightSql: null\nhealthz: {{port: {port}}}\ndiskCache: {{path: {}, maxSizeBytes: 12345}}", directory.path().display()), &|_| None, false, std::time::UNIX_EPOCH).unwrap();
    assert!(open(config).await.is_err());
    assert!(TcpStream::connect(occupied.local_addr().unwrap()).await.is_ok());
    let cache = rtdb_unit_store::disk_cache::DiskCache::open(directory.path(), 12345, rtdb_budget::memory::MemoryBudget::new(1 << 20), &rtdb_metrics::ProcessClock).unwrap(); cache.close_and_wait().await;
}

#[tokio::test]
async fn closing_without_run_releases_bound_listeners_and_resource_owners() {
    let directory = tempfile::tempdir().unwrap();
    let yaml = format!("server: {{port: 0}}\nflightSql: {{port: 0}}\nhealthz: null\ndiskCache: {{path: {}, maxSizeBytes: 12345}}", directory.path().display());
    let config = NodeConfiguration::from_yaml_with_environment(&yaml, &|_| None, false, std::time::UNIX_EPOCH).unwrap();
    let (server, driver) = open(config).await.unwrap(); let addresses = server.addresses().clone();
    driver.close_without_run().await.unwrap(); assert!(server.node().cancellation().is_cancelled());
    for address in [addresses.pgwire, addresses.flight_sql].into_iter().flatten() { assert!(TcpStream::connect(address).await.is_err()); }
    drop(server);
    let cache = rtdb_unit_store::disk_cache::DiskCache::open(directory.path(), 12345, rtdb_budget::memory::MemoryBudget::new(1 << 20), &rtdb_metrics::ProcessClock).unwrap(); cache.close_and_wait().await;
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
