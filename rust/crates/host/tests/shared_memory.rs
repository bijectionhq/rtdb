#![recursion_limit = "256"]

use std::sync::Arc;
use rtdb_budget::memory::MemoryBudget;
use rtdb_host::{HostedOptions, ServerDriver, config::NodeConfiguration};

#[tokio::test]
async fn embedded_startup_keeps_the_supplied_execution_budget() {
    let config = NodeConfiguration::from_engine(rtdb_host::config::yaml::parse_yaml("nodeId: shared-memory-test\nauthn: !UserList {users: {}, rules: [], grants: {}}\n").unwrap(), std::time::UNIX_EPOCH).unwrap();
    let total = 128 * 1024 * 1024;
    let memory = MemoryBudget::new(config.node_options(total).unwrap().execution_memory_bytes);
    let retained_config = memory.reserve(65_536).unwrap();
    let (handle, driver) = ServerDriver::open_hosted_application(config, total, Arc::clone(&memory), HostedOptions::default(), rtdb_session::portable::SessionStateKeyring::new(rtdb_session::portable::SessionStateKey::new(1, [0x53; 32])), rtdb_effects::system::effects(), Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()))).await.unwrap();
    assert!(Arc::ptr_eq(handle.node().memory(), &memory));
    handle.shutdown();
    driver.run().await.unwrap();
    drop(handle); drop(retained_config);
    assert_eq!(memory.used_bytes(), 0);
}

#[tokio::test]
async fn supplied_execution_budget_must_match_the_process_cache_split() {
    let config = NodeConfiguration::from_engine(rtdb_host::config::yaml::parse_yaml("authn: !UserList {users: {}, rules: [], grants: {}}").unwrap(), std::time::UNIX_EPOCH).unwrap();
    let result = ServerDriver::open_hosted_application(config, 128 * 1024 * 1024, MemoryBudget::new(128 * 1024 * 1024), HostedOptions::default(), rtdb_session::portable::SessionStateKeyring::new(rtdb_session::portable::SessionStateKey::new(1, [0x53; 32])), rtdb_effects::system::effects(), Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()))).await;
    assert!(matches!(result, Err(error) if error.code.name == "rtdb.server/invalid-memory-budget"));
}
