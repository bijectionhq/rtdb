use std::sync::Arc;
use std::time::Duration;

use rtdb_budget::kernel::{DatabaseId, KeyName};
use rtdb_keys::{GenerationState, KeyService};

use super::{MEMORY_CELL, MemoryMedia};
use crate::driver::HostExit;
use crate::providers::Keys;
use crate::spec::{NodeSections, ProcessSpec, Role};

fn media() -> MemoryMedia {
    MemoryMedia::new(rtdb_effects::system::effects()).unwrap()
}

#[tokio::test]
async fn a_process_over_memory_media_is_a_node_of_the_memory_cell_whose_keeper_boundary_presents_its_key() {
    let media = media();
    let providers = media.providers("pool-a").await.unwrap();
    assert_eq!(providers.identity.scope().cell.as_str(), MEMORY_CELL);
    assert_eq!(providers.identity.scope().pool(), "pool-a");
    assert_eq!(providers.log.port.key(), providers.identity.key().digest());
    assert!(matches!(providers.domain.storage.keys, Keys::Retiring(_)), "a node disposes of its databases' key series");
}

#[tokio::test]
async fn processes_over_one_memory_media_share_registers_objects_and_keys_under_distinct_identities() {
    let media = media();
    let one = media.providers("pool-a").await.unwrap();
    let two = media.providers("pool-a").await.unwrap();
    assert_ne!(one.identity.node(), two.identity.node());
    assert!(Arc::ptr_eq(&one.registers, &two.registers));
    let generation = KeyName { domain: DatabaseId([3; 32]), generation: 1 };
    one.domain.storage.keys.service().create(generation).await.unwrap();
    assert_eq!(two.domain.storage.keys.service().state(generation).await.unwrap(), GenerationState::Live);
}

#[tokio::test]
async fn a_node_assembled_over_memory_media_serves_and_drains_on_shutdown() {
    let media = media();
    let providers = media.providers("pool-a").await.unwrap();
    let configuration = crate::config::NodeConfiguration::from_yaml_with_environment(
        "server: {port: 0}\nflightSql: null\nhealthz: null\ncompactor: {threads: 0}\n\
         domainStorage: {domain: memory, keyService: {files: /memory-media-hold-no-files}}",
        &|_| None, false, std::time::UNIX_EPOCH,
    ).unwrap();
    let allocation_limit_bytes = 512 << 20;
    let memory = crate::command::execution_memory(&configuration, allocation_limit_bytes).unwrap();
    let cache = tempfile::tempdir().unwrap();
    let spec = ProcessSpec { role: Role::Node(NodeSections {
        configuration, allocation_limit_bytes, memory,
        limits: media.limits(),
        scale: rtdb_log::keeper::Scale::default(),
        peer: "127.0.0.1:0".parse().unwrap(),
        client: "127.0.0.1:0".parse().unwrap(),
        advertise_host: None,
        peer_cache: None,
        cache_dir: cache.path().to_owned(),
        local_compaction: true,
        agent: rtdb_cell::agent::AgentOptions::default(),
        history_policy: rtdb_cell::records::HistoryPolicy::default(),
    }) };
    let (handle, driver) = crate::assemble::assemble(spec, providers).await.unwrap();
    let mut lifecycle = handle.lifecycle();
    let run = tokio::spawn(driver.run());
    let addresses = tokio::time::timeout(Duration::from_secs(30), lifecycle.serving()).await.unwrap().unwrap();
    assert!(addresses.peer.is_some());
    handle.shutdown();
    assert_eq!(lifecycle.stopped().await, HostExit::Drained);
    run.await.unwrap().unwrap();
}
