use std::time::Duration;

use crate::assemble::assemble;
use crate::config::NodeConfiguration;
use crate::memory::MemoryMedia;
use crate::spec::{NodeSections, ProcessSpec, Role};
use rtdb_database::serving::ServingRole;
use rtdb_wire::analytical::AnalyticalSettings;

fn node_spec_from_yaml(media: &MemoryMedia, cache: &std::path::Path, yaml: &str) -> ProcessSpec {
    let configuration = NodeConfiguration::from_engine(crate::config::yaml::parse_yaml(yaml).unwrap(), std::time::UNIX_EPOCH).unwrap();
    let allocation_limit_bytes = 256 << 20;
    let memory = configuration.execution_memory(allocation_limit_bytes).unwrap();
    ProcessSpec {
        probe: None,
        role: Role::Node(NodeSections {
            configuration,
            allocation_limit_bytes,
            memory,
            limits: media.limits(),
            peer: "127.0.0.1:0".parse().unwrap(),
            client: "127.0.0.1:0".parse().unwrap(),
            local: None,
            advertise_host: None,
            cache_dir: cache.to_owned(),
            local_compaction: true,
            drain_within: Duration::from_secs(5),
            agent: rtdb_cell::agent::AgentOptions::default(),
            history_policy: rtdb_cell_registers::records::HistoryPolicy::default(),
            pool_class: None,
            max_nodes: None,
            follower_read_target: None,
        }),
    }
}

#[tokio::test]
async fn stateless_analytical_node_starts_without_writer_tenure_and_coordinator_syncs_directory() {
    let media = MemoryMedia::new(rtdb_effects::system::effects()).unwrap();
    let (control_handle, control_driver) =
        assemble(media.embedded_control_spec(), media.control_providers().await.unwrap()).await.unwrap();
    let control_task = tokio::spawn(control_driver.run());
    let mut control_life = control_handle.lifecycle();
    let _ = tokio::time::timeout(Duration::from_secs(10), control_life.serving()).await.unwrap().unwrap();

    let coord_cache = tempfile::tempdir().unwrap();
    let reader_cache = tempfile::tempdir().unwrap();

    let coord_spec = node_spec_from_yaml(
        &media,
        coord_cache.path(),
        "compactor: {threads: 0}\nauthn: !SingleRootUser {insecureLocal: true}\nanalytical: {mode: read_write, parallelSlices: 2}",
    );
    let coord_providers = media.providers("analytics").await.unwrap();
    let (coord_handle, coord_driver) = assemble(coord_spec, coord_providers).await.unwrap();
    let coord_task = tokio::spawn(coord_driver.run());
    let mut coord_life = coord_handle.lifecycle();
    let _ = tokio::time::timeout(Duration::from_secs(10), coord_life.serving()).await.unwrap().unwrap();
    assert!(coord_handle.has_writer_agent());
    let coord_server = coord_handle.server().expect("coordinator server handle");
    assert_eq!(coord_server.node().serving_role(), ServingRole::ReadWrite);
    assert!(coord_server.analytical_directory().is_some());

    let reader_yaml =
        "authn: !SingleRootUser {insecureLocal: true}\nanalytical: {mode: stateless_reader, analyticalMemoryBytes: 33554432}";
    let reader_spec = node_spec_from_yaml(&media, reader_cache.path(), reader_yaml);
    let as_member = node_spec_from_yaml(&media, reader_cache.path(), reader_yaml);
    assert_eq!(
        assemble(as_member, media.providers("analytics").await.unwrap()).await.err().map(|error| error.code),
        Some(rtdb_cell_registers::errors::CERTIFICATE_ROLE),
        "a member certificate cannot start a stateless analytical node",
    );
    let reader_providers = media.analytical_providers("analytics").await.unwrap();
    let (reader_handle, reader_driver) = assemble(reader_spec, reader_providers).await.unwrap();
    let reader_task = tokio::spawn(reader_driver.run());
    let mut reader_life = reader_handle.lifecycle();
    let _ = tokio::time::timeout(Duration::from_secs(10), reader_life.serving()).await.unwrap().unwrap();

    assert!(!reader_handle.has_writer_agent(), "stateless reader starts no writer tenure agent");
    let reader_server = reader_handle.server().expect("stateless reader server handle");
    assert_eq!(reader_server.node().serving_role(), ServingRole::StatelessAnalytical);
    assert!(reader_server.node().stateless_analytical().is_some());
    let reader_transport = reader_server.flight_transport().expect("stateless reader Flight SQL transport");
    assert_eq!(
        reader_transport.analytical,
        AnalyticalSettings::StatelessReader { analytical_memory_bytes: 33_554_432 },
    );
    let attach_err = reader_handle
        .attach("analytics_db")
        .await
        .err()
        .expect("stateless analytical node must refuse attach");
    assert_eq!(attach_err.code, crate::errors::ATTACH_ROLE);

    let directory = coord_server.analytical_directory().expect("coordinator AnalyticalReaderDirectory");
    let mut watch = directory.watch();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if watch.borrow().endpoints.iter().any(|endpoint| endpoint.is_eligible()) {
                return;
            }
            if watch.changed().await.is_err() {
                panic!("analytical directory watch closed before discovering stateless reader");
            }
        }
    }).await.unwrap();
    let live_endpoints = crate::runtime::resolved_analytical_endpoints(&[], Some(directory));
    assert!(!live_endpoints.is_empty());
    let router = coord_server.analytical_router().expect("coordinator live AnalyticalEndpointRouter");
    assert!(router.eligible_count() >= 1);
    assert!(!router.assign_slice_uris(rtdb_storage_encoding::coord::DatabaseId([1; 16]), 2).is_empty());

    reader_handle.shutdown();
    coord_handle.shutdown();
    control_handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(10), reader_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(10), coord_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(10), control_task).await;
}
