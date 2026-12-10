use std::sync::Arc;
use std::time::Duration;

use {rtdb_value::coord::SpaceId, rtdb_keys::names::KeyName};
use rtdb_keys::GenerationState;
use rtdb_store::register::Cell;
use rtdb_value::error::AnomalyCategory;

use super::{MEMORY_CELL, MemoryMedia};
use crate::assemble::assemble;
use crate::driver::HostExit;
use crate::providers::{Keys, Providers, WorkerProviders};
use crate::spec::{ControlSections, IngressSections, NodeSections, ProcessSpec, Role, WorkerSections};

fn media() -> MemoryMedia {
    MemoryMedia::new(rtdb_effects::system::effects()).unwrap()
}

#[tokio::test]
async fn embedded_node_spec_uses_memory_limits_and_disables_client_services() {
    let media = media();
    let cache_dir = std::path::Path::new("ephemeral-cache");
    let allocation_limit = 256 << 20;
    let spec = media.embedded_node_spec(cache_dir, allocation_limit, std::time::UNIX_EPOCH).unwrap();
    let Role::Node(node) = spec.role else { panic!("expected embedded node") };
    assert_eq!(node.allocation_limit_bytes, allocation_limit);
    assert_eq!(node.limits.quiet_ms(), media.limits().quiet_ms());
    assert_eq!(node.cache_dir, cache_dir);
    assert!(node.configuration.server.is_none());
    assert!(node.configuration.flight_sql.is_none());
    assert!(node.configuration.health.is_none());
    assert_eq!(node.peer, std::net::SocketAddr::from(([127, 0, 0, 1], 0)));
    assert_eq!(node.client, node.peer);
    assert_eq!(node.shard_home, crate::spec::ShardHome::Local);
}

fn minimal_configuration() -> crate::config::NodeConfiguration {
    crate::config::NodeConfiguration::from_yaml_with_environment(
        "server: {port: 0}\nflightSql: null\nhealthz: null\ncompactor: {threads: 0}",
        &|_| None, false, std::time::UNIX_EPOCH,
    ).unwrap()
}

#[tokio::test]
async fn a_process_over_memory_media_is_a_node_of_the_memory_cell_whose_keeper_boundary_presents_its_key() {
    let media = media();
    let Providers::Node(providers) = media.providers("pool-a").await.unwrap() else {
        panic!("expected node providers");
    };
    assert_eq!(providers.identity.scope().cell.as_str(), MEMORY_CELL);
    assert_eq!(providers.identity.scope().pool(), "pool-a");
    assert_eq!(providers.log.port.key(), providers.identity.key().digest());
    assert!(matches!(providers.domain.storage.keys, Keys::Retiring(_)), "a node disposes of its databases' key series");
}

#[tokio::test]
async fn processes_over_one_memory_media_share_registers_objects_and_keys_under_distinct_identities() {
    let media = media();
    let Providers::Node(one) = media.providers("pool-a").await.unwrap() else { panic!("expected node") };
    let Providers::Node(two) = media.providers("pool-a").await.unwrap() else { panic!("expected node") };
    assert_ne!(one.identity.node(), two.identity.node());
    let shared = rtdb_store::register::RegisterStore::new(one.registers.clone());
    shared.create("probe", &b"x"[..]).await.unwrap();
    assert!(rtdb_store::register::RegisterStore::new(two.registers.clone()).get_tagged("probe").await.unwrap().is_some());
    let generation = KeyName { space: SpaceId([3; 32]), generation: 1 };
    one.domain.storage.keys.service().create(generation).await.unwrap();
    assert_eq!(two.domain.storage.keys.service().state(generation).await.unwrap(), GenerationState::Live);
}

fn node_spec(media: &MemoryMedia, cache: &std::path::Path) -> ProcessSpec {
    let configuration = minimal_configuration();
    let allocation_limit_bytes = 512 << 20;
    let memory = configuration.execution_memory(allocation_limit_bytes).unwrap();
    ProcessSpec { role: Role::Node(NodeSections {
        configuration, allocation_limit_bytes, memory,
        limits: media.limits(),
        scale: rtdb_log::keeper::Scale::default(),
        peer: "127.0.0.1:0".parse().unwrap(),
        client: "127.0.0.1:0".parse().unwrap(),
        advertise_host: None,
        peer_cache: None,
        cache_dir: cache.to_owned(),
        local_compaction: true,
        agent: rtdb_cell::agent::AgentOptions::default(),
        history_policy: rtdb_cell::records::HistoryPolicy::default(),
        pool_class: None,
        max_nodes: None,
        follower_read_target: None,
        shard_home: crate::spec::ShardHome::Local,
    }) }
}

#[tokio::test]
async fn a_node_assembled_over_memory_media_serves_and_drains_on_shutdown() {
    let media = media();
    let providers = media.providers("pool-a").await.unwrap();
    let cache = tempfile::tempdir().unwrap();
    let spec = node_spec(&media, cache.path());
    let (handle, driver) = assemble(spec, providers).await.unwrap();
    let mut lifecycle = handle.lifecycle();
    let run = tokio::spawn(driver.run());
    let addresses = tokio::time::timeout(Duration::from_secs(30), lifecycle.serving()).await.unwrap().unwrap();
    use rtdb_net::Network;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let peer = addresses.peer.as_ref().unwrap();
    assert!(peer.as_memory().is_some());
    assert!(addresses.client.as_ref().unwrap().as_memory().is_some());
    let server = handle.server().unwrap();
    let pgwire = server.addresses().pgwire.as_ref().unwrap();
    assert!(pgwire.as_memory().is_some());
    let mut stream = media.network().dial(pgwire, Duration::from_secs(5)).await.unwrap();
    stream.write_all(&[0, 0, 0, 8, 4, 210, 22, 47]).await.unwrap();
    assert_eq!(stream.read_u8().await.unwrap(), b'N');
    drop(stream);
    handle.shutdown();
    assert_eq!(lifecycle.stopped().await, HostExit::Drained);
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_worker_assembled_over_memory_media_serves_with_shared_keys_and_drains_on_shutdown() {
    let media = media();
    let providers = media.worker_providers("pool-a").await.unwrap();
    assert!(matches!(&providers, Providers::Worker(worker) if matches!(worker.storage.keys, Keys::Shared(_))));
    let configuration = minimal_configuration();
    let memory = configuration.execution_memory(256 << 20).unwrap();
    let spec = ProcessSpec {
        role: Role::Worker(WorkerSections {
            configuration,
            memory,
            listen: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            zone: "local".into(),
            peer_cache: None,
            member_ttl: Duration::from_secs(15),
        }),
    };
    let (handle, driver) = assemble(spec, providers).await.unwrap();
    let mut lifecycle = handle.lifecycle();
    let run = tokio::spawn(driver.run());
    let addresses = tokio::time::timeout(Duration::from_secs(10), lifecycle.serving()).await.unwrap().unwrap();
    assert_eq!(addresses.listen.len(), 1);
    assert!(addresses.node.is_some());
    handle.shutdown();
    assert_eq!(lifecycle.stopped().await, HostExit::Drained);
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_follower_certificate_runs_only_a_follower() {
    let media = media();
    let Providers::Follower(follower) = media.follower_providers("pool-a").await.unwrap() else { panic!("expected follower") };
    assert_eq!(follower.identity.role(), rtdb_identity::PoolRole::Follower);
    let Providers::Node(node) = media.providers("pool-a").await.unwrap() else { panic!("expected node") };
    assert_eq!(node.identity.role(), rtdb_identity::PoolRole::Member);
    let as_worker = Providers::Worker(WorkerProviders {
        effects: follower.effects,
        identity: follower.identity,
        certification: follower.certification,
        registers: follower.registers,
        storage: follower.storage,
        network: follower.network,
        observers: follower.observers,
    });
    let configuration = minimal_configuration();
    let memory = configuration.execution_memory(256 << 20).unwrap();
    let spec = ProcessSpec {
        role: Role::Worker(WorkerSections {
            configuration,
            memory,
            listen: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            zone: "local".into(),
            peer_cache: None,
            member_ttl: Duration::from_secs(15),
        }),
    };
    let refused = assemble(spec, as_worker).await.err().unwrap();
    assert_eq!(refused.code, crate::errors::CERTIFICATE_ROLE);
    assert_eq!(refused.category(), AnomalyCategory::Forbidden);
}

#[tokio::test]
async fn a_worker_refuses_retiring_key_providers() {
    let media = media();
    let Providers::Node(node) = media.providers("pool-a").await.unwrap() else { panic!("expected node") };
    let retiring_worker = Providers::Worker(WorkerProviders {
        effects: node.effects,
        identity: node.identity,
        certification: node.certification,
        registers: node.registers,
        storage: node.domain.storage,
        network: node.network,
        observers: node.observers,
    });
    let configuration = minimal_configuration();
    let memory = configuration.execution_memory(256 << 20).unwrap();
    let spec = ProcessSpec {
        role: Role::Worker(WorkerSections {
            configuration,
            memory,
            listen: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            zone: "local".into(),
            peer_cache: None,
            member_ttl: Duration::from_secs(15),
        }),
    };
    let refused = assemble(spec, retiring_worker).await.err().unwrap();
    assert_eq!(refused.code, crate::errors::KEY_RETIREMENT_ROLE);
    assert_eq!(refused.category(), AnomalyCategory::Incorrect);
}

#[tokio::test]
async fn an_ingress_assembled_over_memory_media_holds_no_identity_serves_and_drains() {
    let media = media();
    let providers = media.ingress_providers();
    assert!(matches!(providers, Providers::Ingress(_)));
    let spec = ProcessSpec {
        role: Role::Ingress(IngressSections {
            cell: Cell::new(MEMORY_CELL),
            listeners: vec!["127.0.0.1:0".parse().unwrap(), "127.0.0.1:0".parse().unwrap()],
            options: rtdb_edge::ingress::IngressOptions::default(),
        }),
    };
    let (handle, driver) = assemble(spec, providers).await.unwrap();
    let mut lifecycle = handle.lifecycle();
    let run = tokio::spawn(driver.run());
    let addresses = tokio::time::timeout(Duration::from_secs(10), lifecycle.serving()).await.unwrap().unwrap();
    assert_eq!(addresses.listen.len(), 2);
    assert!(addresses.node.is_none());
    handle.shutdown();
    assert_eq!(lifecycle.stopped().await, HostExit::Drained);
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_control_process_assembled_over_memory_media_serves_and_drains_and_refuses_non_control_pool() {
    let media = media();
    let providers = media.control_providers().await.unwrap();
    let spec = ProcessSpec {
        role: Role::Control(ControlSections {
            listen: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: None,
            assignment_root: None,
            genesis_databases: Vec::new(),
        }),
    };
    let (handle, driver) = assemble(spec, providers).await.unwrap();
    let mut lifecycle = handle.lifecycle();
    let run = tokio::spawn(driver.run());
    let addresses = tokio::time::timeout(Duration::from_secs(10), lifecycle.serving()).await.unwrap().unwrap();
    assert!(addresses.peer.is_some());
    assert!(addresses.node.is_some());
    handle.shutdown();
    assert_eq!(lifecycle.stopped().await, HostExit::Drained);
    run.await.unwrap().unwrap();

    // A control process refuses a certificate outside the cell's control pool.
    let Providers::Node(node) = media.providers("pool-a").await.unwrap() else { panic!("expected node") };
    let non_control = Providers::Control(crate::providers::ControlProviders {
        effects: node.effects,
        identity: node.identity,
        certification: node.certification,
        registers: node.registers,
        network: node.network,
        observers: node.observers,
    });
    let spec = ProcessSpec {
        role: Role::Control(ControlSections {
            listen: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: None,
            assignment_root: None,
            genesis_databases: Vec::new(),
        }),
    };
    let refused = assemble(spec, non_control).await.err().unwrap();
    assert_eq!(refused.code.name, "rtdb.multi/control-pool");
    assert_eq!(refused.category(), AnomalyCategory::Forbidden);
}

#[tokio::test]
async fn control_operator_records_member_accounts_over_cell_v1() {
    use rtdb_adapter_api::{CellClient, cell::v1 as proto};
    use rtdb_identity::accounts::{AccountId, AccountRecords, MemberState};
    use rtdb_store::register::RegisterStore;

    let media = media();
    let Providers::Control(operator) = media.control_providers().await.unwrap() else { panic!("expected control") };
    let dialer = rtdb_cell::peer::Dialer::new(
        operator.network.clone(), operator.identity.clone(), Duration::from_secs(5), operator.effects.wall().clone(),
    ).unwrap();
    let spec = ProcessSpec {
        role: Role::Control(ControlSections {
            listen: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: Some(AccountId::parse("111122223333").unwrap()),
            assignment_root: None,
            genesis_databases: Vec::new(),
        }),
    };
    let (handle, driver) = assemble(spec, media.control_providers().await.unwrap()).await.unwrap();
    let mut lifecycle = handle.lifecycle();
    let run = tokio::spawn(driver.run());
    let address = tokio::time::timeout(Duration::from_secs(10), lifecycle.serving()).await.unwrap().unwrap().peer.unwrap();
    let channel = rtdb_adapter_server::admin::root_admin::connect_operator(&dialer, &address.to_string()).await.unwrap();
    let mut client = CellClient::new(channel);
    let response = client.set_member_account(proto::SetMemberAccountRequest {
        account_id: "000011112222".into(), expected_revision: 0, state: proto::MemberAccountState::Open as i32,
    }).await.unwrap().into_inner();
    assert!(matches!(response.outcome, Some(proto::set_member_account_reply::Outcome::Recorded(record)) if record.revision == 1));

    let refused = client.set_member_account(proto::SetMemberAccountRequest {
        account_id: "111122223333".into(), expected_revision: 0, state: proto::MemberAccountState::Open as i32,
    }).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);

    let records = AccountRecords::new(Cell::new(MEMORY_CELL), RegisterStore::new(media.registers.clone()));
    let record = records.current(&AccountId::parse("000011112222").unwrap()).await.unwrap().unwrap();
    assert_eq!(record.state, MemberState::Open);
    drop(client);
    handle.shutdown();
    assert_eq!(lifecycle.stopped().await, HostExit::Drained);
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_control_process_registers_the_deployments_assignment_root_at_genesis_and_never_again() {
    let media = media();
    let key = |seed| rtdb_trust::capability::PoolSigner::new(1, &[seed; 32]).slot().key().clone();
    let grants = rtdb_cell::grant_roots::GrantRoots::new(media.registers.clone(), Cell::new(MEMORY_CELL));
    let assignment = rtdb_value::names::RootId::try_from(rtdb_trust::access::ASSIGNMENT_ROOT.to_owned()).unwrap();
    for seed in [3, 4] {
        let spec = ProcessSpec {
            role: Role::Control(ControlSections {
                listen: "127.0.0.1:0".parse().unwrap(),
                advertise_host: None,
                home_account: None,
                assignment_root: Some(rtdb_trust::access::AssignmentRoot::new(key(seed))),
                genesis_databases: Vec::new(),
            }),
        };
        let (handle, driver) = assemble(spec, media.control_providers().await.unwrap()).await.unwrap();
        let mut lifecycle = handle.lifecycle();
        let run = tokio::spawn(driver.run());
        tokio::time::timeout(Duration::from_secs(10), lifecycle.serving()).await.unwrap().unwrap();
        let roots = grants.current().await.unwrap().expect("genesis publishes the cell's first root set");
        assert_eq!(roots.version(), 1, "a later start with another key leaves the set as genesis left it");
        assert_eq!(
            roots.root(&assignment).unwrap().rule(),
            &rtdb_trust::capability::RootRule::Single { key: key(3) },
        );
        handle.shutdown();
        assert_eq!(lifecycle.stopped().await, HostExit::Drained);
        run.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn control_genesis_commissions_the_configured_id_and_refuses_a_replacement() {
    use rtdb_cell::lifecycle::desk::GenesisDatabase;
    use rtdb_cell::name::DatabaseName;
    use rtdb_cell::records::ControlRecords;
    use rtdb_store::register::{Db, Pool};

    let media = media();
    let records = ControlRecords::new(media.registers.clone());
    let cell = Cell::new(MEMORY_CELL);
    let name = "genesis.cell.indexer";
    let pool = Pool::new("pool-a");
    let id = Db(uuid::Uuid::from_u128(101));
    let control = |database_id| ProcessSpec {
        role: Role::Control(ControlSections {
            listen: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: None,
            assignment_root: None,
            genesis_databases: vec![GenesisDatabase {
                name: DatabaseName::parse(name).unwrap(),
                database_id,
                pool: pool.clone(),
            }],
        }),
    };

    let (control_handle, control_driver) = assemble(control(id), media.control_providers().await.unwrap()).await.unwrap();
    let control_run = tokio::spawn(control_driver.run());
    let cache = tempfile::tempdir().unwrap();
    let (node_handle, node_driver) = assemble(node_spec(&media, cache.path()), media.providers(pool.as_str()).await.unwrap()).await.unwrap();
    let node_run = tokio::spawn(node_driver.run());
    let mut lifecycle = control_handle.lifecycle();
    tokio::time::timeout(Duration::from_secs(45), lifecycle.serving()).await.unwrap().unwrap();
    let route = records.read_named_route(&cell, name).await.unwrap().unwrap().value;
    assert_eq!((route.database, &route.pool), (id, &pool));
    assert_eq!(records.name(&pool, name).await.unwrap().unwrap().value.serving(), Some(id));
    assert_eq!(records.named(&cell, id).await.unwrap().unwrap().value.feed_key.as_slice(), id.0.as_bytes());
    control_handle.shutdown();
    control_run.await.unwrap().unwrap();

    let (handle, driver) = assemble(control(id), media.control_providers().await.unwrap()).await.unwrap();
    let run = tokio::spawn(driver.run());
    tokio::time::timeout(Duration::from_secs(10), handle.lifecycle().serving()).await.unwrap().unwrap();
    assert_eq!(records.read_named_route(&cell, name).await.unwrap().unwrap().value, route);
    handle.shutdown();
    run.await.unwrap().unwrap();

    let other = Db(uuid::Uuid::from_u128(102));
    let (handle, driver) = assemble(control(other), media.control_providers().await.unwrap()).await.unwrap();
    let run = tokio::spawn(driver.run());
    let error = tokio::time::timeout(Duration::from_secs(10), handle.lifecycle().serving()).await.unwrap().unwrap_err();
    assert_eq!(error.code, rtdb_cell::errors::GENESIS_DATABASE_CONFLICT);
    assert_eq!(run.await.unwrap().unwrap_err().code, error.code);
    assert!(records.named(&cell, other).await.unwrap().is_none());
    node_handle.shutdown();
    node_run.await.unwrap().unwrap();
}

#[tokio::test]
async fn assemble_refuses_mismatched_role_and_providers() {
    let media = media();
    let control_spec = || ProcessSpec {
        role: Role::Control(ControlSections {
            listen: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: None,
            assignment_root: None,
            genesis_databases: Vec::new(),
        }),
    };
    let ingress_spec = || ProcessSpec {
        role: Role::Ingress(IngressSections {
            cell: Cell::new(MEMORY_CELL),
            listeners: vec!["127.0.0.1:0".parse().unwrap()],
            options: rtdb_edge::ingress::IngressOptions::default(),
        }),
    };
    for (spec, providers) in [
        (control_spec(), media.ingress_providers()),
        (control_spec(), media.worker_providers("pool-a").await.unwrap()),
        (ingress_spec(), media.control_providers().await.unwrap()),
        (ingress_spec(), media.providers("pool-a").await.unwrap()),
    ] {
        let refused = assemble(spec, providers).await.err().unwrap();
        assert_eq!(refused.code, crate::errors::ROLE_MISMATCH);
        assert_eq!(refused.category(), AnomalyCategory::Incorrect);
    }
}
