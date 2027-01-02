use rtdb_value::error::public;
use std::sync::Arc;
use std::time::Duration;

use rtdb_domain::placement::{PoolId, Scope};
use {rtdb_storage_encoding::coord::SpaceId, rtdb_keys::names::KeyName};
use rtdb_keys::GenerationState;
use rtdb_store::register::Cell;
use rtdb_value::error::AnomalyCategory;

use super::family_ingress::{assignment_chain, hosted_node_spec, minimal_configuration, node_spec, with_chain};
use super::{MEMORY_CELL, MEMORY_DOMAIN, MemoryMedia};
use crate::assemble::assemble;
use crate::driver::HostExit;
use crate::providers::{Keys, Providers, WorkerProviders};
use crate::spec::{ControlSections, IngressSections, ProcessSpec, Role, WorkerSections};

fn operator_dialer(media: &MemoryMedia, name: &str) -> (rtdb_adapter_services::admin::root_admin::OperatorDialer, rtdb_crypto::KeyDigest) {
    let identity = media.authority.ca().operator(rtdb_effects::system::entropy().as_ref(), rtdb_identity::OperatorSubject::new(MEMORY_CELL, name).unwrap()).unwrap();
    let key = identity.key_digest();
    let dialer = rtdb_adapter_services::admin::root_admin::OperatorDialer::new(
        media.network(), identity, Duration::from_secs(5), media.effects.wall().clone(),
    );
    (dialer, key)
}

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
    assert_eq!(node.limits.quota_bytes, media.limits().quota_bytes);
    assert_eq!(node.cache_dir, cache_dir);
    assert!(node.configuration.pgwire.is_none());
    assert!(node.configuration.grpc.is_none());
    assert!(spec.probe.is_none());
    assert_eq!(node.peer, std::net::SocketAddr::from(([127, 0, 0, 1], 0)));
    assert_eq!(node.client, node.peer);
}

#[tokio::test]
async fn a_process_over_memory_media_is_a_node_of_the_memory_cell_that_reaches_only_the_logs_of_its_domain() {
    let media = media();
    let Providers::Node(providers) = media.providers("pool-a").await.unwrap() else {
        panic!("expected node providers");
    };
    assert_eq!(providers.identity.scope().cell.as_str(), MEMORY_CELL);
    assert_eq!(providers.identity.scope().pool(), "pool-a");
    let scope = |cell: &str, domain: &str| Scope {
        cell: cell.to_owned().try_into().unwrap(),
        pool: PoolId::new(domain.to_owned().try_into().unwrap(), "pool-a".to_owned().try_into().unwrap()),
    };
    let own = scope(MEMORY_CELL, MEMORY_DOMAIN);
    let client = providers.logs.connect(&own).await.unwrap();
    assert!(Arc::ptr_eq(&client, &providers.logs.connect(&own).await.unwrap()), "a process opens one client for each pool");
    let roster = providers.logs.sources(&own).await.unwrap();
    assert!(roster.complete);
    assert_eq!(roster.keepers, media.logs().keepers());
    for foreign in [scope("other", MEMORY_DOMAIN), scope(MEMORY_CELL, "other")] {
        assert!(providers.logs.connect(&foreign).await.is_err());
        assert!(providers.logs.sources(&foreign).await.is_err());
    }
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
    let generation = KeyName::token(SpaceId([3; 32]), 1);
    one.domain.storage.keys.service().create(generation).await.unwrap();
    assert_eq!(two.domain.storage.keys.service().state(generation).await.unwrap(), GenerationState::Live);
}

async fn hosted_admin_client(
    media: &MemoryMedia, address: &rtdb_net::NetAddress, pool: &str,
) -> (rtdb_adapter_api::AdminClient<tonic::transport::Channel>, rtdb_crypto::KeyDigest, Arc<rustls::ClientConfig>) {
    use rustls::pki_types::PrivatePkcs8KeyDer;

    let mut roots = rustls::RootCertStore::empty();
    roots.add(media.client_root().clone()).unwrap();
    let key = rcgen::KeyPair::generate().unwrap();
    let certificate = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap().self_signed(&key).unwrap();
    let holder = rtdb_crypto::ConnectionProof::from_x509_der(certificate.der()).unwrap().key().unwrap();
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions().unwrap()
        .with_root_certificates(roots)
        .with_client_auth_cert(vec![certificate.der().clone()], PrivatePkcs8KeyDer::from(key.serialize_der()).into())
        .unwrap();
    tls.alpn_protocols = vec![b"h2".to_vec()];
    let tls = Arc::new(tls);
    let channel = hosted_channel(media, address, pool, Arc::clone(&tls)).await;
    (rtdb_adapter_api::AdminClient::new(channel), holder, tls)
}

async fn hosted_channel(
    media: &MemoryMedia, address: &rtdb_net::NetAddress, pool: &str, tls: Arc<rustls::ClientConfig>,
) -> tonic::transport::Channel {
    use rtdb_net::Network;

    let host = format!("{pool}.{MEMORY_CELL}.localhost");
    let timeout = Duration::from_secs(5);
    let tcp = media.network().dial(address, timeout).await.unwrap();
    let stream = tcp.secure_client(host.clone().try_into().unwrap(), tls, timeout).await.unwrap();
    rtdb_grpc::client::channel(tonic::transport::Channel::from_shared(format!("http://{host}")).unwrap(), stream).await.unwrap()
}

#[test]
fn lifecycle_receipt_owners_select_distinct_register_keys_for_the_same_retry() {
    use rtdb_cell_registers::{records::ControlRecords, standing::ReceiptKey};
    use rtdb_domain::{names::CellName, tenant::PrincipalIdentity};
    use rtdb_store::register::{Pool, RegisterStore};
    use rtdb_trust::actor::{administrator_principal, lifecycle_principal, retirement_principal};

    let records = ControlRecords::on(RegisterStore::in_memory());
    let pool = Pool::new("pool-a");
    let actor = PrincipalIdentity::CapabilityKey {
        cell: CellName::try_from(MEMORY_CELL.to_owned()).unwrap(), key_digest: [7; 32],
    };
    let address = |principal| records.receipt_key(&pool, &ReceiptKey {
        issued_at_millis: 1, principal, key: "01".into(),
    }).unwrap();
    let assigned = address(lifecycle_principal([7; 32], &actor));
    let retirement = address(retirement_principal([7; 32]));
    let administrator = address(administrator_principal(&actor));
    assert_ne!(assigned, retirement);
    assert_ne!(assigned, administrator);
    assert_ne!(retirement, administrator);
    assert_ne!(assigned, address(lifecycle_principal([8; 32], &actor)));
    assert_ne!(retirement, address(retirement_principal([8; 32])));
}


#[tokio::test]
async fn hosted_pool_retirement_orders_drain_and_close_through_control() {
    use rtdb_adapter_api::{
        operator::v1::{PoolRetirementMode, RetirePoolRequest, retire_pool_reply::Outcome},
        v1::tables::{PoolNotEmpty, Reason, pool_not_empty, refusal::{Effect}},
    };
    use rtdb_cell::lifecycle::desk::GenesisDatabase;
    use rtdb_cell_registers::name::DatabaseName;
    use rtdb_store::register::{Db, Pool};
    use rtdb_trust::acl::{Coverage};
    use rtdb_crypto::evidence::PoolSigner;
    use rtdb_trust::{
        access::{Access, AssignmentRoot},
        rights::{Right, RightSet}
    };

    let media = media();
    let signer = PoolSigner::new(1, &[19; 32]);
    let target_database = Db(uuid::Uuid::from_u128(11));
    let control = ProcessSpec {
        probe: None,
        role: Role::Control(ControlSections {
            peer: "127.0.0.1:0".parse().unwrap(), operator: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: None,
            assignment_root: Some(AssignmentRoot::new(signer.slot().key().clone())),
            genesis_databases: vec![GenesisDatabase {
                statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
                access: rtdb_cell::lifecycle::desk::GenesisCreator::for_account(rtdb_auth::ROOT_USERNAME, rtdb_domain::tenant::AccountIncarnation::ROOT),
                name: DatabaseName::parse("occupied").unwrap(),
                database_id: target_database,
                pool: Pool::new("pool-a"),
                stale_work_bound_micros: None,
            }],
            clock_bounds: rtdb_domain::lapse::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }),
    };
    let (control, control_driver) = assemble(control, media.control_providers().await.unwrap()).await.unwrap();
    let control_run = tokio::spawn(control_driver.run());
    let cache = tempfile::tempdir().unwrap();
    let spec = hosted_node_spec(&media, cache.path(), "data");
    let (node, node_driver) = assemble(spec, media.providers("pool-a").await.unwrap()).await.unwrap();
    let node_run = tokio::spawn(node_driver.run());
    let serving = tokio::time::timeout(Duration::from_secs(45), node.lifecycle().serving()).await.unwrap().unwrap();
    assert!(serving.client.is_some());
    assert!(node.server().unwrap().flight().is_some());
    let endpoint = tokio::time::timeout(Duration::from_secs(45), control.lifecycle().serving()).await.unwrap().unwrap().operator.unwrap();
    let (dialer, holder) = operator_dialer(&media, "tester");
    let channel = rtdb_adapter_services::admin::root_admin::connect_operator(&dialer, &endpoint.to_string()).await.unwrap();
    let mut client = rtdb_adapter_api::OperatorClient::new(channel);

    let now = rtdb_effects::system::effects().wall().now();
    let ask = |pool: &str, mode: PoolRetirementMode, order: u64| {
        let mut retry_key = now.as_millis().to_be_bytes().to_vec();
        retry_key.extend(order.to_be_bytes());
        RetirePoolRequest { pool: pool.into(), retry_key: retry_key.into(), mode: mode.into(), writer_epoch: None }
    };
    let drain = ask("pool-b", PoolRetirementMode::BeginDrain, 1);
    let mut wrong_epoch = drain.clone();
    wrong_epoch.writer_epoch = Some(0);
    // The pool is empty, so a mode that was left out would retire it for ever if it meant anything.
    for malformed in [wrong_epoch, ask("pool-b", PoolRetirementMode::Unspecified, 5)] {
        let reply = client.retire_pool(malformed).await.unwrap().into_inner();
        assert!(matches!(reply.outcome, Some(Outcome::Refusal(refusal))
            if matches!(refusal.reason(), Some(Reason::InvalidRequest(_))) && refusal.effect == Effect::NotApplied as i32));
    }

    let occupied = ask("pool-a", PoolRetirementMode::RetireIfEmpty, 2);
    let named = Some(target_database.0.as_bytes().to_vec().into());
    for (request, database_id) in [(occupied, named)] {
        let reply = client.retire_pool(request).await.unwrap().into_inner();
        let Some(Outcome::Refusal(refusal)) = &reply.outcome else { panic!("{reply:?}") };
        assert_eq!(refusal.effect, Effect::NotApplied as i32);
        assert_eq!(refusal.reason(), Some(Reason::PoolNotEmpty(PoolNotEmpty {
            kind: Some(pool_not_empty::Kind::Route.into()), database_id, next_at_micros: None, draining: Some(false),
        })), "the operator sees the blocking database");
    }
    let first = client.retire_pool(drain.clone()).await.unwrap().into_inner().outcome;
    assert!(matches!(&first, Some(Outcome::Draining(state)) if state.pool == "pool-b" && state.position == 1));
    let close = ask("pool-b", PoolRetirementMode::RetireIfEmpty, 3);
    for _ in 0..2 {
        let reply = client.retire_pool(close.clone()).await.unwrap().into_inner();
        assert!(matches!(reply.outcome, Some(Outcome::Retired(state)) if state.pool == "pool-b" && state.position == 2));
    }
    assert_eq!(client.retire_pool(drain).await.unwrap().into_inner().outcome, first);
    drop(client);
    node.shutdown();
    node_run.await.unwrap().unwrap();
    control.shutdown();
    control_run.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_node_assembled_over_memory_media_serves_its_local_listener_and_drains_on_shutdown() {
    let media = media();
    let providers = media.providers("pool-a").await.unwrap();
    let cache = tempfile::tempdir().unwrap();
    let mut spec = node_spec(&media, cache.path());
    let Role::Node(node) = &mut spec.role else { unreachable!() };
    node.local = Some(crate::spec::LocalListener::new(Some("127.0.0.1:0".parse().unwrap()), None).unwrap());
    let (handle, driver) = assemble(spec, providers).await.unwrap();
    let mut lifecycle = handle.lifecycle();
    let run = tokio::spawn(driver.run());
    let addresses = tokio::time::timeout(Duration::from_secs(30), lifecycle.serving()).await.unwrap().unwrap();
    use rtdb_net::Network;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let peer = addresses.peer.as_ref().unwrap();
    assert!(peer.as_memory().is_some());
    assert!(addresses.client.as_ref().unwrap().as_memory().is_some());
    assert_eq!(addresses.local_grpc, None, "the local listener binds only what it names");
    let pgwire = addresses.local_pgwire.as_ref().unwrap();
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
async fn a_node_without_client_protocols_serves_peers_without_a_client_front() {
    let media = media();
    let cache = tempfile::tempdir().unwrap();
    let spec = media.embedded_node_spec(cache.path(), 512 << 20, std::time::UNIX_EPOCH).unwrap();
    let (handle, driver) = assemble(spec, media.providers("pool-a").await.unwrap()).await.unwrap();
    let mut lifecycle = handle.lifecycle();
    let running = tokio::spawn(driver.run());
    let addresses = tokio::time::timeout(Duration::from_secs(30), lifecycle.serving()).await.unwrap().unwrap();
    assert!(addresses.peer.is_some());
    assert_eq!(addresses.client, None);
    assert_eq!((addresses.local_pgwire, addresses.local_grpc), (None, None));
    handle.shutdown();
    running.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_worker_assembled_over_memory_media_serves_with_shared_keys_and_drains_on_shutdown() {
    let media = media();
    let providers = media.worker_providers("pool-a").await.unwrap();
    assert!(matches!(&providers, Providers::Worker(worker) if matches!(worker.storage.keys, Keys::Shared(_))));
    let configuration = minimal_configuration();
    let memory = configuration.execution_memory(256 << 20).unwrap();
    let spec = ProcessSpec {
        probe: None,
        role: Role::Worker(WorkerSections {
            configuration,
            memory,
            peer: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            zone: "local".into(),
            member_ttl: Duration::from_secs(15),
        }),
    };
    let (handle, driver) = assemble(spec, providers).await.unwrap();
    let mut lifecycle = handle.lifecycle();
    let run = tokio::spawn(driver.run());
    let addresses = tokio::time::timeout(Duration::from_secs(10), lifecycle.serving()).await.unwrap().unwrap();
    assert!(addresses.listen.is_some());
    assert!(addresses.node.is_some());
    handle.shutdown();
    assert_eq!(lifecycle.stopped().await, HostExit::Drained);
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_follower_certificate_runs_only_a_follower() {
    let media = media();
    let Providers::Follower(follower) = media.follower_providers("pool-a").await.unwrap() else { panic!("expected follower") };
    assert_eq!(follower.identity.role(), rtdb_identity_records::PoolRole::Follower);
    let Providers::Node(node) = media.providers("pool-a").await.unwrap() else { panic!("expected node") };
    assert_eq!(node.identity.role(), rtdb_identity_records::PoolRole::Member);
    let as_worker = Providers::Worker(WorkerProviders {
        effects: follower.effects,
        identity: follower.identity,
        certification: follower.certification,
        registers: follower.registers,
        storage: follower.storage,
        network: follower.network,
    });
    let configuration = minimal_configuration();
    let memory = configuration.execution_memory(256 << 20).unwrap();
    let spec = ProcessSpec {
        probe: None,
        role: Role::Worker(WorkerSections {
            configuration,
            memory,
            peer: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            zone: "local".into(),
            member_ttl: Duration::from_secs(15),
        }),
    };
    let refused = assemble(spec, as_worker).await.err().unwrap();
    assert_eq!(refused.code, rtdb_cell_registers::errors::CERTIFICATE_ROLE);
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
    });
    let configuration = minimal_configuration();
    let memory = configuration.execution_memory(256 << 20).unwrap();
    let spec = ProcessSpec {
        probe: None,
        role: Role::Worker(WorkerSections {
            configuration,
            memory,
            peer: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            zone: "local".into(),
            member_ttl: Duration::from_secs(15),
        }),
    };
    let refused = assemble(spec, retiring_worker).await.err().unwrap();
    assert_eq!(refused.code, crate::errors::KEY_RETIREMENT_ROLE);
    assert_eq!(refused.category(), AnomalyCategory::Incorrect);
}

fn ingress_trust(media: &MemoryMedia) -> rtdb_identity::ingress::ClientPoolTrust {
    let cell = rtdb_domain::names::CellName::try_from(MEMORY_CELL.to_owned()).unwrap();
    rtdb_identity::ingress::ClientPoolTrust::new(cell, std::slice::from_ref(media.client_root())).unwrap()
}

#[tokio::test]
async fn an_ingress_refuses_a_node_identity_and_another_cells_identity_before_binding() {
    let media = media();
    let spec = |cell: &str| ProcessSpec { probe: None, role: Role::Ingress(IngressSections {
        cell: Cell::new(cell), listen: "[::1]:0".parse().unwrap(), options: Default::default(),
    }) };
    let providers = media.ingress_providers(ingress_trust(&media)).await.unwrap();
    let refused = assemble(spec("other"), providers).await.err().unwrap();
    assert_eq!(refused.code, rtdb_cell_registers::errors::CERTIFICATE_ROLE);

    let mut providers = media.ingress_providers(ingress_trust(&media)).await.unwrap();
    let Providers::Ingress(edge) = &mut providers else { unreachable!() };
    (edge.identity, edge.certification) = media.issue_identity("pool-a", rtdb_identity_records::PoolRole::Member).await.unwrap();
    let refused = assemble(spec(MEMORY_CELL), providers).await.err().unwrap();
    assert_eq!(refused.code, rtdb_cell_registers::errors::CERTIFICATE_ROLE);
}

#[tokio::test]
async fn process_probe_is_announced_served_and_stopped_with_its_ingress() {
    let media = media();
    let providers = media.ingress_providers(ingress_trust(&media)).await.unwrap();
    assert!(matches!(providers, Providers::Ingress(_)));
    let spec = ProcessSpec {
        probe: Some("127.0.0.1:0".parse().unwrap()),
        role: Role::Ingress(IngressSections {
            cell: Cell::new(MEMORY_CELL),
            listen: "127.0.0.1:0".parse().unwrap(),
            options: rtdb_cell_ingress::ingress::IngressOptions::default(),
        }),
    };
    let (handle, driver) = assemble(spec, providers).await.unwrap();
    let mut lifecycle = handle.lifecycle();
    let run = tokio::spawn(driver.run());
    let addresses = tokio::time::timeout(Duration::from_secs(10), lifecycle.serving()).await.unwrap().unwrap();
    assert!(addresses.listen.is_some());
    assert!(addresses.node.is_none());
    use rtdb_net::Network;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let probe = addresses.probe.unwrap();
    assert_ne!(Some(&probe), addresses.listen.as_ref());
    let mut stream = media.network().dial(&probe, Duration::from_secs(2)).await.unwrap();
    stream.write_all(b"GET /healthz/ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    assert!(response.starts_with(b"HTTP/1.1 200"));
    handle.shutdown();
    assert_eq!(lifecycle.stopped().await, HostExit::Drained);
    run.await.unwrap().unwrap();
    assert!(media.network().dial(&probe, Duration::from_secs(2)).await.is_err());
}

#[tokio::test]
async fn a_control_process_assembled_over_memory_media_serves_and_drains_and_refuses_non_control_pool() {
    let media = media();
    let providers = media.control_providers().await.unwrap();
    let spec = ProcessSpec {
        probe: None,
        role: Role::Control(ControlSections {
            peer: "127.0.0.1:0".parse().unwrap(), operator: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: None,
            assignment_root: None,
            genesis_databases: Vec::new(),
            clock_bounds: rtdb_domain::lapse::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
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

    // The node certificate is refused before Control joins the pool.
    let Providers::Node(node) = media.providers("pool-a").await.unwrap() else { panic!("expected node") };
    let non_control = Providers::Control(crate::providers::ControlProviders {
        effects: node.effects,
        identity: node.identity,
        certification: node.certification,
        registers: node.registers,
        region_recovery: None,
        network: node.network,
    });
    let spec = ProcessSpec {
        probe: None,
        role: Role::Control(ControlSections {
            peer: "127.0.0.1:0".parse().unwrap(), operator: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: None,
            assignment_root: None,
            genesis_databases: Vec::new(),
            clock_bounds: rtdb_domain::lapse::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }),
    };
    let refused = assemble(spec, non_control).await.err().unwrap();
    assert_eq!(refused.code, rtdb_cell_registers::errors::CERTIFICATE_ROLE);
    assert_eq!(refused.category(), AnomalyCategory::Forbidden);
}

#[tokio::test]
async fn a_failover_reaches_control_without_a_writer_and_no_order_of_it_runs_while_recovery_is_disabled() {
    use rtdb_adapter_api::{RegionAdminClient, admin_v1::{
        FailoverRegionRequest, ReadCertifiedCut, RecordDestroyed, TakeOver, TakeOverDatabases, failover_region_request::Order,
    }};

    let media = media();
    let (dialer, _) = operator_dialer(&media, "tester");
    let spec = ProcessSpec {
        probe: None,
        role: Role::Control(ControlSections {
            peer: "127.0.0.1:0".parse().unwrap(), operator: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: None,
            assignment_root: None,
            genesis_databases: Vec::new(),
            clock_bounds: rtdb_domain::lapse::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }),
    };
    let (handle, driver) = assemble(spec, media.control_providers().await.unwrap()).await.unwrap();
    let mut lifecycle = handle.lifecycle();
    let run = tokio::spawn(driver.run());
    let address = tokio::time::timeout(Duration::from_secs(10), lifecycle.serving()).await.unwrap().unwrap().operator.unwrap();
    let channel = rtdb_adapter_services::admin::root_admin::connect_operator(&dialer, &address.to_string()).await.unwrap();
    let mut client = RegionAdminClient::new(channel);
    let unsaid = FailoverRegionRequest { lost_cell: "lost".into(), order: None };
    assert_eq!(client.failover_region(unsaid).await.unwrap_err().code(), tonic::Code::InvalidArgument);
    let databases = vec![TakeOver { lost_database_id: vec![1; 16], replacement_database_id: vec![2; 16] }];
    for order in [
        Order::ReadCut(ReadCertifiedCut { challenge: vec![1; 16] }),
        Order::TakeOver(TakeOverDatabases { operation_id: vec![3; 16], manifest_digest: vec![4; 32], databases }),
        Order::Destroyed(RecordDestroyed { operation_id: vec![3; 16], replacement_database_id: vec![2; 16], statement: "gone".into() }),
    ] {
        let nameless = FailoverRegionRequest { lost_cell: String::new(), order: Some(order.clone()) };
        assert_eq!(client.failover_region(nameless).await.unwrap_err().code(), tonic::Code::InvalidArgument);
        let refused = client.failover_region(FailoverRegionRequest { lost_cell: "lost".into(), order: Some(order) }).await.unwrap_err();
        assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&refused).unwrap().code, rtdb_keys::errors::KEY_HOME);
    }
    handle.shutdown();
    run.await.unwrap().unwrap();
}



#[tokio::test]
async fn a_control_operator_records_the_accounts_of_the_cell() {
    use rtdb_cell::admin::{CellAccount, CellAccountState::{Closed, Open}, Reply, Request};
    use rtdb_domain::cell_account::AccountId;

    let media = media();
    let (dialer, _) = operator_dialer(&media, "tester");
    let spec = ProcessSpec {
        probe: None,
        role: Role::Control(ControlSections {
            peer: "127.0.0.1:0".parse().unwrap(), operator: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: Some(AccountId::parse("111122223333").unwrap()),
            assignment_root: None,
            genesis_databases: Vec::new(),
            clock_bounds: rtdb_domain::lapse::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }),
    };
    let (handle, driver) = assemble(spec, media.control_providers().await.unwrap()).await.unwrap();
    let mut lifecycle = handle.lifecycle();
    let run = tokio::spawn(driver.run());
    let address = tokio::time::timeout(Duration::from_secs(10), lifecycle.serving()).await.unwrap().unwrap().operator.unwrap();
    let address = address.to_string();
    let ask = |request| dialer.execute_operator(&address, request);
    let set = |account: &str, expected_revision, state| Request::SetAccount { account: account.into(), expected_revision, state };
    let list = |after: Option<&str>| Request::ListAccounts { after: after.map(str::to_owned), limit: Some(1) };
    let record = |revision, state| CellAccount { revision: std::num::NonZeroU64::new(revision).unwrap(), state };
    let (first, second, home) = ("000011112222", "222233334444", "111122223333");
    assert_eq!(ask(list(None)).await.unwrap(), Reply::Accounts { accounts: Default::default(), next_after: None });
    let opened = Reply::AccountRecorded { account: first.into(), record: record(1, Open) };
    for _ in 0..2 { assert_eq!(ask(set(first, 0, Open)).await.unwrap(), opened, "a repeat answers the record that stands"); }
    ask(set(second, 0, Open)).await.unwrap();
    let closed = record(2, Closed);
    assert_eq!(ask(set(first, 1, Closed)).await.unwrap(), Reply::AccountRecorded { account: first.into(), record: closed });
    assert_eq!(ask(set(first, 0, Open)).await.unwrap(), Reply::AccountMoved { account: first.into(), current: Some(closed) },
        "a late open does not undo the close");
    assert_eq!(ask(list(None)).await.unwrap(), Reply::Accounts { accounts: [(first.to_owned(), closed)].into(), next_after: Some(first.into()) });
    assert_eq!(ask(list(Some(first))).await.unwrap(), Reply::Accounts { accounts: [(second.to_owned(), record(1, Open))].into(), next_after: None });
    for refused in [set(home, 0, Open), set("not-an-account", 0, Open), list(Some(""))] {
        assert_eq!(ask(refused).await.unwrap_err().category(), AnomalyCategory::Incorrect);
    }

    handle.shutdown();
    assert_eq!(lifecycle.stopped().await, HostExit::Drained);
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_control_process_registers_the_deployments_assignment_root_at_genesis_and_never_again() {
    let media = media();
    let key = |seed| rtdb_crypto::evidence::PoolSigner::new(1, &[seed; 32]).slot().key().clone();
    let grants = rtdb_cell_registers::grant_roots::GrantRoots::new(media.registers.clone(), Cell::new(MEMORY_CELL));
    let mut genesis = None;
    for seed in [3, 4] {
        let spec = ProcessSpec {
            probe: None,
            role: Role::Control(ControlSections {
                peer: "127.0.0.1:0".parse().unwrap(), operator: "127.0.0.1:0".parse().unwrap(),
                advertise_host: None,
                home_account: None,
                assignment_root: Some(rtdb_trust::access::AssignmentRoot::new(key(seed))),
                genesis_databases: Vec::new(),
                clock_bounds: rtdb_domain::lapse::ClockBounds::DEFAULT,
                legal_erasure_bound: rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
            }),
        };
        let (handle, driver) = assemble(spec, media.control_providers().await.unwrap()).await.unwrap();
        let mut lifecycle = handle.lifecycle();
        let run = tokio::spawn(driver.run());
        tokio::time::timeout(Duration::from_secs(10), lifecycle.serving()).await.unwrap().unwrap();
        let roots = grants.current().await.unwrap().expect("genesis publishes the cell's first root set");
        if let Some(first) = &genesis {
            assert_eq!(&roots, first, "a later start with another key preserves the genesis root set");
        } else {
            genesis = Some(roots.clone());
        }
        assert_eq!(
            roots.issuer(), Some(&key(3)),
        );
        handle.shutdown();
        assert_eq!(lifecycle.stopped().await, HostExit::Drained);
        run.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn control_genesis_commissions_the_configured_id_and_refuses_a_replacement() {
    use rtdb_domain::tenant::{AccountIncarnation, PrincipalIdentity, TenantMember};
    use rtdb_cell::lifecycle::desk::GenesisDatabase;
    use rtdb_cell_registers::name::DatabaseName;
    use rtdb_cell_registers::records::ControlRecords;
    use rtdb_store::register::{Db, Pool};

    let media = media();
    let records = ControlRecords::new(media.registers.clone());
    let cell = Cell::new(MEMORY_CELL);
    let name = rtdb_auth::ROOT_USERNAME;
    let pool = Pool::new("pool-a");
    let id = Db(uuid::Uuid::from_u128(101));
    let initial_bound = 2_592_000_000_000;
    let control = |database_id| ProcessSpec {
        probe: None,
        role: Role::Control(ControlSections {
            peer: "127.0.0.1:0".parse().unwrap(), operator: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: None,
            assignment_root: None,
            genesis_databases: vec![GenesisDatabase {
                statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
                access: rtdb_cell::lifecycle::desk::GenesisCreator::for_account(rtdb_auth::ROOT_USERNAME, rtdb_domain::tenant::AccountIncarnation::ROOT),
                name: DatabaseName::parse(name).unwrap(),
                database_id,
                pool: pool.clone(),
                stale_work_bound_micros: Some(initial_bound),
            }],
            clock_bounds: rtdb_domain::lapse::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }),
    };

    let control_providers = media.control_providers().await.unwrap();
    let (control_handle, control_driver) = assemble(control(id), control_providers).await.unwrap();
    let control_run = tokio::spawn(control_driver.run());
    tokio::time::timeout(Duration::from_secs(10), control_handle.wait_for_control_member()).await.unwrap().unwrap();
    assert!(matches!(control_handle.lifecycle().current(), crate::driver::HostStatus::Starting));
    assert!(records.stated_pool_clock(&cell, &pool).await.unwrap().is_none());
    let cache = tempfile::tempdir().unwrap();
    let mut node = node_spec(&media, cache.path());
    let Role::Node(sections) = &mut node.role else { unreachable!() };
    sections.configuration = crate::config::NodeConfiguration::from_engine(crate::config::yaml::parse_yaml("compactor: {threads: 0}\nauthn: !SingleRootUser {password: secret}").unwrap(), std::time::UNIX_EPOCH).unwrap();
    let (node_handle, node_driver) = assemble(node, media.providers(pool.as_str()).await.unwrap()).await.unwrap();
    assert!(records.stated_pool_clock(&cell, &pool).await.unwrap().is_some());
    let node_run = tokio::spawn(node_driver.run());
    let mut lifecycle = control_handle.lifecycle();
    tokio::time::timeout(Duration::from_secs(45), lifecycle.serving()).await.unwrap().unwrap();
    let route = records.read_named_route(&cell, name).await.unwrap().unwrap().value;
    assert_eq!((route.database, &route.pool), (id, &pool));
    let declaration = records.founder_authority(&cell, id).await.unwrap();
    assert_eq!(declaration.founder(), *id.0.as_bytes());
    assert_eq!(declaration.stale_work_bound(), rtdb_domain::stale_work::StaleWorkBound::Declared(initial_bound));
    assert_eq!(records.name(&pool, name).await.unwrap().unwrap().value.serving(), Some(id));
    assert_eq!(records.named(&cell, id).await.unwrap().unwrap().value.feed_key.as_slice(), id.0.as_bytes());
    let binding = records.binding(&cell, id).await.unwrap().unwrap();
    let realm = rtdb_domain::names::CellName::try_from(MEMORY_CELL.to_owned()).unwrap();
    let creator = PrincipalIdentity::Local {
        realm: realm.clone(), subject: name.to_owned(), incarnation: AccountIncarnation::ROOT,
    };
    assert!(binding.access.admits(creator.member_in(&realm)));
    assert!(binding.access.admits(Some(creator.actor_key(&realm).unwrap().member())));
    assert!(!binding.access.admits(None));
    let other = AccountIncarnation::from_bytes([1; 16]);
    assert!(!binding.access.admits(Some(TenantMember::Local { subject: name, incarnation: other })));
    assert!(!binding.access.admits(Some(TenantMember::Local { subject: "another-account", incarnation: other })));
    assert!(!binding.access.admits(Some(TenantMember::CapabilityKey { cell: &realm, key_digest: [12; 32] })));
    tokio::time::timeout(Duration::from_secs(10), node_handle.lifecycle().serving()).await.unwrap().unwrap();
    let attachment = node_handle.attach(name).await.unwrap();
    #[cfg(feature = "sim")]
    {
        let progress = node_handle.simulated_writer(&attachment).await.unwrap();
        assert_eq!(progress.database.uuid(), id.0);
        assert!(progress.applied_since_open.is_some());
        assert!(control_handle.simulated_writer(&attachment).await.is_err());
    }
    let server = attachment.session();
    let principal = server.authenticator().verify_password(name, "secret").await.unwrap();
    #[cfg(feature = "sim")]
    {
        let unused = rtdb_domain::retry_identity::RetryIdentity::perpetual([23; 16]).unwrap();
        assert_eq!(node_handle.simulated_receipt(&attachment, &principal, &unused, [23; 32]).await.unwrap(), None);
        assert!(control_handle.simulated_receipt(&attachment, &principal, &unused, [23; 32]).await.is_err());
    }
    server.node().wire_query_context(attachment.catalog(), &principal, false, &tokio_util::sync::CancellationToken::new())
        .await.unwrap();
    drop(attachment);
    control_handle.shutdown();
    control_run.await.unwrap().unwrap();

    let (handle, driver) = assemble(control(id), media.control_providers().await.unwrap()).await.unwrap();
    let run = tokio::spawn(driver.run());
    tokio::time::timeout(Duration::from_secs(10), handle.lifecycle().serving()).await.unwrap().unwrap();
    assert_eq!(records.read_named_route(&cell, name).await.unwrap().unwrap().value, route);
    assert_eq!(records.founder_authority(&cell, id).await.unwrap(), declaration);
    handle.shutdown();
    run.await.unwrap().unwrap();

    let other = Db(uuid::Uuid::from_u128(102));
    let (handle, driver) = assemble(control(other), media.control_providers().await.unwrap()).await.unwrap();
    let run = tokio::spawn(driver.run());
    let error = tokio::time::timeout(Duration::from_secs(10), handle.lifecycle().serving()).await.unwrap().unwrap_err();
    assert_eq!(error.code, rtdb_cell_registers::errors::GENESIS_DATABASE_CONFLICT);
    assert_eq!(run.await.unwrap().unwrap_err().code, error.code);
    assert!(records.named(&cell, other).await.unwrap().is_none());
    assert!(records.founder_authority(&cell, other).await.is_err());
    node_handle.shutdown();
    node_run.await.unwrap().unwrap();
}

/// A node dies after it created the successor and before Control recorded that. The order stands from before, so the
/// repeat of the request finishes that rotation and starts no second one.
#[tokio::test]
async fn an_operator_replaces_a_pool_kek_once_however_often_the_request_is_repeated() {
    use rtdb_cell::{admin::{Reply, Request}, peer};
    use rtdb_cell_registers::records::ControlRecords;
    use rtdb_store::register::Pool;
    use rtdb_value::error::{ConflictKind, IncorrectKind, Kind};

    let media = media();
    let (records, cell, pool) = (ControlRecords::new(media.registers.clone()), Cell::new(MEMORY_CELL), Pool::new("pool-a"));
    let (control, control_driver) = assemble(media.embedded_control_spec(), media.control_providers().await.unwrap()).await.unwrap();
    let control_run = tokio::spawn(control_driver.run());
    let cache = tempfile::tempdir().unwrap();
    let node = hosted_node_spec(&media, cache.path(), "cell");
    let (node, node_driver) = assemble(node, media.providers(pool.as_str()).await.unwrap()).await.unwrap();
    let node_run = tokio::spawn(node_driver.run());
    let address = tokio::time::timeout(Duration::from_secs(45), control.lifecycle().serving()).await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(45), node.lifecycle().serving()).await.unwrap().unwrap();
    let address = peer::advertised(&address.operator.unwrap(), None).unwrap();
    let ((operator, _), (other, _)) = (operator_dialer(&media, "tester"), operator_dialer(&media, "other"));
    let read = || Request::ReadPoolKek { pool: pool.clone() };
    let rotate = |replaces| Request::RotatePoolKek { pool: pool.clone(), replaces };
    let moved = Kind::Conflict(ConflictKind::Conflict);

    assert_eq!(operator.execute_operator(&address, read()).await.unwrap(),
        Reply::PoolKek { pool: pool.clone(), generation: 0, created_by: None, unsettled: None });
    for unknown in ["pool-z", rtdb_identity_records::CONTROL_POOL] {
        let refused = operator.execute_operator(&address, Request::RotatePoolKek { pool: Pool::new(unknown), replaces: 0 }).await.unwrap_err();
        assert!(matches!(refused.kind, Kind::Incorrect(IncorrectKind::Invalid) | Kind::Forbidden(_)), "{unknown}: {refused:?}");
        assert_eq!(records.pool_kek_order(&cell, &Pool::new(unknown), 0).await.unwrap(), None);
    }
    assert_eq!(operator.execute_operator(&address, rotate(1)).await.unwrap_err().kind, moved);
    assert_eq!(records.pool_kek_order(&cell, &pool, 1).await.unwrap(), None, "a refused generation leaves no order");

    // The node created the successor and died, so its answer never reached Control.
    let lost = records.order_pool_kek(&cell, &pool, 0, "earlier", 5).await.unwrap();
    let keys = media.log_keys.keks().await.unwrap();
    assert_eq!(keys.rotate(pool.as_str(), 0).await.unwrap(), rtdb_keys::custody::PoolRotation::Replaced { by: 1 });
    assert_eq!(operator.execute_operator(&address, read()).await.unwrap(),
        Reply::PoolKek { pool: pool.clone(), generation: 1, created_by: Some(lost.clone()), unsettled: None });
    let finished = operator.execute_operator(&address, rotate(0)).await.unwrap();
    let Reply::PoolKekRotated { order } = &finished else { panic!("expected the finished rotation: {finished:?}") };
    assert_eq!((order.replaced, order.successor, &order.ordered), (0, 1, &lost.ordered));
    assert!(order.settled.as_ref().is_some_and(|settled| settled.by.ends_with(".tester")), "{order:?}");
    assert_eq!(other.execute_operator(&address, rotate(0)).await.unwrap(), finished);
    assert_eq!(keys.newest(pool.as_str()).await.unwrap(), 1, "a repeat rotates nothing");

    // A rotation that Control orders itself, and then an outdated generation.
    let Reply::PoolKekRotated { order } = other.execute_operator(&address, rotate(1)).await.unwrap()
        else { panic!("expected a new rotation") };
    assert_eq!((order.replaced, order.successor), (1, 2));
    assert!(order.ordered.by.ends_with(".other"));
    assert_eq!(operator.execute_operator(&address, rotate(0)).await.unwrap_err().kind, moved);

    // Two rotations stand and Control never heard of the first. Its refusal of the outdated repeat settles that order.
    records.order_pool_kek(&cell, &pool, 2, "earlier", 6).await.unwrap();
    for from in [2, 3] {
        keys.rotate(pool.as_str(), from).await.unwrap();
    }
    assert_eq!(operator.execute_operator(&address, rotate(2)).await.unwrap_err().kind, moved);
    assert!(records.pool_kek_order(&cell, &pool, 2).await.unwrap().unwrap().settled.is_some());

    node.shutdown();
    node_run.await.unwrap().unwrap();
    control.shutdown();
    control_run.await.unwrap().unwrap();
}

#[tokio::test]
async fn assemble_refuses_mismatched_role_and_providers() {
    let media = media();
    let control_spec = || ProcessSpec {
        probe: None,
        role: Role::Control(ControlSections {
            peer: "127.0.0.1:0".parse().unwrap(), operator: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: None,
            assignment_root: None,
            genesis_databases: Vec::new(),
            clock_bounds: rtdb_domain::lapse::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_domain::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }),
    };
    let ingress_spec = || ProcessSpec {
        probe: None,
        role: Role::Ingress(IngressSections {
            cell: Cell::new(MEMORY_CELL),
            listen: "127.0.0.1:0".parse().unwrap(),
            options: rtdb_cell_ingress::ingress::IngressOptions::default(),
        }),
    };
    for (spec, providers) in [
        (control_spec(), media.ingress_providers(ingress_trust(&media)).await.unwrap()),
        (control_spec(), media.worker_providers("pool-a").await.unwrap()),
        (ingress_spec(), media.control_providers().await.unwrap()),
        (ingress_spec(), media.providers("pool-a").await.unwrap()),
    ] {
        let refused = assemble(spec, providers).await.err().unwrap();
        assert_eq!(refused.code, crate::errors::ROLE_MISMATCH);
        assert_eq!(refused.category(), AnomalyCategory::Incorrect);
    }
}
