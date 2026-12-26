use std::sync::Arc;
use std::time::Duration;

use {rtdb_value::coord::SpaceId, rtdb_keys::names::KeyName};
use rtdb_keys::GenerationState;
use rtdb_store::register::Cell;
use rtdb_value::error::AnomalyCategory;

use super::family_ingress::{assignment_chain, hosted_node_spec, minimal_configuration, node_spec, with_chain};
use super::{MEMORY_CELL, MemoryMedia};
use crate::assemble::assemble;
use crate::driver::HostExit;
use crate::providers::{Keys, Providers, WorkerProviders};
use crate::spec::{ControlSections, IngressSections, ProcessSpec, Role, WorkerSections};

fn operator_dialer(media: &MemoryMedia, name: &str) -> (rtdb_adapter_server::admin::root_admin::OperatorDialer, rtdb_crypto::KeyDigest) {
    let identity = media.authority.ca().operator(rtdb_identity::OperatorSubject::new(MEMORY_CELL, name).unwrap()).unwrap();
    let key = identity.key_digest();
    let dialer = rtdb_adapter_server::admin::root_admin::OperatorDialer::new(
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
    assert_eq!(node.limits.quiet_ms(), media.limits().quiet_ms());
    assert_eq!(node.cache_dir, cache_dir);
    assert!(node.configuration.pgwire.is_none());
    assert!(node.configuration.grpc.is_none());
    assert!(spec.probe.is_none());
    assert_eq!(node.peer, std::net::SocketAddr::from(([127, 0, 0, 1], 0)));
    assert_eq!(node.client, node.peer);
}

#[tokio::test]
async fn a_process_over_memory_media_is_a_node_of_the_memory_cell_whose_keeper_boundary_presents_its_key() {
    let media = media();
    let Providers::Node(providers) = media.providers("pool-a").await.unwrap() else {
        panic!("expected node providers");
    };
    assert_eq!(providers.identity.scope().cell.as_str(), MEMORY_CELL);
    assert_eq!(providers.identity.scope().pool(), "pool-a");
    assert_eq!(providers.log.key(), providers.identity.key().digest());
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

async fn hosted_cell_client(
    media: &MemoryMedia, address: &rtdb_net::NetAddress, pool: &str,
) -> (rtdb_adapter_api::CellClient<tonic::transport::Channel>, rtdb_crypto::KeyDigest, Arc<rustls::ClientConfig>) {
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
    (rtdb_adapter_api::CellClient::new(channel), holder, tls)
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
    use rtdb_cell_records::{records::ControlRecords, standing::ReceiptKey};
    use rtdb_domain::{names::CellName, tenant::TenantSelector};
    use rtdb_store::register::{Pool, RegisterStore};
    use rtdb_trust::actor::{installation_principal, lifecycle_principal, retirement_principal};

    let records = ControlRecords::on(RegisterStore::in_memory());
    let pool = Pool::new("pool-a");
    let actor = TenantSelector::CapabilityKey {
        cell: CellName::try_from(MEMORY_CELL.to_owned()).unwrap(), key_digest: [7; 32],
    };
    let address = |principal| records.receipt_key(&pool, &ReceiptKey {
        issued_at_millis: 1, principal, key: "01".into(),
    }).unwrap();
    let assigned = address(lifecycle_principal([7; 32], &actor));
    let retirement = address(retirement_principal([7; 32]));
    let installation = address(installation_principal(&actor));
    assert_ne!(assigned, retirement);
    assert_ne!(assigned, installation);
    assert_ne!(retirement, installation);
    assert_ne!(assigned, address(lifecycle_principal([8; 32], &actor)));
    assert_ne!(retirement, address(retirement_principal([8; 32])));
}

#[tokio::test]
async fn control_retirement_refuses_the_same_unauthorized_order_before_membership() {
    use rtdb_adapter_api::{operator::v1::{PoolRetirementMode, RetirePoolRequest, retire_pool_reply::Outcome}, data::v1::refusal::Reason};
    use rtdb_cell_records::records::{ControlRecords, MemberRecord, MemberRole};
    use rtdb_store::register::{NodeId, Pool};
    use rtdb_trust::{access::{Access, AssignmentRoot}, capability::{Coverage, PoolSigner}, rights::{Right, RightSet}};

    let media = media();
    let signer = PoolSigner::new(1, &[19; 32]);
    let control = ProcessSpec {
        probe: None,
        role: Role::Control(ControlSections {
            peer: "127.0.0.1:0".parse().unwrap(), operator: "127.0.0.1:0".parse().unwrap(), advertise_host: None, home_account: None,
            assignment_root: Some(AssignmentRoot::new(signer.slot().key().clone())),
            genesis_databases: Vec::new(), clock_bounds: logkeeper_contract::ClockBounds::DEFAULT, legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }),
    };
    let (control, driver) = assemble(control, media.control_providers().await.unwrap()).await.unwrap();
    let running = tokio::spawn(driver.run());
    let serving = tokio::time::timeout(Duration::from_secs(10), control.lifecycle().serving()).await.unwrap().unwrap();
    let address = serving.operator.as_ref().unwrap().to_string();
    let (member, _renewal) = media.issue_identity("pool-a", rtdb_identity::PoolRole::Member).await.unwrap();
    let wall = media.effects.wall().clone();
    let now = wall.now();
    let (dialer, holder) = operator_dialer(&media, "tester");
    let channel = rtdb_adapter_server::admin::root_admin::connect_operator(&dialer, &address).await.unwrap();
    let mut client = rtdb_adapter_api::OperatorClient::new(channel);
    let denied = assignment_chain(&signer, holder, Coverage::Cell, RightSet::only(Right::Read), Access::RECOVER, now);
    let mut retry_key = now.as_millis().to_be_bytes().to_vec();
    retry_key.extend(1u64.to_be_bytes());
    let pool = Pool::new("pool-a");
    let request = RetirePoolRequest {
        pool: pool.to_string(), mode: PoolRetirementMode::RetireIfEmpty.into(), retry_key, writer_epoch: None,
    };
    let empty = client.retire_pool(with_chain(request.clone(), &denied)).await.unwrap().into_inner();
    assert!(matches!(&empty.outcome, Some(Outcome::Refusal(error)) if matches!(error.reason, Some(Reason::Unauthorized(_)))), "{empty:?}");

    let records = ControlRecords::new(media.registers.clone());
    let node = NodeId::new(member.node().to_string());
    let key = records.member_key(&pool, &node).unwrap();
    let advertisement = MemberRecord {
        node, instance: Default::default(), revision: None, zone: "a".into(),
        role: MemberRole::Node { writer_key: member.key().digest(), addr: "[::1]:7000".into(), client: None, serves_cache: false,
            cache: None, schemas: Default::default(), draining: false },
        expires_at_millis: now.as_millis() + 60_000, utilization: 0.0,
        writer_append_capacity: None, placement_load: None, evidence: None,
    };
    records.members().create(&key, &advertisement).await.unwrap().applied().unwrap();
    let populated = client.retire_pool(with_chain(request, &denied)).await.unwrap().into_inner();
    assert_eq!(empty, populated);

    control.shutdown();
    running.await.unwrap().unwrap();
}

#[tokio::test]
async fn hosted_pool_retirement_orders_drain_and_close_through_control() {
    use rtdb_adapter_api::{
        operator::v1::{PoolRetirementMode, RetirePoolRequest, retire_pool_reply::Outcome},
        data::v1::refusal::{Effect, PoolNotEmpty, Reason, pool_not_empty},
    };
    use rtdb_cell::lifecycle::desk::GenesisDatabase;
    use rtdb_cell_records::name::DatabaseName;
    use rtdb_store::register::{Db, Pool};
    use rtdb_trust::{
        access::{Access, AssignmentRoot},
        capability::{Coverage, LabelCoverage, PoolSigner},
        rights::{Right, RightSet},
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
                tenant_grants: None,
                explicit_ceilings: Default::default(),
            }],
            clock_bounds: logkeeper_contract::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }),
    };
    let (control, control_driver) = assemble(control, media.control_providers().await.unwrap()).await.unwrap();
    let control_run = tokio::spawn(control_driver.run());
    let cache = tempfile::tempdir().unwrap();
    let spec = hosted_node_spec(&media, cache.path(), "installation");
    let (node, node_driver) = assemble(spec, media.providers("pool-a").await.unwrap()).await.unwrap();
    let node_run = tokio::spawn(node_driver.run());
    let serving = tokio::time::timeout(Duration::from_secs(45), node.lifecycle().serving()).await.unwrap().unwrap();
    assert!(serving.client.is_some());
    assert!(node.server().unwrap().flight().is_some());
    let endpoint = tokio::time::timeout(Duration::from_secs(45), control.lifecycle().serving()).await.unwrap().unwrap().operator.unwrap();
    let (dialer, holder) = operator_dialer(&media, "tester");
    let channel = rtdb_adapter_server::admin::root_admin::connect_operator(&dialer, &endpoint.to_string()).await.unwrap();
    let mut client = rtdb_adapter_api::OperatorClient::new(channel);

    let now = rtdb_effects::system::effects().wall().now();
    let retire = RightSet::only(Right::RetirePool);
    let chain = assignment_chain(&signer, holder, Coverage::Cell, retire, Access::RECOVER, now);
    let ask = |pool: &str, mode: PoolRetirementMode, order: u64| {
        let mut retry_key = now.as_millis().to_be_bytes().to_vec();
        retry_key.extend(order.to_be_bytes());
        RetirePoolRequest { pool: pool.into(), retry_key: retry_key.into(), mode: mode.into(), writer_epoch: None }
    };
    let drain = ask("pool-b", PoolRetirementMode::BeginDrain, 1);
    let denied = [
        assignment_chain(&signer, holder, Coverage::Cell, RightSet::only(Right::Read), Access::RECOVER, now),
        assignment_chain(&signer, holder, Coverage::Cell, retire, Access::SHAPE, now),
        assignment_chain(&signer, holder, Coverage::Database {
            id: *target_database.0.as_bytes(), birth_key: target_database.0.as_bytes().to_vec(), labels: LabelCoverage::All,
        }, retire, Access::RECOVER, now),
    ];
    let mut account = tonic::Request::new(drain.clone());
    account.metadata_mut().insert("authorization", "Basic cnRkYjpzZWNyZXQ=".parse().unwrap());
    let reply = client.retire_pool(account).await.unwrap().into_inner();
    assert!(matches!(reply.outcome, Some(Outcome::Refusal(refusal))
        if matches!(refusal.reason, Some(Reason::Unauthorized(_))) && refusal.effect == Effect::NotApplied as i32));
    for denied in denied {
        let reply = client.retire_pool(with_chain(drain.clone(), &denied)).await.unwrap().into_inner();
        assert!(matches!(reply.outcome, Some(Outcome::Refusal(refusal))
            if matches!(refusal.reason, Some(Reason::Unauthorized(_))) && refusal.effect == Effect::NotApplied as i32));
    }
    let mut duplicate = with_chain(drain.clone(), &chain);
    duplicate.metadata_mut().append(rtdb_auth::CAPABILITY_CHAIN_HEADER, chain.encode_base64url().parse().unwrap());
    let reply = client.retire_pool(duplicate).await.unwrap().into_inner();
    assert!(matches!(reply.outcome, Some(Outcome::Refusal(refusal))
        if matches!(refusal.reason, Some(Reason::Unauthorized(_))) && refusal.effect == Effect::NotApplied as i32));
    let mut wrong_epoch = drain.clone();
    wrong_epoch.writer_epoch = Some(0);
    // The pool is empty, so a mode that was left out would retire it for ever if it meant anything.
    for malformed in [wrong_epoch, ask("pool-b", PoolRetirementMode::Unspecified, 5)] {
        let reply = client.retire_pool(with_chain(malformed, &chain)).await.unwrap().into_inner();
        assert!(matches!(reply.outcome, Some(Outcome::Refusal(refusal))
            if matches!(refusal.reason, Some(Reason::InvalidRequest(_))) && refusal.effect == Effect::NotApplied as i32));
    }

    let occupied = ask("pool-a", PoolRetirementMode::RetireIfEmpty, 2);
    let listing = assignment_chain(&signer, holder, Coverage::Cell, retire.with(Right::Read), Access::RECOVER.union(Access::READ), now);
    let again = ask("pool-a", PoolRetirementMode::RetireIfEmpty, 4);
    let named = Some(target_database.0.as_bytes().to_vec().into());
    for (request, chain, database_id) in [(occupied, &chain, None), (again, &listing, named)] {
        let reply = client.retire_pool(with_chain(request, chain)).await.unwrap().into_inner();
        let Some(Outcome::Refusal(refusal)) = &reply.outcome else { panic!("{reply:?}") };
        assert_eq!(refusal.effect, Effect::NotApplied as i32);
        assert_eq!(refusal.reason, Some(Reason::PoolNotEmpty(PoolNotEmpty {
            kind: Some(pool_not_empty::Kind::Route.into()), database_id, next_at_micros: None, draining: Some(false),
        })), "only a chain that may list the databases of the cell is told which one it is");
    }
    let first = client.retire_pool(with_chain(drain.clone(), &chain)).await.unwrap().into_inner().outcome;
    assert!(matches!(&first, Some(Outcome::Draining(state)) if state.pool == "pool-b" && state.position == 1));
    let close = ask("pool-b", PoolRetirementMode::RetireIfEmpty, 3);
    for _ in 0..2 {
        let reply = client.retire_pool(with_chain(close.clone(), &chain)).await.unwrap().into_inner();
        assert!(matches!(reply.outcome, Some(Outcome::Retired(state)) if state.pool == "pool-b" && state.position == 2));
    }
    assert_eq!(client.retire_pool(with_chain(drain, &chain)).await.unwrap().into_inner().outcome, first);
    drop(client);
    node.shutdown();
    node_run.await.unwrap().unwrap();
    control.shutdown();
    control_run.await.unwrap().unwrap();
}

#[tokio::test]
async fn hosted_create_requires_cell_wide_recover_and_the_chain_creator_can_read_its_birth() {
    use rtdb_adapter_api::{
        cell::v1 as proto,
        data::v1::{NamedCut, read_reply::Outcome as ReadOutcome, refusal::{Effect, Reason}},
    };
    use rtdb_cell_records::{grant_roots::GrantRoots, records::ControlRecords};
    use rtdb_crypto::signed::Signed;
    use rtdb_store::register::Db;
    use rtdb_tx::founder_authority::StaleWorkBound;
    use rtdb_trust::{
        access::{ASSIGNMENT_ROOT, Access, AssignmentRoot},
        capability::{Chain, Coverage, Delegation, LabelCoverage, Leaf, PoolSigner, RootCeiling, RootRef, RootTransition},
        rights::{Right, RightSet},
    };
    use rtdb_value::{timestamp::Timestamp};
    use rtdb_domain::{names::{CellName, RootId}};

    let media = media();
    let signer = PoolSigner::new(1, &[19; 32]);
    let operator = PoolSigner::new(2, &[29; 32]);
    let control = ProcessSpec {
        probe: None,
        role: Role::Control(ControlSections {
            peer: "127.0.0.1:0".parse().unwrap(), operator: "127.0.0.1:0".parse().unwrap(),
            advertise_host: None,
            home_account: None,
            assignment_root: Some(AssignmentRoot::new(signer.slot().key().clone())),
            genesis_databases: Vec::new(),
            clock_bounds: logkeeper_contract::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }),
    };
    let control_providers = media.control_providers().await.unwrap();
    let (control, control_driver) = assemble(control, control_providers).await.unwrap();
    let control_run = tokio::spawn(control_driver.run());
    tokio::time::timeout(Duration::from_secs(10), control.lifecycle().serving()).await.unwrap().unwrap();
    let cell = Cell::new(MEMORY_CELL);
    let operator_root = RootId::try_from("operator".to_owned()).unwrap();
    let rights = RightSet::only(Right::Read).with(Right::ReadProtected);
    // Control's start records the configured policy and terminal revocations in the stream first.
    let grants = GrantRoots::new(media.registers.clone(), cell.clone());
    let next = grants.current().await.unwrap().expect("Control installed the grant roots").version() + 1;
    grants.apply(next, RootTransition::Register {
        id: operator_root.clone(),
        ceiling: RootCeiling { pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights },
        rule: operator.slot().rule(),
    }).await.unwrap();

    let target_cache = tempfile::tempdir().unwrap();
    let spec = hosted_node_spec(&media, target_cache.path(), "installation");
    let (target, target_driver) = assemble(spec, media.providers("pool-b").await.unwrap()).await.unwrap();
    let target_run = tokio::spawn(target_driver.run());
    let caller_cache = tempfile::tempdir().unwrap();
    let spec = hosted_node_spec(&media, caller_cache.path(), "cell");
    let (caller, caller_driver) = assemble(spec, media.providers("pool-a").await.unwrap()).await.unwrap();
    let caller_run = tokio::spawn(caller_driver.run());
    let target_serving = tokio::time::timeout(Duration::from_secs(30), target.lifecycle().serving()).await.unwrap().unwrap();
    let serving = tokio::time::timeout(Duration::from_secs(30), caller.lifecycle().serving()).await.unwrap().unwrap();
    let (mut client, holder, tls) = hosted_cell_client(&media, serving.client.as_ref().unwrap(), "pool-a").await;

    let now = rtdb_effects::system::effects().wall().now();
    let shape = assignment_chain(&signer, holder, Coverage::Cell, rights, Access::SHAPE, now);
    let delegate = PoolSigner::new(1, &[39; 32]);
    let membership = Delegation {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
        cell: CellName::try_from(MEMORY_CELL.to_owned()).unwrap(),
        root: RootRef::Operator(RootId::try_from(ASSIGNMENT_ROOT.to_owned()).unwrap()),
        root_version: 1,
        parent_digest: [0; 32],
        delegate: delegate.slot().key().clone(),
        coverage: Coverage::Cell,
        rights,
        access: Some(Access::RECOVER.union(Access::READ)),
        expires_at: Timestamp(now.as_micros() + 180_000_000),
    };
    let signed_membership = Signed::sign(&membership, &signer).unwrap();
    let delegated = |subject_key, coverage, access| {
        let leaf = Leaf {
            pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
            cell: membership.cell.clone(), root: membership.root.clone(), root_version: membership.root_version,
            parent_digest: Chain::link_digest(&membership), subject_key, coverage, rights,
            access: Some(access), expires_at: Timestamp(now.as_micros() + 120_000_000),
        };
        Chain::delegated(
            leaf.cell.clone(), leaf.root.clone(), leaf.root_version, signed_membership.clone(),
            Vec::new(), Signed::sign(&leaf, &delegate).unwrap(),
        ).unwrap()
    };
    let recover = delegated(holder, Coverage::Cell, Access::RECOVER);
    let database = Db(uuid::Uuid::from_u128(13));
    let narrowed = assignment_chain(&signer, holder, Coverage::Database {
        id: *database.0.as_bytes(), birth_key: database.0.as_bytes().to_vec(), labels: LabelCoverage::All,
    }, rights, Access::RECOVER, now);
    let leaf = Leaf {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
        cell: CellName::try_from(MEMORY_CELL.to_owned()).unwrap(),
        root: RootRef::Operator(operator_root), root_version: next, parent_digest: [0; 32],
        subject_key: holder, coverage: Coverage::Cell, rights, access: None,
        expires_at: Timestamp(now.as_micros() + 120_000_000),
    };
    let other_root = Chain::single_leaf(leaf.cell.clone(), leaf.root.clone(), leaf.root_version, Signed::sign(&leaf, &operator).unwrap()).unwrap();
    let mut retry_key = now.as_millis().to_be_bytes().to_vec();
    retry_key.extend(1u64.to_be_bytes());
    let initial_bound = 2_592_000_000_000;
    let create = proto::CreateRequest {
        name: "commissioned".into(),
        pool_class: "installation".into(),
        database_id: database.0.as_bytes().to_vec().into(),
        retry_key: retry_key.into(),
        stale_work_bound_micros: Some(initial_bound),
        statement: vec![0x5a; 32].into(),
        class: proto::DatabaseClass::Data.into(), ..Default::default()
    };
    let retirement = assignment_chain(&signer, holder, Coverage::Cell, RightSet::only(Right::RetirePool), Access::RECOVER, now);
    for denied in [&shape, &narrowed, &other_root, &retirement] {
        let mut request = with_chain(create.clone(), denied);
        request.metadata_mut().insert("authorization", "Basic cnRkYjpzZWNyZXQ=".parse().unwrap());
        let reply = client.create(request).await.unwrap().into_inner();
        assert!(matches!(reply.outcome, Some(proto::create_reply::Outcome::Refusal(refusal))
            if matches!(refusal.reason, Some(Reason::Forbidden(_))) && refusal.effect == Effect::NotApplied as i32));
    }
    let records = ControlRecords::new(media.registers.clone());
    assert!(records.named(&cell, database).await.unwrap().is_none());
    assert!(records.founder_authority(&cell, database).await.is_err());
    let mut wrong_key = with_chain(create.clone(), &assignment_chain(&signer, [91; 32], Coverage::Cell, rights, Access::RECOVER, now));
    wrong_key.metadata_mut().insert("authorization", "Basic cnRkYjpzZWNyZXQ=".parse().unwrap());
    assert_eq!(client.create(wrong_key).await.unwrap_err().code(), tonic::Code::Unauthenticated);

    let mut fork_retry_key = now.as_millis().to_be_bytes().to_vec();
    fork_retry_key.extend_from_slice(&[1; 24]);
    let attach = proto::AttachRequest {
        child_database_id: create.database_id.clone(),
        parent_cut: Some(rtdb_adapter_api::data::v1::Cut { database_id: vec![73; 16].into(), position: Some(1), time_micros: Some(1) }),
        feed_key: Default::default(),
        fork_retry_key: fork_retry_key.into(),
        name: None,
        tenant_disposition: None,
        fresh_tenant_disposition: None,
        fresh_publication_consent: None,
    };
    let reply = client.attach(with_chain(attach.clone(), &shape)).await.unwrap().into_inner();
    assert!(matches!(reply.outcome, Some(proto::attach_reply::Outcome::Refusal(refusal))
        if matches!(refusal.reason, Some(Reason::Forbidden(_)))));
    let publish_access = Access::from_bits(Access::READ.bits() | Access::SHAPE.bits()).unwrap();
    let publish = assignment_chain(&signer, holder, Coverage::Cell, rights, publish_access, now);
    let reply = client.attach(with_chain(attach.clone(), &publish)).await.unwrap().into_inner();
    assert!(matches!(reply.outcome, Some(proto::attach_reply::Outcome::Refusal(refusal))
        if matches!(refusal.reason, Some(Reason::ForkReservationMissing(_)))));
    let mut fresh = attach;
    fresh.fresh_tenant_disposition = Some(proto::TenantDisposition {
        disposition: Some(proto::tenant_disposition::Disposition::Restricted(proto::RestrictedTenant {
            identities: vec![proto::IdentitySelector { identity: Some(proto::identity_selector::Identity::Local(proto::identity_selector::Local {
                realm: "cell".into(), subject: "recipient".into(), incarnation: vec![1; 16].into(),
            })) }], explicit_ceilings: Vec::new(),
        })),
    });
    fresh.fresh_publication_consent = Some(proto::CopyPublicationConsent {
        subject_public_key: Vec::new().into(), signed_statement: Vec::new().into(),
    });
    let reply = client.attach(with_chain(fresh, &publish)).await.unwrap().into_inner();
    assert!(matches!(reply.outcome, Some(proto::attach_reply::Outcome::Refusal(refusal))
        if matches!(refusal.reason, Some(Reason::Forbidden(_)))));
    let successor = proto::SealTerminalRequest {
        database_id: create.database_id.clone(),
        retry_key: create.retry_key.clone(),
        expected_head: Some(NamedCut { database_id: create.database_id.clone(), position: Some(1), time_micros: None }),
        capture_digest: vec![0; 32].into(),
        retain_for: Some(60),
        cause: Some(proto::seal_terminal_request::Cause::SuccessorDatabaseId(uuid::Uuid::from_u128(14).as_bytes().to_vec().into())),
        mode: proto::LifecycleMode::Order.into(),
    };
    let reply = client.seal_terminal(with_chain(successor, &shape)).await.unwrap().into_inner();
    assert!(matches!(reply.outcome, Some(proto::seal_terminal_reply::Outcome::Refusal(refusal))
        if matches!(refusal.reason, Some(Reason::Forbidden(_)))));

    let created = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let reply = client.create(with_chain(create.clone(), &recover)).await.unwrap().into_inner();
            match reply.outcome.unwrap() {
                proto::create_reply::Outcome::Created(created) => break created,
                proto::create_reply::Outcome::Refusal(refusal) if matches!(refusal.reason, Some(Reason::Unavailable(_))) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                outcome => panic!("unexpected Create outcome: {outcome:?}"),
            }
        }
    }).await.unwrap();
    assert_eq!(created.database_id, create.database_id);
    assert_eq!(created.scope.as_ref().unwrap().pool, "pool-b");
    assert!(created.birth.is_some());
    let declaration = records.founder_authority(&cell, database).await.unwrap();
    assert_eq!(declaration.stale_work_bound(), StaleWorkBound::Declared(initial_bound));
    assert_eq!(declaration.entry_revision(), std::num::NonZeroU64::MIN);
    let mut conflicting = create.clone();
    conflicting.stale_work_bound_micros = Some(initial_bound + 1);
    let conflict = client.create(with_chain(conflicting, &recover)).await.unwrap().into_inner();
    assert!(matches!(conflict.outcome, Some(proto::create_reply::Outcome::Refusal(refusal))
        if matches!(refusal.reason, Some(Reason::Forbidden(_))) && refusal.effect == Effect::NotApplied as i32));
    assert_eq!(records.founder_authority(&cell, database).await.unwrap(), declaration);
    let published = records.read_named_route(&cell, &create.name).await.unwrap().unwrap().value;
    assert_eq!(published.database, database);
    assert_eq!(published.pool.as_str(), "pool-b");
    let realm = CellName::try_from(MEMORY_CELL.to_owned()).unwrap();
    let binding = records.binding(&cell, database).await.unwrap().unwrap();
    let stable_key = membership.delegate.digest();
    assert!(binding.access.admits(Some(rtdb_domain::tenant::TenantMember::CapabilityKey { cell: &realm, key_digest: stable_key })));
    assert!(!binding.access.admits(Some(rtdb_domain::tenant::TenantMember::CapabilityKey { cell: &realm, key_digest: holder })));
    let birth = Coverage::Database {
        id: *database.0.as_bytes(),
        birth_key: rtdb_log::feed_key::at_birth(&[], database.0),
        labels: LabelCoverage::All,
    };
    let grant = delegated(holder, birth.clone(), Access::READ);
    let mut data = rtdb_adapter_api::DataClient::new(hosted_channel(
        &media, target_serving.client.as_ref().unwrap(), "pool-b", tls,
    ).await);
    let read = rtdb_adapter_api::data::v1::ReadRequest {
        database: create.name.clone(),
        identity: Some(rtdb_adapter_api::data::v1::read_request::Identity::DatabaseId(create.database_id.clone())),
        selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::MinCut(0)),
        wait_millis: 10_000,
        ..Default::default()
    };
    assert!(data.read(with_chain(read.clone(), &other_root)).await.is_err());
    let reply = data.read(with_chain(read.clone(), &grant)).await.unwrap().into_inner().message().await.unwrap().unwrap();
    let page = match reply.outcome {
        Some(ReadOutcome::Page(page)) => page,
        outcome => panic!("expected the creator's read page: {outcome:?}"),
    };
    assert_eq!(page.cut.unwrap().database_id, create.database_id);
    let address = target_serving.client.as_ref().unwrap();
    let (_, rotated_holder, rotated_tls) = hosted_cell_client(&media, address, "pool-b").await;
    assert_ne!(rotated_holder, holder);
    let mut rotated = rtdb_adapter_api::DataClient::new(hosted_channel(&media, address, "pool-b", rotated_tls).await);
    let rotated_signer = PoolSigner::new(1, &[49; 32]);
    let narrower = Delegation {
        parent_digest: Chain::link_digest(&membership), delegate: rotated_signer.slot().key().clone(),
        coverage: birth.clone(), access: Some(Access::READ), ..membership.clone()
    };
    let replacement_leaf = Leaf {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
        cell: membership.cell.clone(), root: membership.root.clone(), root_version: membership.root_version,
        parent_digest: Chain::link_digest(&narrower), subject_key: rotated_holder, coverage: birth, rights,
        access: Some(Access::READ), expires_at: Timestamp(now.as_micros() + 120_000_000),
    };
    let replacement = Chain::delegated(
        membership.cell.clone(), membership.root.clone(), membership.root_version, signed_membership.clone(),
        vec![Signed::sign(&narrower, &delegate).unwrap()], Signed::sign(&replacement_leaf, &rotated_signer).unwrap(),
    ).unwrap();
    let renewed = rotated.read(with_chain(read, &replacement)).await.unwrap().into_inner().message().await.unwrap().unwrap();
    assert!(matches!(renewed.outcome, Some(ReadOutcome::Page(page))
        if page.cut.as_ref().is_some_and(|cut| cut.database_id == create.database_id)));
    let replayed = client.create(with_chain(create, &recover)).await.unwrap().into_inner();
    assert_eq!(replayed.outcome, Some(proto::create_reply::Outcome::Created(created)));

    drop(client);
    caller.shutdown();
    target.shutdown();
    caller_run.await.unwrap().unwrap();
    target_run.await.unwrap().unwrap();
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
    assert_eq!(refused.code, crate::errors::CERTIFICATE_ROLE);

    let mut providers = media.ingress_providers(ingress_trust(&media)).await.unwrap();
    let Providers::Ingress(edge) = &mut providers else { unreachable!() };
    (edge.identity, edge.certification) = media.issue_identity("pool-a", rtdb_identity::PoolRole::Member).await.unwrap();
    let refused = assemble(spec(MEMORY_CELL), providers).await.err().unwrap();
    assert_eq!(refused.code, crate::errors::CERTIFICATE_ROLE);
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
            options: rtdb_cell::edge::ingress::IngressOptions::default(),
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
async fn one_cell_ingress_tls_session_serves_two_authorized_pools_and_refuses_the_sni_pool() {
    use rtdb_adapter_api::data::v1 as data;
    use rtdb_domain::names::PoolName;
    use super::family_ingress::{FamilyIngress, with_family_ingress};

    with_family_ingress(async |FamilyIngress { authorization, channel, root_id, child_id, reader: chain, root_only, .. }| {
        let mut data_client = rtdb_adapter_api::DataClient::new(channel);
        let pool_a = PoolName::try_from("pool-a".to_owned()).unwrap();
        let pool_b = PoolName::try_from("pool-b".to_owned()).unwrap();
        let query = data::ReadRequest {
            database: "family-root".into(),
            identity: Some(data::read_request::Identity::DatabaseId(root_id.0.as_bytes().to_vec().into())),
            queries: vec![data::Query {
                predicate: Some(data::Predicate {
                    table: Some(rtdb_adapter_api::typed::table_to_wire(&rtdb_typed::erase::binding::table())),
                    families: vec![bytes::Bytes::from_static(b"bindings")],
                    ..Default::default()
                }),
                shape: Some(data::query::Shape::FamilySubjects(data::query::FamilySubjects {
                    subject: bytes::Bytes::from_static(&[5; 32]),
                    limit: 1,
                    after: Default::default(),
                    work_budget: Some(data::WorkBudget { member_visits: 256, rows_scanned: 1 }),
                })),
                ..Default::default()
            }],
            ..Default::default()
        };
        let family_read = |capability: &rtdb_trust::capability::Chain| {
            let mut call = with_chain(query.clone(), capability);
            call.metadata_mut().insert("authorization", authorization.parse().unwrap());
            call.metadata_mut().append("x-rtdb-require", "typed.family-subject-hits".parse().unwrap());
            rtdb_wire::grpc::pool::target(&mut call, &pool_a);
            call
        };
        let refused = match data_client.read(family_read(&root_only)).await {
            Err(status) => status,
            Ok(mut response) => response.get_mut().message().await.unwrap_err(),
        };
        assert_eq!(refused.code(), tonic::Code::PermissionDenied);
        let mut pages = data_client.read(family_read(&chain)).await.unwrap().into_inner();
        let response = pages.message().await.unwrap().unwrap();
        assert!(matches!(response.outcome, Some(data::read_reply::Outcome::Page(page)) if page.complete));
        assert!(pages.message().await.unwrap().is_none());
        let mut budgeted = family_read(&chain);
        let Some(data::query::Shape::FamilySubjects(scan)) = &mut budgeted.get_mut().queries[0].shape else { unreachable!() };
        scan.work_budget.as_mut().unwrap().member_visits = 1;
        let mut pages = data_client.read(budgeted).await.unwrap().into_inner();
        let response = pages.message().await.unwrap().unwrap();
        let Some(data::read_reply::Outcome::Page(page)) = response.outcome else { panic!("expected a budgeted page") };
        assert!(!page.complete);
        assert!(matches!(page.answers[0].answer.as_ref(), Some(data::answer::Answer::FamilySubjects(found))
            if found.hits.is_empty() && !found.next.is_empty()));
        assert!(pages.message().await.unwrap().is_none());

        let mut point = with_chain(data::FamilyMemberPageRequest {
            query: Some(query.clone()),
            routed: Some(data::RoutedFamilyMember {
                root: root_id.0.as_bytes().to_vec().into(),
                member: child_id.0.as_bytes().to_vec().into(),
                authorized_pool: pool_a.as_str().to_owned(),
            }),
            ..Default::default()
        }, &chain);
        point.metadata_mut().insert("authorization", authorization.parse().unwrap());
        rtdb_wire::grpc::pool::target_family_member(&mut point, &pool_b, &pool_a);
        let member = data_client.family_member_page(point).await.unwrap().into_inner();
        assert_eq!(member.member_database_id.as_ref(), child_id.0.as_bytes());
        drop(data_client);
    }).await;
}

/// The account beside each chain owns the installation, so a refusal here is about the chain alone.
#[tokio::test]
async fn a_hosted_chain_swaps_a_fence_lineage_only_with_write_on_the_next_ledger() {
    use rtdb_adapter_api::data::v1::{SwapFenceLineageRequest, swap_fence_lineage_reply::Outcome};
    use rtdb_domain::names::PoolName;
    use rtdb_trust::{access::Access, rights::{Right, RightSet}};
    use rtdb_typed::fence::FenceLineage;
    use super::family_ingress::{FamilyIngress, with_family_ingress};

    with_family_ingress(async |FamilyIngress { authorization, channel, root_id, local_id, grant, .. }| {
        let mut client = rtdb_adapter_api::DataClient::new(channel);
        let pool = PoolName::try_from("pool-a".to_owned()).unwrap();
        let first = FenceLineage::first(rtdb_value::coord::DatabaseId(root_id.0.into_bytes()));
        let next = bytes::Bytes::copy_from_slice(&first.bytes());
        let swap = |chain: &rtdb_trust::capability::Chain| {
            let mut call = with_chain(SwapFenceLineageRequest {
                next: next.clone(), sealed_ids: Vec::new(), sealed_below: next.clone(), lineage: "custody".into(), listed: Some(0),
            }, chain);
            call.metadata_mut().insert("authorization", authorization.parse().unwrap());
            rtdb_wire::grpc::pool::target(&mut call, &pool);
            call
        };
        let read = RightSet::only(Right::Read);
        let write = read.with(Right::Write);
        let both = Access::READ.union(Access::WRITE);
        for refused in [grant(root_id, read, Access::READ), grant(local_id, write, both)] {
            assert_eq!(client.swap_fence_lineage(swap(&refused)).await.unwrap_err().code(), tonic::Code::Unauthenticated);
        }
        let writer = grant(root_id, write, both);
        let swapped = client.swap_fence_lineage(swap(&writer)).await.unwrap().into_inner();
        assert!(matches!(swapped.outcome, Some(Outcome::Swapped(_))), "{swapped:?}");
        assert_eq!(swapped.stamp.as_ref().unwrap().stamp.as_ref().unwrap().lineage, next);
        assert_eq!(client.swap_fence_lineage(swap(&writer)).await.unwrap().into_inner(), swapped, "a repeated swap changes nothing");
        drop(client);
    }).await;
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
            clock_bounds: logkeeper_contract::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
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
        heads: rtdb_log::scoped_head::HeadCensus::new(media.heads.clone()),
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
            clock_bounds: logkeeper_contract::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }),
    };
    let refused = assemble(spec, non_control).await.err().unwrap();
    assert_eq!(refused.code.name, "rtdb.multi/control-pool");
    assert_eq!(refused.category(), AnomalyCategory::Forbidden);
}

#[tokio::test]
async fn surviving_recovery_read_reaches_control_without_a_writer_and_reports_disabled() {
    use rtdb_adapter_api::{OperatorClient, operator::v1::{
        ReadSurvivingRecoveryCertificateRequest, read_surviving_recovery_certificate_reply::Outcome,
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
            clock_bounds: logkeeper_contract::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }),
    };
    let (handle, driver) = assemble(spec, media.control_providers().await.unwrap()).await.unwrap();
    let mut lifecycle = handle.lifecycle();
    let run = tokio::spawn(driver.run());
    let address = tokio::time::timeout(Duration::from_secs(10), lifecycle.serving()).await.unwrap().unwrap().operator.unwrap();
    let channel = rtdb_adapter_server::admin::root_admin::connect_operator(&dialer, &address.to_string()).await.unwrap();
    let mut client = OperatorClient::new(channel);
    let mut request = ReadSurvivingRecoveryCertificateRequest {
        source_cell: "lost".into(),
        source_database_id: vec![1; 16].into(),
        manifest_digest: vec![2; 31].into(),
        installation: None,
    };
    assert_eq!(client.read_surviving_recovery_certificate(request.clone()).await.unwrap_err().code(), tonic::Code::InvalidArgument);
    request.manifest_digest = vec![2; 32].into();
    let reply = client.read_surviving_recovery_certificate(request).await.unwrap().into_inner();
    assert!(matches!(reply.outcome, Some(Outcome::RecoveryCertificateUnavailable(_))));
    handle.shutdown();
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn operator_edits_grants_only_on_the_operator_port_and_loses_access_on_revocation() {
    use rtdb_adapter_server::admin::root_admin::{OperatorRootAdmin, connect_operator};
    use rtdb_adapter_api::{OperatorClient, operator::v1::RevokePrincipalRequest};
    use rtdb_trust::{capability::{Coverage, LabelCoverage, PoolSigner, RootCeiling}, rights::{Right, RightSet}};
    use sha2::{Digest, Sha256};

    let media = media();
    let (control, driver) = assemble(media.embedded_control_spec(), media.control_providers().await.unwrap()).await.unwrap();
    let run = tokio::spawn(driver.run());
    let serving = control.lifecycle().serving().await.unwrap();
    let address = serving.operator.unwrap().to_string();
    let (alice, _) = operator_dialer(&media, "alice");
    assert!(OperatorRootAdmin::connect(&alice, &serving.peer.unwrap().to_string()).await.is_err());
    let mut admin = OperatorRootAdmin::connect(&alice, &address).await.unwrap();
    let signed = PoolSigner::new(1, &[3; 32]).slot().rule();
    let root_id = "custodian".to_owned();
    let narrow = RootCeiling {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
        coverage: Coverage::Database { id: [1; 16], birth_key: vec![1], labels: LabelCoverage::All },
        rights: RightSet::only(Right::Read),
    };
    let wide = RootCeiling {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
        coverage: Coverage::Cell,
        rights: RightSet::only(Right::Read).with(Right::Write),
    };

    let initial = admin.read().await.unwrap();
    assert!(initial.roots.is_empty());
    let version = initial.version + 1;
    admin.register(version, &root_id, serde_json::to_vec(&signed).unwrap(), serde_json::to_vec(&narrow).unwrap()).await.unwrap();
    let roots = admin.read().await.unwrap();
    assert_eq!(roots.roots[0].root_id, root_id);
    assert_eq!(roots.roots[0].maximum_scope, serde_json::to_vec(&narrow).unwrap());
    admin.widen(version + 1, &root_id, serde_json::to_vec(&wide).unwrap()).await.unwrap();
    assert_eq!(admin.read().await.unwrap().roots[0].maximum_scope, serde_json::to_vec(&wide).unwrap());
    admin.remove(version + 2, &root_id).await.unwrap();
    assert!(admin.read().await.unwrap().roots.is_empty());

    let (bob, _) = operator_dialer(&media, "bob");
    let mut revoker = OperatorClient::new(connect_operator(&bob, &address).await.unwrap());
    let principal = Sha256::new_with_prefix(b"rtdb.authz/operator/v1\0")
        .chain_update((MEMORY_CELL.len() as u64).to_be_bytes()).chain_update(MEMORY_CELL).chain_update("alice").finalize().to_vec();
    revoker.revoke_principal(RevokePrincipalRequest { principal }).await.unwrap();
    assert!(admin.read().await.is_err());
    let (renewed, _) = operator_dialer(&media, "alice");
    assert!(OperatorRootAdmin::connect(&renewed, &address).await.unwrap().read().await.is_err());
    assert_eq!(OperatorRootAdmin::connect(&bob, &address).await.unwrap().read().await.unwrap().version, version + 3);
    drop((admin, revoker));
    control.shutdown();
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn operator_reservation_limits_require_a_routed_dedicated_birth_and_the_current_revision() {
    use rtdb_adapter_api::{OperatorClient, operator::v1::{ReservationLimits, SetReservationLimitsRequest}};
    use rtdb_cell_records::records::{ControlRecords, NamedRecord};
    use rtdb_store::register::{Db, Pool};
    use rtdb_typed::reservation::{ChargingLimits, DatabaseOrdering, StockLimit};

    let media = media();
    let (control, driver) = assemble(media.embedded_control_spec(), media.control_providers().await.unwrap()).await.unwrap();
    let run = tokio::spawn(driver.run());
    let endpoint = control.lifecycle().serving().await.unwrap().operator.unwrap();
    let (dialer, _) = operator_dialer(&media, "tester");
    let channel = rtdb_adapter_server::admin::root_admin::connect_operator(&dialer, &endpoint.to_string()).await.unwrap();
    let mut client = OperatorClient::new(channel);
    let records = ControlRecords::new(media.registers.clone());
    let cell = Cell::new(MEMORY_CELL);
    let database = Db(uuid::Uuid::from_u128(12));
    let mut birth = NamedRecord::at_birth(None, Some(rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()));
    birth.ordering = DatabaseOrdering::DedicatedFifo(ChargingLimits {
        attempt_lease_micros: 10.try_into().unwrap(),
        stock: StockLimit { count: 3.try_into().unwrap(), lease_micros: 100.try_into().unwrap() },
    });
    records.create_named(&cell, database, &birth).await.unwrap().applied().unwrap();
    let edit = |expected_revision, count: Option<u32>| SetReservationLimitsRequest {
        database_id: database.0.as_bytes().to_vec(), expected_revision,
        limits: count.map(|count| ReservationLimits { count, attempt_lease_micros: 10, lease_micros: 100 }),
    };
    assert!(client.set_reservation_limits(edit(0, Some(2))).await.is_err());
    records.publish_unnamed_route(&cell, &Pool::new("orders"), database).await.unwrap();
    assert!(client.set_reservation_limits(edit(0, Some(4))).await.is_err());
    let first = client.set_reservation_limits(edit(0, Some(2))).await.unwrap().into_inner();
    assert!(first.recorded);
    assert_eq!(first.revision, 1);
    assert_eq!(first.limits, edit(0, Some(2)).limits);
    assert_eq!(client.set_reservation_limits(edit(0, Some(2))).await.unwrap().into_inner(), first);
    let conflict = client.set_reservation_limits(edit(0, None)).await.unwrap().into_inner();
    assert!(!conflict.recorded);
    assert_eq!(conflict.limits, first.limits);
    let disabled = client.set_reservation_limits(edit(1, None)).await.unwrap().into_inner();
    assert!(disabled.recorded);
    assert_eq!((disabled.revision, disabled.limits), (2, None));
    drop(client);
    control.shutdown();
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn control_operator_repeats_a_terminal_principal_revocation_receipt() {
    use rtdb_adapter_api::OperatorClient;
    use rtdb_adapter_api::operator::v1::RevokePrincipalRequest;

    let media = media();
    let (dialer, _) = operator_dialer(&media, "tester");
    let spec = ProcessSpec {
        probe: None,
        role: Role::Control(ControlSections {
            peer: "127.0.0.1:0".parse().unwrap(), operator: "127.0.0.1:0".parse().unwrap(), advertise_host: None, home_account: None, assignment_root: None,
            genesis_databases: Vec::new(), clock_bounds: logkeeper_contract::ClockBounds::DEFAULT, legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }),
    };
    let (handle, driver) = assemble(spec, media.control_providers().await.unwrap()).await.unwrap();
    let mut lifecycle = handle.lifecycle();
    let run = tokio::spawn(driver.run());
    let address = tokio::time::timeout(Duration::from_secs(10), lifecycle.serving()).await.unwrap().unwrap().operator.unwrap();
    let channel = rtdb_adapter_server::admin::root_admin::connect_operator(&dialer, &address.to_string()).await.unwrap();
    let mut client = OperatorClient::new(channel.clone());
    let invalid = RevokePrincipalRequest { principal: vec![1; 31] };
    assert_eq!(client.revoke_principal(invalid).await.unwrap_err().code(), tonic::Code::InvalidArgument);
    let records = rtdb_cell_due::due_store::DueStore::new(media.registers.clone()).control_records();
    let cell = Cell::new(MEMORY_CELL);
    assert!(records.terminal_principal_revocations(&cell).await.unwrap().is_empty());

    let request = RevokePrincipalRequest { principal: vec![1; 32] };
    let first = client.revoke_principal(request.clone()).await.unwrap().into_inner();
    assert_eq!(first.principal, request.principal);
    let id = uuid::Uuid::from_slice(&first.revocation_id).unwrap();
    assert!(!id.is_nil());
    assert_eq!(OperatorClient::new(channel).revoke_principal(request).await.unwrap().into_inner(), first);
    let installed = records.terminal_principal_revocations(&cell).await.unwrap();
    assert_eq!(installed.rows().len(), 1);
    assert_eq!(installed.get(&[1; 32]).unwrap().revocation_id(), id);

    drop(client);
    handle.shutdown();
    assert_eq!(lifecycle.stopped().await, HostExit::Drained);
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn control_operator_records_cell_accounts_over_operator_v1() {
    use rtdb_adapter_api::{OperatorClient, operator::v1 as proto};
    use rtdb_domain::cell_account::AccountId;
    use proto::CellAccountState::{Closed, Open};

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
            clock_bounds: logkeeper_contract::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }),
    };
    let (handle, driver) = assemble(spec, media.control_providers().await.unwrap()).await.unwrap();
    let mut lifecycle = handle.lifecycle();
    let run = tokio::spawn(driver.run());
    let address = tokio::time::timeout(Duration::from_secs(10), lifecycle.serving()).await.unwrap().unwrap().operator.unwrap();
    let channel = rtdb_adapter_server::admin::root_admin::connect_operator(&dialer, &address.to_string()).await.unwrap();
    let mut client = OperatorClient::new(channel);
    let account_id = "000011112222".to_owned();
    let get = proto::GetCellAccountRequest { account_id: account_id.clone() };
    assert_eq!(client.get_cell_account(get.clone()).await.unwrap().into_inner().current, None);
    let response = client.set_cell_account(proto::SetCellAccountRequest {
        account_id: account_id.clone(), expected_revision: 0, state: Open as i32,
    }).await.unwrap().into_inner();
    assert!(matches!(response.outcome, Some(proto::set_cell_account_reply::Outcome::Recorded(record)) if record.revision == 1));

    let other = "222233334444".to_owned();
    client.set_cell_account(proto::SetCellAccountRequest {
        account_id: other.clone(), expected_revision: 0, state: Open as i32,
    }).await.unwrap();
    drop(client.set_cell_account(proto::SetCellAccountRequest {
        account_id: account_id.clone(), expected_revision: 1, state: Closed as i32,
    }).await.unwrap());
    drop(client);

    let channel = rtdb_adapter_server::admin::root_admin::connect_operator(&dialer, &address.to_string()).await.unwrap();
    let mut client = OperatorClient::new(channel);
    let closed = proto::CellAccountRecord { revision: 2, state: Closed as i32 };
    assert_eq!(client.get_cell_account(get).await.unwrap().into_inner().current, Some(closed.clone()));
    let first = client.list_cell_accounts(proto::ListCellAccountsRequest { after_account_id: None, limit: 1 })
        .await.unwrap().into_inner();
    assert_eq!(first.accounts, vec![proto::CellAccountEntry { account_id: account_id.clone(), record: Some(closed) }]);
    assert_eq!(first.next_after_account_id.as_ref(), Some(&account_id));
    let last = client.list_cell_accounts(proto::ListCellAccountsRequest { after_account_id: first.next_after_account_id, limit: 1 })
        .await.unwrap().into_inner();
    assert_eq!(last.accounts, vec![proto::CellAccountEntry {
        account_id: other, record: Some(proto::CellAccountRecord { revision: 1, state: Open as i32 }),
    }]);
    assert_eq!(last.next_after_account_id, None);

    let home = "111122223333".to_owned();
    let refused = client.set_cell_account(proto::SetCellAccountRequest {
        account_id: home.clone(), expected_revision: 0, state: Open as i32,
    }).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    for account_id in [home, "not-an-account".to_owned()] {
        let refused = client.get_cell_account(proto::GetCellAccountRequest { account_id }).await.unwrap_err();
        assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    }
    let refused = client.list_cell_accounts(proto::ListCellAccountsRequest {
        after_account_id: Some(String::new()), limit: 1,
    }).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);

    drop(client);
    handle.shutdown();
    assert_eq!(lifecycle.stopped().await, HostExit::Drained);
    run.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_control_process_registers_the_deployments_assignment_root_at_genesis_and_never_again() {
    let media = media();
    let key = |seed| rtdb_trust::capability::PoolSigner::new(1, &[seed; 32]).slot().key().clone();
    let grants = rtdb_cell_records::grant_roots::GrantRoots::new(media.registers.clone(), Cell::new(MEMORY_CELL));
    let assignment = rtdb_domain::names::RootId::try_from(rtdb_trust::access::ASSIGNMENT_ROOT.to_owned()).unwrap();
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
                clock_bounds: logkeeper_contract::ClockBounds::DEFAULT,
                legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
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
    use rtdb_cell_records::name::DatabaseName;
    use rtdb_cell_records::records::ControlRecords;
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
                tenant_grants: Some(rtdb_domain::tenant::TenantSelectors::try_from(std::collections::BTreeSet::from([
                    rtdb_domain::tenant::TenantSelector::CapabilityKey {
                        cell: rtdb_domain::names::CellName::try_from(MEMORY_CELL.to_owned()).unwrap(),
                        key_digest: [11; 32],
                    },
                ])).unwrap()),
                explicit_ceilings: Default::default(),
            }],
            clock_bounds: logkeeper_contract::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }),
    };

    let control_providers = media.control_providers().await.unwrap();
    let (control_handle, control_driver) = assemble(control(id), control_providers).await.unwrap();
    let control_run = tokio::spawn(control_driver.run());
    let cache = tempfile::tempdir().unwrap();
    let mut node = node_spec(&media, cache.path());
    let Role::Node(sections) = &mut node.role else { unreachable!() };
    sections.configuration = crate::config::NodeConfiguration::from_yaml_with_environment(
        "compactor: {threads: 0}",
        &|key| (key == "RTDB_PASSWORD").then(|| "secret".to_owned()), false, std::time::UNIX_EPOCH,
    ).unwrap();
    let (node_handle, node_driver) = assemble(node, media.providers(pool.as_str()).await.unwrap()).await.unwrap();
    let node_run = tokio::spawn(node_driver.run());
    let mut lifecycle = control_handle.lifecycle();
    tokio::time::timeout(Duration::from_secs(45), lifecycle.serving()).await.unwrap().unwrap();
    let route = records.read_named_route(&cell, name).await.unwrap().unwrap().value;
    assert_eq!((route.database, &route.pool), (id, &pool));
    let declaration = records.founder_authority(&cell, id).await.unwrap();
    assert_eq!(declaration.founder(), *id.0.as_bytes());
    assert_eq!(declaration.stale_work_bound(), rtdb_tx::founder_authority::StaleWorkBound::Declared(initial_bound));
    assert_eq!(records.name(&pool, name).await.unwrap().unwrap().value.serving(), Some(id));
    assert_eq!(records.named(&cell, id).await.unwrap().unwrap().value.feed_key.as_slice(), id.0.as_bytes());
    let binding = records.binding(&cell, id).await.unwrap().unwrap();
    assert!(binding.access.admits(Some(rtdb_domain::tenant::TenantMember::Local { subject: name, incarnation: rtdb_domain::tenant::AccountIncarnation::ROOT })));
    assert!(!binding.access.admits(Some(rtdb_domain::tenant::TenantMember::Local { subject: "another-account", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) })));
    let realm = rtdb_domain::names::CellName::try_from(MEMORY_CELL.to_owned()).unwrap();
    assert!(binding.access.admits(Some(rtdb_domain::tenant::TenantMember::CapabilityKey { cell: &realm, key_digest: [11; 32] })));
    assert!(!binding.access.admits(Some(rtdb_domain::tenant::TenantMember::CapabilityKey { cell: &realm, key_digest: [12; 32] })));
    tokio::time::timeout(Duration::from_secs(10), node_handle.lifecycle().serving()).await.unwrap().unwrap();
    let attachment = node_handle.attach(name).await.unwrap();
    #[cfg(feature = "sim")]
    {
        let (segment, through) = node_handle.simulated_writer(&attachment).await.unwrap();
        assert_eq!(segment.genesis.db.db.0.to_be_bytes(), *id.0.as_bytes());
        assert!(through >= segment.genesis.predecessor_end());
        assert!(control_handle.simulated_writer(&attachment).await.is_err());
    }
    let server = attachment.session();
    let principal = server.authenticator().verify_password(name, "secret").await.unwrap();
    #[cfg(feature = "sim")]
    {
        let unused = rtdb_value::retry_identity::RetryIdentity::perpetual([23; 16]).unwrap();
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
    assert_eq!(error.code, rtdb_cell_records::errors::GENESIS_DATABASE_CONFLICT);
    assert_eq!(run.await.unwrap().unwrap_err().code, error.code);
    assert!(records.named(&cell, other).await.unwrap().is_none());
    assert!(records.founder_authority(&cell, other).await.is_err());
    node_handle.shutdown();
    node_run.await.unwrap().unwrap();
}

#[tokio::test]
async fn admin_create_provisions_the_kernel_only_on_the_commissioned_database() {
    use rtdb_adapter_api::data::v1::read_reply::Outcome;
    use rtdb_auth::{AuthConfig, Method, MethodRule, PasswordHash, PolicyGrant, Right, RightSet};
    use rtdb_cell::{admin::{Reply, Request}, peer};
    use rtdb_cell_records::records::ControlRecords;
    use rtdb_store::register::Pool;
    use rtdb_domain::tenant::TenantMember;

    let media = media();
    let records = ControlRecords::new(media.registers.clone());
    let cell = Cell::new(MEMORY_CELL);
    let pool = Pool::new("pool-a");
    let grant = PolicyGrant::rights(RightSet::only(Right::Read).with(Right::ReadProtected)).with_control().unwrap();
    let auth = AuthConfig::UserList {
        users: [("kernel".to_owned(), rtdb_auth::LocalAccount::new(PasswordHash::bcrypt("kernel-secret").unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [("kernel".to_owned(), [("ledger".to_owned(), grant.clone()), ("other".to_owned(), grant)].into())].into(),
    };
    let mut control_spec = media.embedded_control_spec();
    let Role::Control(control_sections) = &mut control_spec.role else { unreachable!() };
    control_sections.configured_access = auth.clone();
    let (control, control_driver) = assemble(control_spec, media.control_providers().await.unwrap()).await.unwrap();
    let control_run = tokio::spawn(control_driver.run());
    let cache = tempfile::tempdir().unwrap();
    let mut node = hosted_node_spec(&media, cache.path(), "cell");
    let Role::Node(sections) = &mut node.role else { unreachable!() };
    sections.configuration.auth = auth;
    let (node, node_driver) = assemble(node, media.providers(pool.as_str()).await.unwrap()).await.unwrap();
    let node_run = tokio::spawn(node_driver.run());
    let address = tokio::time::timeout(Duration::from_secs(45), control.lifecycle().serving()).await.unwrap().unwrap();
    let serving = tokio::time::timeout(Duration::from_secs(45), node.lifecycle().serving()).await.unwrap().unwrap();
    let address = peer::advertised(&address.operator.unwrap(), None).unwrap();
    let (operator, _) = operator_dialer(&media, "tester");

    let request = serde_json::from_str(r#"{
        "operation":"create","name":"ledger","pool":"pool-a",
        "statement":"5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a",
        "stale_work_bound_micros":30,
        "tenant_grants":[{"kind":"local","realm":"memory","subject":"kernel","incarnation":"01010101-0101-0101-0101-010101010101"}]
    }"#).unwrap();
    let Reply::Created { db: ledger, .. } = operator.request_admin(&address, request).await.unwrap()
        else { panic!("expected the commissioned database") };
    assert!(records.binding(&cell, ledger).await.unwrap().unwrap().access.admits(Some(TenantMember::Local { subject: "kernel", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) })));
    assert!(!records.binding(&cell, ledger).await.unwrap().unwrap().access
        .admits(Some(TenantMember::Local { subject: "kernel", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([2; 16]) })),
        "a reassigned name is not the audience the operator granted");

    let revision = std::num::NonZeroU64::MIN;
    let read = Request::ReadStaleWorkBound { founder: ledger };
    assert_eq!(operator.request_admin(&address, read.clone()).await.unwrap(),
        Reply::StaleWorkBound { founder: ledger, revision, bound_micros: Some(30) });
    let now = media.effects.wall().now().as_millis();
    let mut retry_key = [1; 32];
    retry_key[..8].copy_from_slice(&now.to_be_bytes());
    let raise = Request::RaiseStaleWorkBound {
        founder: ledger, expected_revision: revision, bound_micros: 40, retry_key,
    };
    let first = Reply::StaleWorkBound { founder: ledger, revision: revision.checked_add(1).unwrap(), bound_micros: Some(40) };
    assert_eq!(operator.request_admin(&address, raise.clone()).await.unwrap(), first);
    let (other_operator, _) = operator_dialer(&media, "other");
    let foreign = other_operator.request_admin(&address, raise.clone()).await.unwrap_err();
    assert!(foreign.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::OptimisticConflict)));
    assert_eq!(operator.request_admin(&address, raise).await.unwrap(), first);
    assert_eq!(operator.request_admin(&address, read).await.unwrap(), first);

    retry_key[31] = 2;
    let lowered = Request::RaiseStaleWorkBound {
        founder: ledger, expected_revision: revision.checked_add(1).unwrap(), bound_micros: 39, retry_key,
    };
    let refusal = operator.request_admin(&address, lowered).await.unwrap_err();
    assert_eq!(refusal.kind, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::StaleWorkBoundLowered));

    let request = serde_json::from_str(r#"{"operation":"create","name":"other","pool":"pool-a","statement":"5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a"}"#).unwrap();
    let Reply::Created { db, .. } = operator.request_admin(&address, request).await.unwrap()
        else { panic!("expected the other database") };
    assert!(!records.binding(&cell, db).await.unwrap().unwrap().access.admits(Some(TenantMember::Local { subject: "kernel", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) })));
    assert_eq!(operator.request_admin(&address, Request::ReadStaleWorkBound { founder: db }).await.unwrap(),
        Reply::StaleWorkBound { founder: db, revision, bound_micros: None });

    let Reply::MemberPools { cell: listed, pools } = operator.request_admin(&address, Request::Members { pool: None }).await.unwrap()
        else { panic!("expected the Cell's pools") };
    assert_eq!((listed.as_str(), pools), (MEMORY_CELL, vec![Pool::new(rtdb_identity::CONTROL_POOL), pool.clone()]));
    let Reply::Members(members) = operator.request_admin(&address, Request::Members { pool: Some(pool.clone()) }).await.unwrap()
        else { panic!("expected the pool's members") };
    assert!(members.complete && members.unread.is_empty());
    let serving_node = members.members.iter()
        .find(|member| member.role == rtdb_cell_membership::membership::AdvertisedRole::Node).expect("the serving node");
    let settle = |instance| Request::SettleMember {
        pool: pool.clone(), node: serving_node.node.clone(), instance, because: "its host was terminated".into(),
    };
    for instance in [serving_node.instance, uuid::Uuid::from_u128(1)] {
        assert_eq!(operator.request_admin(&address, settle(instance)).await.unwrap_err().kind,
            rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict),
            "a serving member, or an instance nobody recorded, has no end to state");
    }

    let client_address = serving.client.as_ref().unwrap();
    let (_, _, tls) = hosted_cell_client(&media, client_address, pool.as_str()).await;
    let mut client = rtdb_adapter_api::DataClient::new(hosted_channel(&media, client_address, pool.as_str(), tls).await);
    let read = |name: &str, id: rtdb_store::register::Db| {
        let mut request = tonic::Request::new(rtdb_adapter_api::data::v1::ReadRequest {
            database: name.to_owned(),
            identity: Some(rtdb_adapter_api::data::v1::read_request::Identity::DatabaseId(id.0.as_bytes().to_vec().into())),
            selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::MinCut(0)),
            wait_millis: 10_000,
            ..Default::default()
        });
        request.metadata_mut().insert("authorization", "Basic a2VybmVsOmtlcm5lbC1zZWNyZXQ=".parse().unwrap());
        request
    };
    let reply = client.read(read("ledger", ledger)).await.unwrap().into_inner().message().await.unwrap().unwrap();
    let page = match reply.outcome {
        Some(Outcome::Page(page)) => page,
        outcome => panic!("expected the kernel's read page: {outcome:?}"),
    };
    assert_eq!(page.cut.unwrap().database_id.as_ref(), ledger.0.as_bytes());
    assert!(client.read(read("other", db)).await.is_err());

    use rtdb_adapter_api::operator::v1::{FinishBlockRequest, NodeTarget};
    let channel = rtdb_adapter_server::admin::root_admin::connect_operator(&operator, &address).await.unwrap();
    let mut maintenance = rtdb_adapter_api::OperatorClient::new(channel);
    let target = NodeTarget { pool: pool.to_string(), node: serving.node.unwrap() };
    let ledger_hold = node.attach("ledger").await.unwrap();
    let other_hold = node.attach("other").await.unwrap();
    let flush = |name: &str| FinishBlockRequest { target: Some(target.clone()), database: name.into() };
    assert!(maintenance.finish_block(flush("ledger")).await.is_err());
    for name in ["other", "ledger"] {
        let mut request = tonic::Request::new(flush(name));
        request.metadata_mut().insert("authorization", "Basic a2VybmVsOmtlcm5lbC1zZWNyZXQ=".parse().unwrap());
        let reply = maintenance.finish_block(request).await;
        assert_eq!(reply.is_ok(), name == "ledger", "{reply:?}");
    }
    drop((ledger_hold, other_hold));
    drop(maintenance);
    drop(client);
    assert!(operator.drain(&address, &target.pool, "not-a-node").await.is_err());
    operator.move_database(&address, &target.pool, &target.node, rtdb_value::coord::DatabaseId::from(ledger.0), None).await.unwrap();
    operator.drain(&address, &target.pool, &target.node).await.unwrap();
    assert_eq!(node.lifecycle().stopped().await, HostExit::Drained);
    node_run.await.unwrap().unwrap();
    control.shutdown();
    control_run.await.unwrap().unwrap();
}

/// A node dies after it created the successor and before Control recorded that. The order stands from before, so the
/// repeat of the request finishes that rotation and starts no second one.
#[tokio::test]
async fn an_operator_replaces_a_pool_kek_once_however_often_the_request_is_repeated() {
    use rtdb_cell::{admin::{Reply, Request}, peer};
    use rtdb_cell_records::records::ControlRecords;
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

    assert_eq!(operator.request_admin(&address, read()).await.unwrap(),
        Reply::PoolKek { pool: pool.clone(), generation: 0, created_by: None, unsettled: None });
    for unknown in ["pool-z", rtdb_identity::CONTROL_POOL] {
        let refused = operator.request_admin(&address, Request::RotatePoolKek { pool: Pool::new(unknown), replaces: 0 }).await.unwrap_err();
        assert!(matches!(refused.kind, Kind::Incorrect(IncorrectKind::Invalid) | Kind::Forbidden(_)), "{unknown}: {refused:?}");
        assert_eq!(records.pool_kek_order(&cell, &Pool::new(unknown), 0).await.unwrap(), None);
    }
    assert_eq!(operator.request_admin(&address, rotate(1)).await.unwrap_err().kind, moved);
    assert_eq!(records.pool_kek_order(&cell, &pool, 1).await.unwrap(), None, "a refused generation leaves no order");

    // The node created the successor and died, so its answer never reached Control.
    let lost = records.order_pool_kek(&cell, &pool, 0, "earlier", 5).await.unwrap();
    let keys = media.key_home.segment_keys().await.unwrap();
    assert_eq!(keys.rotate_pool_kek(pool.as_str(), 0).await.unwrap(), keyhome::Rotation::Replaced { by: 1 });
    assert_eq!(operator.request_admin(&address, read()).await.unwrap(),
        Reply::PoolKek { pool: pool.clone(), generation: 1, created_by: Some(lost.clone()), unsettled: None });
    let finished = operator.request_admin(&address, rotate(0)).await.unwrap();
    let Reply::PoolKekRotated { order } = &finished else { panic!("expected the finished rotation: {finished:?}") };
    assert_eq!((order.replaced, order.successor, &order.ordered), (0, 1, &lost.ordered));
    assert!(order.settled.as_ref().is_some_and(|settled| settled.by.ends_with(".tester")), "{order:?}");
    assert_eq!(other.request_admin(&address, rotate(0)).await.unwrap(), finished);
    assert_eq!(keys.pool_kek_generation(pool.as_str()).await.unwrap(), 1, "a repeat rotates nothing");

    // A rotation that Control orders itself, and then an outdated generation.
    let Reply::PoolKekRotated { order } = other.request_admin(&address, rotate(1)).await.unwrap()
        else { panic!("expected a new rotation") };
    assert_eq!((order.replaced, order.successor), (1, 2));
    assert!(order.ordered.by.ends_with(".other"));
    assert_eq!(operator.request_admin(&address, rotate(0)).await.unwrap_err().kind, moved);

    // Two rotations stand and Control never heard of the first. Its refusal of the outdated repeat settles that order.
    records.order_pool_kek(&cell, &pool, 2, "earlier", 6).await.unwrap();
    for from in [2, 3] {
        keys.rotate_pool_kek(pool.as_str(), from).await.unwrap();
    }
    assert_eq!(operator.request_admin(&address, rotate(2)).await.unwrap_err().kind, moved);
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
            clock_bounds: logkeeper_contract::ClockBounds::DEFAULT,
            legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
        }),
    };
    let ingress_spec = || ProcessSpec {
        probe: None,
        role: Role::Ingress(IngressSections {
            cell: Cell::new(MEMORY_CELL),
            listen: "127.0.0.1:0".parse().unwrap(),
            options: rtdb_cell::edge::ingress::IngressOptions::default(),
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
