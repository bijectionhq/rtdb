//! Disposable two-pool cell with a client-authenticated HTTP/2 ingress.
use rtdb_value::error::public;
use std::{sync::Arc, time::Duration};

use rtdb_store::register::{Cell, Db};
use rtdb_trust::capability::DatabaseToken;

use super::{MEMORY_CELL, MemoryMedia};
use crate::assemble::assemble;
use crate::spec::{ControlSections, IngressSections, NodeSections, ProcessSpec, Role};

pub(super) fn minimal_configuration() -> crate::config::NodeConfiguration {
    let mut configuration = crate::config::NodeConfiguration::from_engine(crate::config::yaml::parse_yaml("compactor: {threads: 0}\nauthn: !UserList {users: {}, rules: [], grants: {}}").unwrap(), std::time::UNIX_EPOCH).unwrap();
    configuration.grpc = None;
    configuration
}

pub(super) fn node_spec(media: &MemoryMedia, cache: &std::path::Path) -> ProcessSpec {
    let configuration = minimal_configuration();
    let allocation_limit_bytes = 512 << 20;
    let memory = configuration.execution_memory(allocation_limit_bytes).unwrap();
    ProcessSpec { probe: None, role: Role::Node(NodeSections {
        configuration, allocation_limit_bytes, memory,
        limits: media.limits(),
        scale: rtdb_log::keeper::Scale::default(),
        peer: "127.0.0.1:0".parse().unwrap(),
        client: "127.0.0.1:0".parse().unwrap(),
        local: None,
        advertise_host: None,
        cache_dir: cache.to_owned(),
        local_compaction: true,
        drain_within: crate::process::DRAIN_WITHIN,
        agent: rtdb_cell::agent::AgentOptions::default(),
        history_policy: rtdb_cell_registers::records::HistoryPolicy::default(),
        pool_class: None,
        max_nodes: None,
        follower_read_target: None,
    }) }
}

pub(super) fn hosted_node_spec(media: &MemoryMedia, cache: &std::path::Path, class: &str) -> ProcessSpec {
    let mut spec = node_spec(media, cache);
    let Role::Node(node) = &mut spec.role else { unreachable!() };
    node.configuration.grpc = Some(crate::config::GrpcSettings::default());
    node.configuration.auth = rtdb_auth::AuthConfig::SingleRootUser {
        password: rtdb_auth::Secret::new("secret"),
    };
    node.pool_class = Some(rtdb_cell_registers::pool_class::PoolClass::parse(class).unwrap());
    spec
}

pub(super) fn assignment_chain(
    signer: &rtdb_trust::capability::PoolSigner, subject_key: rtdb_crypto::KeyDigest,
    coverage: rtdb_trust::capability::Coverage, rights: rtdb_trust::rights::RightSet,
    access: rtdb_trust::access::Access, now: logkeeper_effects::WallTime,
) -> rtdb_trust::capability::DatabaseToken {
    use rtdb_trust::{
        access::ASSIGNMENT_ROOT,
        capability::{DatabaseToken, DatabaseClaims, RootRef},
    };
    let leaf = DatabaseClaims {
        pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
        cell: rtdb_domain::names::CellName::try_from(MEMORY_CELL.to_owned()).unwrap(),
        root: RootRef::Operator(rtdb_domain::names::RootId::try_from(ASSIGNMENT_ROOT.to_owned()).unwrap()),
        root_version: 1, issued_at: rtdb_value::timestamp::Timestamp(now.as_micros()), subject_key, coverage, rights,
        expires_at: rtdb_value::timestamp::Timestamp(now.as_micros() + 120_000_000),
        access: Some(access),
    };
    DatabaseToken::from_signed(rtdb_crypto::signed::Signed::sign(&leaf, signer).unwrap()).unwrap()
}

pub(super) fn with_chain<T>(body: T, chain: &rtdb_trust::capability::DatabaseToken) -> tonic::Request<T> {
    let mut request = tonic::Request::new(body);
    request.metadata_mut().insert("authorization", format!("Bearer {}", chain.encode_base64url()).parse().unwrap());
    request
}

/// The account that owns the database created by HostHandle::attach.
pub(super) const OWNER: &str = "Basic cnRkYjpzZWNyZXQ=";

pub struct FamilyIngress {
    pub authorization: &'static str,
    pub channel: tonic::transport::Channel,
    pub root_id: Db,
    pub local_id: Db,
    pub writer: DatabaseToken,
    /// The binding table is declared PLACE BY _place in both members of this fixture.
    pub binding_cell: std::sync::Arc<dyn Fn(&[u8], &[u8]) -> u64 + Send + Sync>,
    /// A chain for the holder of the channel that covers all rows of one database.
    pub grant: Box<dyn Fn(Db, rtdb_trust::rights::RightSet, rtdb_trust::access::Access) -> DatabaseToken>,
}

/// Run the caller while the family members and the ingress are live, then drain the hosts.
pub async fn with_family_ingress<T>(exercise: impl AsyncFnOnce(FamilyIngress) -> T) -> T {
    use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, SanType};
    use rtdb_adapter_api::cell::v1::PoolEnvelopeRequest;
    use rtdb_identity::ingress::ClientPoolTrust;
    use rtdb_net::Network;
    use rtdb_trust::{access::{Access, AssignmentRoot}, capability::{Coverage, PoolSigner}, rights::{Right, RightSet}};
    use rtdb_domain::names::{CellName, PoolName};
    use rustls::pki_types::PrivatePkcs8KeyDer;

    let media = MemoryMedia::new(std::path::Path::new(rtdb_engine::process_runtime::SCRATCH_PARENT), rtdb_effects::system::effects()).unwrap();
    let signer = PoolSigner::new(1, &[19; 32]);
    let control = ProcessSpec { probe: None, role: Role::Control(ControlSections {
        peer: "127.0.0.1:0".parse().unwrap(), operator: "127.0.0.1:0".parse().unwrap(), advertise_host: None, home_account: None,
        assignment_root: Some(AssignmentRoot::new(signer.slot().key().clone())), genesis_databases: Vec::new(),
        clock_bounds: logkeeper_contract::ClockBounds::DEFAULT,
        legal_erasure_bound: rtdb_history::erasure_time::LEGAL_ERASURE_BOUND, modules: Vec::new(), configured_access: rtdb_auth::AuthConfig::InsecureLocalRoot,
    }) };
    let (control, control_driver) = assemble(control, media.control_providers().await.unwrap()).await.unwrap();
    let control_run = tokio::spawn(control_driver.run());
    let grants = rtdb_cell_registers::grant_roots::GrantRoots::new(media.registers.clone(), Cell::new(MEMORY_CELL));
    let mut nodes = Vec::new();
    for pool in ["pool-a", "pool-b"] {
        let custody = media.key_home.due_signing_keys(MEMORY_CELL, pool).unwrap();
        grants.activate_signer(&rtdb_store::register::Pool::new(pool), 1, &custody, std::future::ready(Ok(()))).await.unwrap();
        let directory = tempfile::tempdir().unwrap();
        let spec = hosted_node_spec(&media, directory.path(), "data");
        let (node, driver) = assemble(spec, media.providers(pool).await.unwrap()).await.unwrap();
        nodes.push((directory, node, tokio::spawn(driver.run())));
    }
    let within = Duration::from_secs(45);
    tokio::time::timeout(within, control.lifecycle().serving()).await.unwrap().unwrap();
    for (_, node, _) in &nodes {
        tokio::time::timeout(within, node.lifecycle().serving()).await.unwrap().unwrap();
    }

    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::default();
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    params.subject_alt_names = ["urn:rtdb:client-cell:memory", "urn:rtdb:client-pool:pool-a", "urn:rtdb:client-pool:pool-b"]
        .into_iter().map(|uri| SanType::URI(uri.try_into().unwrap())).collect();
    let cert = params.signed_by(&key, &issuer).unwrap();
    let clients = ClientPoolTrust::new(CellName::try_from(MEMORY_CELL.to_owned()).unwrap(), std::slice::from_ref(ca.der())).unwrap();
    let providers = media.ingress_providers(clients).await.unwrap();
    let ingress = ProcessSpec { probe: None, role: Role::Ingress(IngressSections {
        cell: Cell::new(MEMORY_CELL), listen: "127.0.0.1:0".parse().unwrap(),
        options: rtdb_cell_ingress::ingress::IngressOptions::default(),
    }) };
    let (ingress, driver) = assemble(ingress, providers).await.unwrap();
    let ingress_run = tokio::spawn(driver.run());
    let serving = tokio::time::timeout(within, ingress.lifecycle().serving()).await.unwrap().unwrap();

    let mut roots = rustls::RootCertStore::empty();
    roots.add(media.client_root().clone()).unwrap();
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions().unwrap().with_root_certificates(roots)
        .with_client_auth_cert(vec![cert.der().clone()], PrivatePkcs8KeyDer::from(key.serialize_der()).into()).unwrap();
    tls.alpn_protocols = vec![b"h2".to_vec()];
    let tcp = media.network().dial(serving.listen.as_ref().unwrap(), within).await.unwrap();
    let tls = tcp.secure_client("pool-c.memory.localhost".try_into().unwrap(), Arc::new(tls), within).await.unwrap();
    let channel = rtdb_grpc::client::channel(tonic::transport::Endpoint::from_static("http://pool-c.memory.localhost"), tls).await.unwrap();
    let mut client = rtdb_adapter_api::PeerPortClient::new(channel.clone());
    let holder = rtdb_crypto::ConnectionProof::from_x509_der(cert.der()).unwrap().key().unwrap();
    let chain = assignment_chain(&signer, holder, Coverage::Cell, RightSet::only(Right::Read).with(Right::ReadProtected), Access::READ, media.effects.wall().now());
    let call = |pool: &str| {
        let mut request = with_chain(PoolEnvelopeRequest {}, &chain);
        rtdb_wire::grpc::pool::target(&mut request, &PoolName::try_from(pool.to_owned()).unwrap());
        request
    };

    for pool in ["pool-a", "pool-b", "pool-c"] {
        assert_eq!(client.pool_envelope(call(pool)).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    }
    assert_eq!(client.pool_envelope(with_chain(PoolEnvelopeRequest {}, &chain)).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    let mut data = rtdb_adapter_api::DataClient::new(channel.clone());
    for pool in ["pool-a", "pool-b"] {
        let capabilities = tokio::time::timeout(within, async {
            loop {
                let read = call(pool).map(|_| rtdb_adapter_api::data::v1::Empty {});
                match data.capabilities(read).await {
                    Err(status) if status.code() == tonic::Code::Unavailable => tokio::time::sleep(Duration::from_millis(100)).await,
                    result => break result.unwrap().into_inner(),
                }
            }
        }).await.unwrap();
        assert!(capabilities.caller.is_some());
    }

    let root = nodes[0].1.attach("family-root").await.unwrap();
    let root_id = root.serving_scope().r#ref.database_id;
    let founder = rtdb_cell_registers::records::ControlRecords::new(media.registers.clone())
        .founder_authority(&Cell::new(MEMORY_CELL), root_id).await.unwrap();
    assert_eq!(founder.founder(), *root_id.0.as_bytes());
    assert_eq!(founder.stale_work_bound(), rtdb_domain::stale_work::StaleWorkBound::Undeclared);
    nodes[0].1.node_agent().seats().held(root_id).unwrap().maintenance().retained_root(None).await.unwrap();
    let local_id = Db(uuid::Uuid::new_v4());
    let local_name = rtdb_cell_registers::name::DatabaseName::parse("family-local").unwrap();
    let local = nodes[0].1.node_agent().acts().fork(
        root_id, local_id, &local_name, 0, None, None, None,
    ).await.unwrap();
    assert!(matches!(local, rtdb_cell_registers::records::LifecycleOutcome::Forked { child, pool, .. }
        if child == local_id && pool.as_str() == "pool-a"));
    let child_id = rtdb_store::register::Db(uuid::Uuid::new_v4());
    let child_name = rtdb_cell_registers::name::DatabaseName::parse("family-child").unwrap();
    let fork = nodes[1].1.node_agent().acts().fork(
        root_id, child_id, &child_name, 0, None, None, None,
    ).await.unwrap();
    assert!(matches!(fork, rtdb_cell_registers::records::LifecycleOutcome::Forked { child, pool, .. }
        if child == child_id && pool.as_str() == "pool-b"));
    let child_entry = rtdb_cell_registers::records::ControlRecords::new(media.registers.clone())
        .founder_authority(&Cell::new(MEMORY_CELL), child_id).await.unwrap_err();
    assert!(child_entry.has_detail(public::NOT_A_FOUNDER));

    let writer = assignment_chain(
        &signer, holder, Coverage::Cell, RightSet::DATABASE_ALL,
        Access::READ.union(Access::WRITE).union(Access::SHAPE), media.effects.wall().now(),
    );
    let now = media.effects.wall().now();
    let grant = move |database: Db, rights: RightSet, access: Access| assignment_chain(&signer, holder, Coverage::Database {
        id: *database.0.as_bytes(), birth_key: rtdb_log::feed_key::at_birth(&[], database.0),
        labels: rtdb_trust::capability::LabelCoverage::All,
    }, rights, access, now);
    let head = nodes[0].1.node_agent().seats().held(root_id).unwrap().maintenance().applied_head().await.unwrap();
    let binding_cell = std::sync::Arc::new(move |place: &[u8], subject: &[u8]| {
        use rtdb_value::id::{KEY_PLACE_COLUMN, PlacementClass};
        use rtdb_tx::typed::placer::{cell_in, place_in};
        let snapshot = head.snapshot();
        let keys = snapshot.lineage_keys();
        let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        let table = rtdb_typed_model::erase::binding::table().table_ref();
        cell_in(keys, &table, place_in(keys, &class, place), &rtdb_value::place::row_key(place, subject)).unit_prefix()
    });
    let result = exercise(FamilyIngress { binding_cell, authorization: OWNER, channel, root_id, local_id, writer, grant: Box::new(grant) }).await;
    drop(root);
    drop(client);
    ingress.shutdown();
    ingress_run.await.unwrap().unwrap();
    for (_, node, run) in nodes { node.shutdown(); run.await.unwrap().unwrap(); }
    control.shutdown();
    control_run.await.unwrap().unwrap();
    result
}
