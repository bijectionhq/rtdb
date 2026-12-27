
mod fixtures;

use std::sync::Arc;
use std::time::Duration;

use rtdb_cell_membership::routing::MembershipRouter;
use rtdb_cell_ingress::ingress::{Splice, IngressOptions, serve};
use rtdb_store::register::{Cell, Db, NodeId, Pool};
use rtdb_cell::maintenance::due_store::DueStore;
use rtdb_cell_registers::records::{MemberRecord, MemberRole};
use rtdb_cell_registers::records::NameRecord;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use rtdb_net::{Acceptance, MemoryNetwork, NetAddress, Network};

/// Where the fixture node's client front bound: a port unrelated to its peer port, so only the advertisement finds it.
const NODE_CLIENT: &str = "[::1]:6543";
use tokio_util::sync::CancellationToken;

struct Cluster { registers: DueStore, cell: Cell, db: Db }

impl Cluster {
    async fn new() -> Self {
        Self::advertising(Some(NODE_CLIENT)).await
    }

    async fn advertising(client: Option<&str>) -> Self {
        let cluster = Self { registers: DueStore::in_memory(), cell: Cell::new("cell-a"), db: Db(uuid::Uuid::from_u128(7)) };
        cluster.bind("pool-a", client).await;
        cluster
    }

    async fn bind(&self, pool: &str, client: Option<&str>) {
        let pool = Pool::new(pool);
        self.registers.control_records().put_name(&pool, "orders", None, &NameRecord::Bound { db: self.db, share: None, read_fanout: None }).await.unwrap();
        let node = NodeId::new(format!("{pool}-node"));
        let now = wall_millis();
        let record = MemberRecord {
            node: node.clone(),
            instance: Default::default(),
            revision: None,
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: [0; 32],
                addr: "[::1]:7000".into(),
                client: client.map(str::to_owned),
                serves_cache: false,
                cache: None,
                schemas: Default::default(),
                draining: false,
            },
            expires_at_millis: now + 600_000,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        };
        let records = self.registers.control_records();
        let key = records.member_key(&pool, &node).unwrap();
        records.members().create(&key, &record).await.unwrap();
    }

    async fn ingress(&self, network: Arc<dyn Network>) -> Arc<Splice> {
        let wall = rtdb_effects::system::wall();
        let options = IngressOptions { k: 1, route_ttl: Duration::from_secs(600), node_within: Duration::from_secs(5), ..Default::default() };
        let routes = MembershipRouter::new(self.registers.directory().clone(), self.cell.clone(), options.route_ttl, None, Arc::clone(&wall));
        let authority = rtdb_identity::local::LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), Arc::clone(&wall), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::logkeeper()).unwrap();
        let client = rtdb_cell_membership::membership::MembershipClient::new(Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic())), rtdb_identity::NodeSubject::member(rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(98)).unwrap(), rtdb_identity::PoolAddress::new(self.cell.as_str(), "observer").unwrap()), authority.trust(), &wall).unwrap();
        routes.membership().refresh_node(
            self.registers.directory(), &client, &Pool::new("pool-a"), &NodeId::new("pool-a-node"), wall.as_ref(),
            Duration::from_secs(10), false,
        ).await.unwrap();
        Splice::new(network, Arc::new(routes), options).unwrap()
    }
}

async fn serve_splice_fixture(
    edge: Box<dyn rtdb_net::BoundListener>, ingress: Arc<Splice>, cancellation: CancellationToken,
) -> rtdb_value::error::Result<()> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let tls = rustls::ServerConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap()
        .with_no_client_auth().with_cert_resolver(Arc::new(rustls::server::ResolvesServerCertUsingSni::new()));
    serve(edge, ingress, tls, |_| async { panic!("unexpected HTTP/2 session") }, cancellation).await
}

#[tokio::test]
async fn the_edge_splices_end_to_end_tls_and_refuses_a_database_hostname() {
    use rustls::{
        ClientConfig, RootCertStore, ServerConfig,
        pki_types::{PrivatePkcs8KeyDer, ServerName},
    };

    let cluster = Cluster::new().await;
    let host = "pool-a.cell-a.example.com";
    let key_pair = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec![host.to_owned(), "orders.cell-a.example.com".to_owned()])
        .unwrap().self_signed(&key_pair).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut tls = ServerConfig::builder_with_provider(provider.clone()).with_safe_default_protocol_versions().unwrap()
        .with_no_client_auth().with_single_cert(vec![cert.der().clone()], PrivatePkcs8KeyDer::from(key_pair.serialize_der()).into()).unwrap();
    tls.alpn_protocols = vec![b"postgresql".to_vec()];
    let mut roots = RootCertStore::empty();
    roots.add(cert.der().clone()).unwrap();
    let mut tls_client = ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap()
        .with_root_certificates(roots).with_no_client_auth();
    tls_client.alpn_protocols = vec![b"postgresql".to_vec()];
    let tls_client = Arc::new(tls_client);
    let within = Duration::from_secs(5);
    let network = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));

    let mut node = network.bind(NODE_CLIENT.parse::<std::net::SocketAddr>().unwrap().into()).await.unwrap();
    let ingress = cluster.ingress(network.clone()).await;
    let node = tokio::spawn(async move {
        let mut connection = node.accept().await.unwrap()
            .secure_server(&Acceptance::Tls(Arc::new(tls)), within).await.unwrap();
        assert_eq!(connection.server_name(), Some(host));
        let mut input = [0; 7];
        connection.read_exact(&mut input).await.unwrap();
        assert_eq!(&input, b"request");
        connection.write_all(b"response").await.unwrap();
        connection.shutdown().await.unwrap();
    });

    let edge = network.bind(NetAddress::ephemeral_memory()).await.unwrap();
    let edge_address = edge.local_addr();
    let cancellation = CancellationToken::new();
    let serving = tokio::spawn(serve_splice_fixture(edge, ingress, cancellation.clone()));
    let rejected = network.dial(&edge_address, within).await.unwrap()
        .secure_client(ServerName::try_from("orders.cell-a.example.com").unwrap(), tls_client.clone(), within).await;
    assert!(rejected.is_err());

    let mut mixed = (*tls_client).clone();
    mixed.alpn_protocols.push(b"h2".to_vec());
    let rejected = network.dial(&edge_address, within).await.unwrap()
        .secure_client(ServerName::try_from(host).unwrap(), Arc::new(mixed), within).await;
    assert!(rejected.is_err());

    let mut connection = network.dial(&edge_address, within).await.unwrap()
        .secure_client(ServerName::try_from(host).unwrap(), tls_client, within).await.unwrap();
    assert_eq!(connection.alpn_protocol(), Some(b"postgresql".as_slice()));
    connection.write_all(b"request").await.unwrap();
    let mut reply = [0; 8];
    connection.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"response");

    node.await.unwrap();
    cancellation.cancel();
    serving.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_node_that_advertises_no_client_address_is_never_offered_a_client() {
    let cluster = Cluster::advertising(None).await;
    let network = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
    let mut node = network.bind(NODE_CLIENT.parse::<std::net::SocketAddr>().unwrap().into()).await.unwrap();
    let ingress = cluster.ingress(network.clone()).await;
    let edge = network.bind(NetAddress::ephemeral_memory()).await.unwrap();
    let edge_address = edge.local_addr();
    let cancellation = CancellationToken::new();
    tokio::spawn(serve_splice_fixture(edge, ingress, cancellation.clone()));
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut tls_client = rustls::ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap()
        .with_root_certificates(rustls::RootCertStore::empty()).with_no_client_auth();
    tls_client.alpn_protocols = vec![b"postgresql".to_vec()];
    let refused = network.dial(&edge_address, Duration::from_secs(5)).await.unwrap()
        .secure_client(rustls::pki_types::ServerName::try_from("pool-a.cell-a.example.com").unwrap(), Arc::new(tls_client), Duration::from_secs(5)).await;
    assert!(refused.is_err());
    assert!(tokio::time::timeout(Duration::from_millis(200), node.accept()).await.is_err(), "the edge dialled no node");
    cancellation.cancel();
}

#[tokio::test]
async fn a_client_that_opens_with_ssl_request_is_closed_unrouted() {
    let cluster = Cluster::new().await;
    let network = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
    let ingress = cluster.ingress(network.clone()).await;
    let edge = network.bind(NetAddress::ephemeral_memory()).await.unwrap();
    let edge_address = edge.local_addr();
    let cancellation = CancellationToken::new();
    tokio::spawn(serve_splice_fixture(edge, ingress, cancellation.clone()));
    let mut client = network.dial(&edge_address, Duration::from_secs(5)).await.unwrap();
    client.write_all(&[0, 0, 0, 8, 4, 210, 22, 47]).await.unwrap();
    let mut answer = Vec::new();
    client.read_to_end(&mut answer).await.unwrap();
    assert!(answer.is_empty(), "the edge never answers 'S'");
    cancellation.cancel();
}

#[tokio::test]
async fn the_cell_resolves_local_names_and_admits_live_peer_nodes() {
    use rtdb_identity::{Certified, PoolAddress};
    use rtdb_domain::names::NodeId as CertifiedNode;
    use fixtures::cell::key;
    use rtdb_value::coord::DatabaseId;

    let cluster = Cluster::new().await;
    let pool = Pool::new("pool-a");
    let records = cluster.registers.control_records();
    let cell = rtdb_store::register::Cell::new("c");
    let wall = rtdb_effects::system::wall();
    let admit = async |peer: &Certified| {
        rtdb_cell_membership::membership::Membership::admits_data_peer(&records, &cell, &pool, wall.as_ref(), peer).await
    };
    let serving = |name: &str| {
        let records = records.clone();
        let pool = pool.clone();
        let name = name.to_owned();
        async move {
            Ok::<_, rtdb_value::error::Anomaly>(
                records.name(&pool, &name).await?.and_then(|record| record.value.serving()).map(|db| DatabaseId::from(db.0)),
            )
        }
    };
    assert_eq!(serving("orders").await.unwrap(), Some(DatabaseId::from(cluster.db.0)));
    assert_eq!(serving("missing").await.unwrap(), None);

    let peer = Certified {
        placement: None,
        node: CertifiedNode::new(uuid::Uuid::from_u128(2)).unwrap(),
        scope: PoolAddress::new("c", "pool-a").unwrap(),
        role: rtdb_identity::PoolRole::Member,
        not_after: std::time::SystemTime::now() + Duration::from_secs(60),
        key: key(2),
    };
    assert!(!admit(&peer).await.unwrap());
    let member = NodeId::new(peer.node.to_string());
    let member_key = records.member_key(&pool, &member).unwrap();
    let mut record = MemberRecord {
        node: member.clone(),
        instance: Default::default(),
        revision: None,
        zone: "a".into(),
        role: MemberRole::Worker {
            addr: "[::1]:7000".into(),
            serves_cache: false,
            cache: None,
            schemas: Default::default(),
            draining: false,
        },
        expires_at_millis: wall_millis() + 60_000,
        utilization: 0.0,
        writer_append_capacity: None,
        placement_load: None,
        evidence: None,
    };
    let tag = records.members().create(&member_key, &record).await.unwrap().applied().unwrap();
    assert!(!admit(&peer).await.unwrap());

    record.role = MemberRole::Node {
        writer_key: peer.key,
        addr: "[::1]:7000".into(),
        client: None,
        serves_cache: false,
        cache: None,
        schemas: Default::default(),
        draining: false,
    };
    let tag = records.members().cas(rtdb_store::register::Expected::held(&tag), &record).await.unwrap().applied().unwrap();
    assert!(admit(&peer).await.unwrap());
    let other_pool = Certified { scope: PoolAddress::new("c", "pool-b").unwrap(), ..peer.clone() };
    assert!(!admit(&other_pool).await.unwrap());
    let other_cell = Certified { scope: PoolAddress::new("other", "pool-a").unwrap(), ..peer.clone() };
    assert!(!admit(&other_cell).await.unwrap());
    let follower = Certified { role: rtdb_identity::PoolRole::Follower, ..peer.clone() };
    assert!(!admit(&follower).await.unwrap());

    let MemberRole::Node { client, .. } = &mut record.role else { unreachable!() };
    *client = Some("[::ffff:10.0.0.7]:6432".into());
    let tag = records.members().cas(rtdb_store::register::Expected::held(&tag), &record).await.unwrap().applied().unwrap();
    assert_eq!(
        admit(&peer).await.unwrap_err().code,
        rtdb_domain::errors::MEMBER_IPV4,
    );
    assert_eq!(
        records.member_by_writer(&pool, peer.key, wall_millis, rtdb_cell_registers::timing::ReadBefore::within(
            rtdb_effects::system::monotonic().as_ref(), rtdb_cell_registers::timing::ACT_TIMEOUT,
        ))
            .await.unwrap_err().code,
        rtdb_domain::errors::MEMBER_IPV4,
    );
    let MemberRole::Node { client, .. } = &mut record.role else { unreachable!() };
    *client = None;
    record.expires_at_millis = wall_millis() - 1;
    records.members().cas(rtdb_store::register::Expected::held(&tag), &record).await.unwrap().applied().unwrap();
    assert!(!admit(&peer).await.unwrap());

    let observed = records.name(&pool, "orders").await.unwrap().unwrap();
    let moved = NameRecord::Moved { db: observed.value.serving().unwrap(), pool: Pool::new("pool-b") };
    records.put_name(&pool, "orders", Some(&observed), &moved).await.unwrap();
    assert_eq!(serving("orders").await.unwrap(), None);
}

fn wall_millis() -> i64 {
    rtdb_effects::system::wall().now().as_millis().max(0)
}

#[tokio::test]
async fn one_edge_port_splices_pgwire_and_relays_authorized_http2_rpcs() {
    use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, SanType};
    use rtdb_adapter_api::admin::observation::v1::PoolEnvelopeRequest;
    use rtdb_domain::names::{CellName, PoolName, RootId};
    use rtdb_host::{assemble::assemble, memory::{MEMORY_CELL, MemoryMedia}, spec::{IngressSections, ProcessSpec, Role}};
    use rtdb_identity::ingress::ClientPoolTrust;
    use rtdb_trust::{
        access::{ASSIGNMENT_ROOT, Access, AssignmentRoot},
        capability::{DatabaseToken, Coverage, DatabaseClaims, PoolCeiling, PoolSigner, RootRef},
        rights::{Right, RightSet},
    };
    use rustls::pki_types::PrivatePkcs8KeyDer;

    let effects = rtdb_effects::system::effects();
    let media = MemoryMedia::new(&std::env::temp_dir(), effects.clone()).unwrap();
    let within = Duration::from_secs(30);
    let signer = PoolSigner::new(1, &[19; 32]);
    let mut control = media.embedded_control_spec();
    let Role::Control(settings) = &mut control.role else { unreachable!() };
    settings.assignment_root = Some(AssignmentRoot::new(signer.slot().key().clone()));
    let (control, driver) = assemble(control, media.control_providers().await.unwrap()).await.unwrap();
    let control_run = tokio::spawn(driver.run());
    let directory = tempfile::tempdir().unwrap();
    let mut node = media.embedded_node_spec(directory.path(), 512 << 20, std::time::UNIX_EPOCH).unwrap();
    let Role::Node(settings) = &mut node.role else { unreachable!() };
    settings.configuration.grpc = Some(Default::default());
    settings.configuration.pgwire = Some(Default::default());
    settings.configuration.auth = rtdb_auth::AuthConfig::SingleRootUser { password: rtdb_auth::Secret::new("secret") };
    settings.pool_class = Some(rtdb_cell_registers::pool_class::PoolClass::parse("data").unwrap());
    let (node, driver) = assemble(node, media.providers("pool-a").await.unwrap()).await.unwrap();
    let node_run = tokio::spawn(driver.run());
    for handle in [&control, &node] {
        tokio::time::timeout(within, handle.lifecycle().serving()).await.unwrap().unwrap();
    }

    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::default();
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    params.subject_alt_names = ["urn:rtdb:client-cell:memory", "urn:rtdb:client-pool:pool-a"]
        .into_iter().map(|uri| SanType::URI(uri.try_into().unwrap())).collect();
    let cert = params.signed_by(&key, &Issuer::new(ca_params, ca_key)).unwrap();
    let cell = CellName::try_from(MEMORY_CELL.to_owned()).unwrap();
    let clients = ClientPoolTrust::new(cell.clone(), std::slice::from_ref(ca.der())).unwrap();
    let spec = ProcessSpec { probe: None, role: Role::Ingress(IngressSections {
        cell: Cell::new(MEMORY_CELL), listen: "[::1]:0".parse().unwrap(), options: IngressOptions::default(),
    }) };
    let (edge, driver) = assemble(spec, media.ingress_providers(clients).await.unwrap()).await.unwrap();
    let edge_run = tokio::spawn(driver.run());
    let serving = tokio::time::timeout(within, edge.lifecycle().serving()).await.unwrap().unwrap();
    let address = serving.listen.unwrap();
    let network = media.network();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(media.client_root().clone()).unwrap();
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions().unwrap().with_root_certificates(roots);
    let pg = tls.clone().with_no_client_auth();
    let grpc = tls.with_client_auth_cert(vec![cert.der().clone()], PrivatePkcs8KeyDer::from(key.serialize_der()).into()).unwrap();
    let dial = async |mut config: rustls::ClientConfig, protocols: Vec<Vec<u8>>| {
        config.alpn_protocols = protocols;
        network.dial(&address, within).await.unwrap()
            .secure_client("pool-a.memory.localhost".try_into().unwrap(), Arc::new(config), within).await
    };
    let slow = network.dial(&address, within).await.unwrap();
    let stream = dial(grpc.clone(), vec![b"h2".to_vec()]).await.unwrap();
    assert_eq!(stream.alpn_protocol(), Some(b"h2".as_slice()));
    drop(slow);
    let channel = rtdb_grpc::client::channel(tonic::transport::Endpoint::from_static("http://pool-a.memory.localhost"), stream)
        .await.unwrap();
    let mut client = rtdb_adapter_api::PeerPortClient::new(channel.clone());
    let leaf = DatabaseClaims {
        cell, pool_ceiling: PoolCeiling::CellWide, root: RootRef::Operator(RootId::try_from(ASSIGNMENT_ROOT.to_owned()).unwrap()),
        root_version: 1, issued_at: rtdb_value::timestamp::Timestamp(effects.wall().now().as_micros()),
        subject_key: rtdb_crypto::ConnectionProof::from_x509_der(cert.der()).unwrap().key().unwrap(),
        coverage: Coverage::Cell, rights: RightSet::only(Right::Read), access: Some(Access::READ),
        expires_at: rtdb_value::timestamp::Timestamp(effects.wall().now().as_micros() + 120_000_000),
    };
    let chain = DatabaseToken::from_signed(rtdb_crypto::signed::Signed::sign(&leaf, &signer).unwrap()).unwrap();
    let request = |pool: &str| {
        let mut request = tonic::Request::new(PoolEnvelopeRequest {});
        request.metadata_mut().insert("authorization", format!("Bearer {}", chain.encode_base64url()).parse().unwrap());
        rtdb_wire::grpc::pool::target(&mut request, &PoolName::try_from(pool.to_owned()).unwrap());
        request
    };
    assert_eq!(client.pool_envelope(request("pool-b")).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    assert_eq!(client.pool_envelope(request("pool-a")).await.unwrap_err().code(), tonic::Code::PermissionDenied);

    let mut data = rtdb_adapter_api::RtdbClient::new(channel);
    let capabilities = tokio::time::timeout(within, async {
        loop {
            let read = request("pool-a").map(|_| rtdb_adapter_api::v1::CapabilitiesRequest {});
            match data.capabilities(read).await {
                Err(status) if status.code() == tonic::Code::Unavailable => tokio::time::sleep(Duration::from_millis(100)).await,
                result => break result.unwrap().into_inner(),
            }
        }
    }).await.unwrap();
    assert!(capabilities.caller.is_some());

    for protocols in [vec![], vec![b"postgresql".to_vec(), b"h2".to_vec()], vec![b"h2".to_vec(), b"postgresql".to_vec()]] {
        assert!(dial(grpc.clone(), protocols).await.is_err());
    }
    let mut stream = dial(pg, vec![b"postgresql".to_vec()]).await.unwrap();
    assert_eq!(stream.alpn_protocol(), Some(b"postgresql".as_slice()));
    let startup = b"\x00\x03\x00\x00user\x00rtdb\x00database\x00orders\x00\x00";
    stream.write_u32((startup.len() + 4) as u32).await.unwrap();
    stream.write_all(startup).await.unwrap();
    let mut challenge = [0; 9];
    tokio::time::timeout(within, stream.read_exact(&mut challenge)).await.unwrap().unwrap();
    assert_eq!(&challenge, b"R\x00\x00\x00\x08\x00\x00\x00\x03");
    drop(stream);
    drop(client);
    for (handle, run) in [(edge, edge_run), (node, node_run), (control, control_run)] {
        handle.shutdown();
        run.await.unwrap().unwrap();
    }
}
