
mod fixtures;

use std::sync::Arc;
use std::time::Duration;

use rtdb_cell_membership::routing::CellRouter;
use rtdb_cell::edge::ingress::{Splice, IngressOptions, serve};
use rtdb_store::register::{Cell, Db, NodeId, Pool};
use rtdb_cell_due::due_store::DueStore;
use rtdb_cell_records::records::{MemberRecord, MemberRole};
use rtdb_cell_records::records::NameRecord;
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
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: [0; 32],
                addr: "[::1]:7000".into(),
                client: client.map(str::to_owned),
                peer_cache: None,
                cache: None,
                schemas: Default::default(),
                draining: false,
            },
            expires_at_millis: now + 600_000,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
        };
        let records = self.registers.control_records();
        let key = records.member_key(&pool, &node).unwrap();
        records.members().create(&key, &record).await.unwrap();
    }

    async fn ingress(&self, network: Arc<dyn Network>) -> Arc<Splice> {
        let wall = rtdb_effects::system::wall();
        let options = IngressOptions { k: 1, route_ttl: Duration::from_secs(600), node_within: Duration::from_secs(5), ..Default::default() };
        let routes = CellRouter::new(self.registers.directory().clone(), self.cell.clone(), options.route_ttl, None, Arc::clone(&wall));
        let authority = rtdb_identity::local::LocalAuthority::new(Arc::clone(&wall), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        let client = rtdb_cell_membership::membership::MembershipClient::new(Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic())), self.cell.as_str(), authority.trust(), &wall).unwrap();
        routes.membership().refresh_node(
            self.registers.directory(), &client, &Pool::new("pool-a"), &NodeId::new("pool-a-node"), wall.as_ref(),
            Duration::from_secs(10), false,
        ).await.unwrap();
        Splice::new(network, Arc::new(routes), options).unwrap()
    }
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
    let serving = tokio::spawn(serve(edge, ingress, cancellation.clone()));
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
    tokio::spawn(serve(edge, ingress, cancellation.clone()));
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
    tokio::spawn(serve(edge, ingress, cancellation.clone()));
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
        zone: "a".into(),
        role: MemberRole::Worker {
            addr: "[::1]:7000".into(),
            peer_cache: None,
            cache: None,
            schemas: Default::default(),
            draining: false,
        },
        expires_at_millis: wall_millis() + 60_000,
        utilization: 0.0,
        writer_append_capacity: None,
        placement_load: None,
    };
    let tag = records.members().create(&member_key, &record).await.unwrap().applied().unwrap();
    assert!(!admit(&peer).await.unwrap());

    record.role = MemberRole::Node {
        writer_key: peer.key,
        addr: "[::1]:7000".into(),
        client: None,
        peer_cache: None,
        cache: None,
        schemas: Default::default(),
        draining: false,
    };
    let tag = records.members().cas(&member_key, Some(&tag), &record).await.unwrap().applied().unwrap();
    assert!(admit(&peer).await.unwrap());
    let other_pool = Certified { scope: PoolAddress::new("c", "pool-b").unwrap(), ..peer.clone() };
    assert!(!admit(&other_pool).await.unwrap());
    let other_cell = Certified { scope: PoolAddress::new("other", "pool-a").unwrap(), ..peer.clone() };
    assert!(!admit(&other_cell).await.unwrap());
    let follower = Certified { role: rtdb_identity::PoolRole::Follower, ..peer.clone() };
    assert!(!admit(&follower).await.unwrap());

    let MemberRole::Node { peer_cache, .. } = &mut record.role else { unreachable!() };
    *peer_cache = Some("[::ffff:10.0.0.7]:3003".into());
    let tag = records.members().cas(&member_key, Some(&tag), &record).await.unwrap().applied().unwrap();
    assert_eq!(
        admit(&peer).await.unwrap_err().code,
        rtdb_net::errors::MEMBER_IPV4,
    );
    assert_eq!(
        records.member_by_writer(&pool, peer.key, wall_millis, tokio::time::Instant::now() + rtdb_cell_records::timing::ACT_TIMEOUT)
            .await.unwrap_err().code,
        rtdb_net::errors::MEMBER_IPV4,
    );
    let MemberRole::Node { peer_cache, .. } = &mut record.role else { unreachable!() };
    *peer_cache = None;
    record.expires_at_millis = wall_millis() - 1;
    records.members().cas(&member_key, Some(&tag), &record).await.unwrap().applied().unwrap();
    assert!(!admit(&peer).await.unwrap());

    let observed = records.name(&pool, "orders").await.unwrap().unwrap();
    let moved = NameRecord::Moved { db: observed.value.serving().unwrap(), pool: Pool::new("pool-b") };
    records.put_name(&pool, "orders", Some(&observed), &moved).await.unwrap();
    assert_eq!(serving("orders").await.unwrap(), None);
}

fn wall_millis() -> i64 {
    rtdb_effects::WallClock::now(&rtdb_effects::system::SystemEffects::new()).as_millis().max(0)
}
