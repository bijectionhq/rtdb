#![cfg(feature = "hosted")]

mod fixtures;

use std::sync::Arc;
use std::time::Duration;

use rtdb_cell::routing::CellRouter;
use rtdb_edge::ingress::{Ingress, IngressOptions, NODE_CLIENT_PORT, serve};
use rtdb_store::register::{Cell, Db, NodeId, Pool};
use rtdb_cell::registers::Registers;
use rtdb_store::memory::MemoryStore;
use rtdb_cell::records::{MemberRecord, MemberRole, PoolSnapshotRecord};
use rtdb_cell::records::NameRecord;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

struct Cluster { registers: Registers, cell: Cell, db: Db }

impl Cluster {
    async fn new() -> Self {
        let cluster = Self { registers: Registers::new(Arc::new(MemoryStore::default())), cell: Cell::new("cell-a"), db: Db(uuid::Uuid::from_u128(7)) };
        cluster.bind("pool-a").await;
        cluster
    }

    async fn bind(&self, pool: &str) {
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
                addr: "127.0.0.1:7000".into(),
                peer_cache: None,
                cache: None,
                schemas: Default::default(),
                draining: false,
                utilization: 0.0,
            },
            expires_at_millis: now + 600_000,
        };
        let records = self.registers.control_records();
        let key = records.member_key(&pool, &node).unwrap();
        records.members().create(&key, &record).await.unwrap();
        records.put_snapshot(&pool, None, &PoolSnapshotRecord {
            version: 1, updated_at_millis: now, refresh_by_millis: record.expires_at_millis, members: vec![record],
        }).await.unwrap();
    }

    async fn ingress(&self, node_client_port: u16) -> Arc<Ingress> {
        let wall = rtdb_effects::system::wall();
        let options = IngressOptions { k: 1, route_ttl: Duration::from_secs(600), node_within: Duration::from_secs(5), node_client_port, ..Default::default() };
        let routes = CellRouter::new(self.registers.clone(), self.cell.clone(), options.route_ttl, None, Arc::clone(&wall));
        let authority = rtdb_identity::local::LocalAuthority::new(Arc::clone(&wall), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        let client = rtdb_cell::membership::MembershipClient::new(self.cell.as_str(), authority.trust()).unwrap();
        routes.membership().refresh_node(
            &self.registers, &client, &Pool::new("pool-a"), &NodeId::new("pool-a-node"), wall.as_ref(),
            Duration::from_secs(10), false,
        ).await.unwrap();
        Ingress::new(routes, options).unwrap()
    }
}

#[tokio::test]
async fn the_edge_splices_end_to_end_tls_and_refuses_a_database_hostname() {
    use tokio_rustls::{TlsAcceptor, TlsConnector, rustls::{
        ClientConfig, RootCertStore, ServerConfig,
        pki_types::{PrivatePkcs8KeyDer, ServerName},
    }};

    let cluster = Cluster::new().await;
    let host = "pool-a.cell-a.example.com";
    let key_pair = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec![host.to_owned(), "orders.cell-a.example.com".to_owned()])
        .unwrap().self_signed(&key_pair).unwrap();
    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let mut tls = ServerConfig::builder_with_provider(provider.clone()).with_safe_default_protocol_versions().unwrap()
        .with_no_client_auth().with_single_cert(vec![cert.der().clone()], PrivatePkcs8KeyDer::from(key_pair.serialize_der()).into()).unwrap();
    tls.alpn_protocols = vec![b"h2".to_vec()];
    let mut roots = RootCertStore::empty();
    roots.add(cert.der().clone()).unwrap();
    let mut tls_client = ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap()
        .with_root_certificates(roots).with_no_client_auth();
    tls_client.alpn_protocols = vec![b"h2".to_vec()];
    let connector = TlsConnector::from(Arc::new(tls_client));

    let node = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ingress = cluster.ingress(node.local_addr().unwrap().port()).await;
    let node = tokio::spawn(async move {
        let (tcp, _) = node.accept().await.unwrap();
        let mut connection = TlsAcceptor::from(Arc::new(tls)).accept(tcp).await.unwrap();
        assert_eq!(connection.get_ref().1.server_name(), Some(host));
        let mut input = [0; 7];
        connection.read_exact(&mut input).await.unwrap();
        assert_eq!(&input, b"request");
        connection.write_all(b"response").await.unwrap();
        connection.shutdown().await.unwrap();
    });

    let edge = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let edge_address = edge.local_addr().unwrap();
    let cancellation = CancellationToken::new();
    let serving = tokio::spawn(serve(edge, ingress, cancellation.clone()));
    let rejected = connector.connect(ServerName::try_from("orders.cell-a.example.com").unwrap(),
        TcpStream::connect(edge_address).await.unwrap()).await;
    assert!(rejected.is_err());

    let mut connection = connector.connect(ServerName::try_from(host).unwrap(),
        TcpStream::connect(edge_address).await.unwrap()).await.unwrap();
    assert_eq!(connection.get_ref().1.alpn_protocol(), Some(b"h2".as_slice()));
    connection.write_all(b"request").await.unwrap();
    let mut reply = [0; 8];
    connection.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"response");

    node.await.unwrap();
    cancellation.cancel();
    serving.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_client_that_opens_with_ssl_request_is_closed_unrouted() {
    let cluster = Cluster::new().await;
    let ingress = cluster.ingress(NODE_CLIENT_PORT).await;
    let edge = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let edge_address = edge.local_addr().unwrap();
    let cancellation = CancellationToken::new();
    tokio::spawn(serve(edge, ingress, cancellation.clone()));
    let mut client = TcpStream::connect(edge_address).await.unwrap();
    client.write_all(&[0, 0, 0, 8, 4, 210, 22, 47]).await.unwrap();
    let mut answer = Vec::new();
    client.read_to_end(&mut answer).await.unwrap();
    assert!(answer.is_empty(), "the edge never answers 'S'");
    cancellation.cancel();
}

#[tokio::test]
async fn the_cell_resolves_local_names_and_admits_live_peer_nodes() {
    use rtdb_identity::{Certified, PoolAddress};
    use rtdb_value::names::NodeId as CertifiedNode;
    use fixtures::cell::key;
    use rtdb_value::coord::DatabaseId;

    let cluster = Cluster::new().await;
    let pool = Pool::new("pool-a");
    let records = cluster.registers.control_records();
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
        node: CertifiedNode::new(uuid::Uuid::from_u128(2)).unwrap(),
        scope: PoolAddress::new("c", "pool-a").unwrap(),
        not_after: std::time::SystemTime::now() + Duration::from_secs(60),
        key: key(2),
    };
    assert!(!records.admits_pool_node(&pool, wall_millis(), &peer).await);
    let member = NodeId::new(peer.node.to_string());
    let member_key = records.member_key(&pool, &member).unwrap();
    let mut record = MemberRecord {
        node: member.clone(),
        instance: Default::default(),
        zone: "a".into(),
        role: MemberRole::Worker {
            addr: "127.0.0.1:7000".into(),
            peer_cache: None,
            cache: None,
            schemas: Default::default(),
            draining: false,
        },
        expires_at_millis: wall_millis() + 60_000,
    };
    let tag = records.members().create(&member_key, &record).await.unwrap().applied().unwrap();
    assert!(!records.admits_pool_node(&pool, wall_millis(), &peer).await);

    record.role = MemberRole::Node {
        writer_key: peer.key,
        addr: "127.0.0.1:7000".into(),
        peer_cache: None,
        cache: None,
        schemas: Default::default(),
        draining: false,
        utilization: 0.0,
    };
    let tag = records.members().cas(&member_key, Some(&tag), &record).await.unwrap().applied().unwrap();
    assert!(records.admits_pool_node(&pool, wall_millis(), &peer).await);
    let other_pool = Certified { scope: PoolAddress::new("c", "pool-b").unwrap(), ..peer.clone() };
    assert!(!records.admits_pool_node(&pool, wall_millis(), &other_pool).await);

    record.expires_at_millis = wall_millis() - 1;
    records.members().cas(&member_key, Some(&tag), &record).await.unwrap().applied().unwrap();
    assert!(!records.admits_pool_node(&pool, wall_millis(), &peer).await);

    let observed = records.name(&pool, "orders").await.unwrap().unwrap();
    let moved = NameRecord::Moved { db: observed.value.serving().unwrap(), pool: Pool::new("pool-b") };
    records.put_name(&pool, "orders", Some(&observed), &moved).await.unwrap();
    assert_eq!(serving("orders").await.unwrap(), None);
}

fn wall_millis() -> i64 {
    rtdb_effects::WallClock::now(&rtdb_effects::system::SystemEffects::new()).as_millis().max(0)
}
