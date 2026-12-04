#![cfg(feature = "hosted")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use rtdb_cell::edge::Edge;
use rtdb_edge::ingress::{Ingress, IngressOptions, NODE_CLIENT_PORT, UNKNOWN_DATABASE, read_client_hello, serve};
use rtdb_identity::{Clock as _, SystemClock};
use rtdb_store::directory::{Cell, Db, FileStore, NodeId, Pool, Registers};
use rtdb_store::directory::registers::member::{MemberRecord, MemberRole};
use rtdb_store::directory::registers::name::NameRecord;
use rtdb_store::directory::registers::route::{RouteRecord, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

fn hello(host: &str) -> Vec<u8> {
    use tokio_rustls::rustls::{ClientConfig, ClientConnection, RootCertStore, pki_types::ServerName};

    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let config = ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap()
        .with_root_certificates(RootCertStore::empty()).with_no_client_auth();
    let mut connection = ClientConnection::new(Arc::new(config), ServerName::try_from(host.to_owned()).unwrap()).unwrap();
    let mut bytes = Vec::new();
    connection.write_tls(&mut bytes).unwrap();
    bytes
}

struct Cluster { registers: Registers, cell: Cell, db: Db }

impl Cluster {
    async fn new() -> Self {
        let cluster = Self { registers: Registers::new(Arc::new(FileStore::in_memory())), cell: Cell::new("cell-a"), db: Db(uuid::Uuid::from_u128(7)) };
        cluster.bind("pool-a").await;
        cluster.registers.routes().put_route(&cluster.cell, "orders", None, &RouteRecord::new(Pool::new("pool-a"), Tier::default())).await.unwrap();
        cluster
    }

    async fn bind(&self, pool: &str) {
        let pool = Pool::new(pool);
        self.registers.names().put_name(&pool, "orders", None, &NameRecord::Bound { db: self.db, share: None, read_fanout: None }).await.unwrap();
        let node = format!("{pool}-node");
        let record = MemberRecord {
            role: MemberRole::Node, zone: "a".into(), addr: "127.0.0.1:7000".into(), key_digest: "00".into(), peer_cache: None, cache: None,
            reads_up_to: 1, draining: false, utilization: 0.0, expires_at: SystemClock.unix_millis() + 600_000,
        };
        self.registers.members().advertise_member(&pool, &NodeId::new(&node), &record).await.unwrap();
    }

    async fn move_route(&self, to: &str) {
        let route = self.registers.routes().route(&self.cell, "orders").await.unwrap().unwrap();
        self.registers.routes().put_route(&self.cell, "orders", Some(&route.tag), &RouteRecord::new(Pool::new(to), Tier::default())).await.unwrap();
    }

    fn ingress(&self, node_client_port: u16) -> Arc<Ingress> {
        let options = IngressOptions { k: 1, route_ttl: Duration::from_secs(600), node_within: Duration::from_secs(5), node_client_port, ..Default::default() };
        let routes = Edge::new(self.registers.clone(), self.cell.clone(), options.route_ttl, None, &TestHostClock);
        Ingress::new(routes, options).unwrap()
    }
}

#[tokio::test]
async fn a_name_resolves_through_its_route_and_ranked_members() {
    let cluster = Cluster::new().await;
    let ingress = cluster.ingress(NODE_CLIENT_PORT);
    let resolved = ingress.resolve("orders").await.unwrap();
    assert_eq!((resolved.pool, resolved.db), (Pool::new("pool-a"), cluster.db));
    assert_eq!(resolved.candidates.len(), 1);
    assert_eq!(resolved.candidates[0].key.node.as_str(), "pool-a-node");
    assert_eq!(ingress.resolve("missing").await.unwrap_err().code, UNKNOWN_DATABASE);
}

/// A node that refuses its first connection, as a node the database moved away from does, and answers `accepted`
/// to the rest. It records the bytes each connection opened with.
async fn node(listener: TcpListener, hellos: Arc<parking_lot::Mutex<Vec<Vec<u8>>>>, accepted: Arc<AtomicUsize>) {
    let connections = AtomicUsize::new(0);
    loop {
        let Ok((mut stream, _)) = listener.accept().await else { return };
        let (hello, _) = read_client_hello(&mut stream).await.unwrap();
        hellos.lock().push(hello);
        if connections.fetch_add(1, Ordering::SeqCst) == 0 {
            drop(stream);
            continue;
        }
        accepted.fetch_add(1, Ordering::SeqCst);
        stream.write_all(b"accepted").await.unwrap();
    }
}

#[tokio::test]
async fn a_stale_route_closes_the_client_which_reconnects_to_the_new_route() {
    let cluster = Cluster::new().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (hellos, accepted) = (Arc::new(parking_lot::Mutex::new(Vec::new())), Arc::new(AtomicUsize::new(0)));
    tokio::spawn(node(listener, Arc::clone(&hellos), Arc::clone(&accepted)));
    let ingress = cluster.ingress(port);
    assert_eq!(ingress.resolve("orders").await.unwrap().pool, Pool::new("pool-a"), "the route is cached");

    let edge = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let edge_address = edge.local_addr().unwrap();
    let cancellation = CancellationToken::new();
    tokio::spawn(serve(edge, Arc::clone(&ingress), cancellation.clone()));
    let bytes = hello("orders.cell-a.example.com");

    // The database moved to pool-b: pool-a's node refuses, and the edge closes the client having sent it nothing.
    cluster.bind("pool-b").await;
    cluster.move_route("pool-b").await;
    let mut client = TcpStream::connect(edge_address).await.unwrap();
    client.write_all(&bytes).await.unwrap();
    let mut answer = Vec::new();
    client.read_to_end(&mut answer).await.unwrap();
    assert!(answer.is_empty(), "a refused connection carries no node bytes");
    assert_eq!(accepted.load(Ordering::SeqCst), 0);

    // The refusal dropped the cached route, though its time to live has not passed.
    assert_eq!(ingress.resolve("orders").await.unwrap().pool, Pool::new("pool-b"));

    // The client reconnects, and its unchanged ClientHello reaches the node that serves the name now.
    let mut client = TcpStream::connect(edge_address).await.unwrap();
    client.write_all(&bytes).await.unwrap();
    let mut answer = [0; 8];
    client.read_exact(&mut answer).await.unwrap();
    assert_eq!(&answer, b"accepted");
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
    assert_eq!(*hellos.lock(), vec![bytes.clone(), bytes]);
    cancellation.cancel();
}

#[tokio::test]
async fn a_client_that_opens_with_ssl_request_is_closed_unrouted() {
    let cluster = Cluster::new().await;
    let ingress = cluster.ingress(NODE_CLIENT_PORT);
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

struct TestHostClock;

impl rtdb_types::HostClock for TestHostClock {
    fn runtime_now(&self) -> std::time::Instant { tokio::time::Instant::now().into_std() }
    fn steady_now(&self) -> std::time::Instant { std::time::Instant::now() }
    fn wall_now(&self) -> std::time::SystemTime { std::time::SystemTime::now() }
}

#[tokio::test]
async fn the_cell_resolves_local_names_and_admits_live_peer_nodes() {
    use rtdb_identity::{Certified, NodeId as CertifiedNode, Scope};
    use rtdb_testkit::cell::{FakeStorage, SharedLog, key, node};
    use rtdb_types::lineage::LineageDbId;

    let cluster = Cluster::new().await;
    let pool = Pool::new("pool-a");
    let storage = Arc::new(FakeStorage::default());
    let log = SharedLog::default();
    let node = node(&cluster.registers, &storage, vec![(pool.clone(), log.as_writer(key(1)))], "local", key(1));
    let cell = node.lifecycle;
    assert_eq!(cell.serving_database("orders").await.unwrap(), Some(LineageDbId(cluster.db.0)));
    assert_eq!(cell.serving_database("missing").await.unwrap(), None);

    let peer = Certified {
        node: CertifiedNode(uuid::Uuid::from_u128(2)),
        scope: Scope::new("c", "pool-a").unwrap(),
        not_after: std::time::SystemTime::now() + Duration::from_secs(60),
        key: key(2),
    };
    assert!(!cell.admits_pool_node(&peer).await);
    let member = NodeId::new(peer.node.to_string());
    let mut record = MemberRecord {
        role: MemberRole::Worker, zone: "a".into(), addr: "127.0.0.1:7000".into(),
        key_digest: rtdb_cell::edge::writer_digest(peer.key), peer_cache: None, cache: None,
        reads_up_to: 1, draining: false, utilization: 0.0, expires_at: SystemClock.unix_millis() + 60_000,
    };
    cluster.registers.members().advertise_member(&pool, &member, &record).await.unwrap();
    assert!(!cell.admits_pool_node(&peer).await);

    record.role = MemberRole::Node;
    cluster.registers.members().advertise_member(&pool, &member, &record).await.unwrap();
    assert!(cell.admits_pool_node(&peer).await);
    let other_pool = Certified { scope: Scope::new("c", "pool-b").unwrap(), ..peer.clone() };
    assert!(!cell.admits_pool_node(&other_pool).await);

    record.expires_at = SystemClock.unix_millis() - 1;
    cluster.registers.members().advertise_member(&pool, &member, &record).await.unwrap();
    assert!(!cell.admits_pool_node(&peer).await);

    let observed = cluster.registers.names().name(&pool, "orders").await.unwrap().unwrap();
    let moved = NameRecord::Moved { pool: Pool::new("pool-b") };
    cluster.registers.names().put_name(&pool, "orders", Some(&observed), &moved).await.unwrap();
    assert_eq!(cell.serving_database("orders").await.unwrap(), None);
}
