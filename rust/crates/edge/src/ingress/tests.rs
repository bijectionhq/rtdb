use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rtdb_store::directory::{Cell, Db, FileStore, NodeId, Pool, Registers};
use rtdb_identity::{Clock as _, SystemClock};
use rtdb_store::directory::registers::member::{MemberRecord, MemberRole};
use rtdb_store::directory::registers::name::NameRecord;
use rtdb_store::directory::registers::route::{RouteRecord, Tier};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

use super::*;

/// A minimal ClientHello body naming `host` by SNI, or no SNI at all.
fn hello_body(host: Option<&str>) -> Vec<u8> {
    let mut body = vec![3, 3];
    body.extend_from_slice(&[7; 32]);
    body.push(0);
    body.extend_from_slice(&[0, 2, 0x13, 0x01]);
    body.extend_from_slice(&[1, 0]);
    let mut extensions = Vec::new();
    // An extension before the server name, which the parser skips.
    extensions.extend_from_slice(&[0x00, 0x2b, 0x00, 0x03, 0x02, 0x03, 0x04]);
    if let Some(host) = host {
        let name = host.as_bytes();
        let entry_length = 3 + name.len();
        extensions.extend_from_slice(&0u16.to_be_bytes());
        extensions.extend_from_slice(&((entry_length + 2) as u16).to_be_bytes());
        extensions.extend_from_slice(&(entry_length as u16).to_be_bytes());
        extensions.push(0);
        extensions.extend_from_slice(&(name.len() as u16).to_be_bytes());
        extensions.extend_from_slice(name);
    }
    body.extend_from_slice(&(extensions.len() as u16).to_be_bytes());
    body.extend_from_slice(&extensions);
    body
}

/// `body` as a handshake message, framed in records of at most `split` bytes each.
fn records(body: &[u8], split: usize) -> Vec<u8> {
    let mut handshake = vec![1];
    handshake.extend_from_slice(&(body.len() as u32).to_be_bytes()[1..]);
    handshake.extend_from_slice(body);
    let mut bytes = Vec::new();
    for fragment in handshake.chunks(split) {
        bytes.extend_from_slice(&[22, 3, 1]);
        bytes.extend_from_slice(&(fragment.len() as u16).to_be_bytes());
        bytes.extend_from_slice(fragment);
    }
    bytes
}

fn hello(host: &str) -> Vec<u8> { records(&hello_body(Some(host)), 1 << 14) }

#[test]
fn the_sni_of_a_client_hello_names_the_database() {
    let bytes = hello("orders.cell-a.example.com");
    assert_eq!(parse_client_hello(&bytes).unwrap(), Hello::Complete { server_name: Some("orders.cell-a.example.com".into()) });
    assert_eq!(sni_name("Orders.cell-a.example.com").as_deref(), Some("orders"));
    assert_eq!(parse_client_hello(&records(&hello_body(None), 1 << 14)).unwrap(), Hello::Complete { server_name: None });
}

#[test]
fn a_client_hello_split_across_reads_and_records_is_reassembled() {
    let bytes = hello("orders.cell-a.example.com");
    for cut in [0, 3, 5, 9, bytes.len() - 1] {
        assert_eq!(parse_client_hello(&bytes[..cut]).unwrap(), Hello::Partial, "{cut}");
    }
    let split = records(&hello_body(Some("orders.cell-a.example.com")), 7);
    assert_eq!(parse_client_hello(&split).unwrap(), Hello::Complete { server_name: Some("orders.cell-a.example.com".into()) });
}

#[test]
fn bytes_that_are_not_a_client_hello_are_refused() {
    // pgwire's SSLRequest: the edge does not speak pgwire.
    assert!(parse_client_hello(&[0, 0, 0, 8, 4, 210, 22, 47]).is_err());
    // An application data record.
    assert!(parse_client_hello(&[23, 3, 3, 0, 1, 0]).is_err());
    // A handshake message other than a ClientHello.
    assert!(parse_client_hello(&[22, 3, 3, 0, 4, 2, 0, 0, 0]).is_err());
    // A host name with bytes no DNS name has.
    assert!(parse_client_hello(&hello("orders/../x")).is_err());
    // A body shorter than its declared extensions.
    let mut body = hello_body(Some("orders"));
    body.truncate(body.len() - 2);
    assert!(parse_client_hello(&records(&body, 1 << 14)).is_err());
}

#[test]
fn a_real_client_hello_names_its_server() {
    use tokio_rustls::rustls::{ClientConfig, ClientConnection, RootCertStore, pki_types::ServerName};
    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let config = ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions().unwrap()
        .with_root_certificates(RootCertStore::empty()).with_no_client_auth();
    let mut connection = ClientConnection::new(Arc::new(config), ServerName::try_from("orders.cell-a.example.com").unwrap()).unwrap();
    let mut bytes = Vec::new();
    connection.write_tls(&mut bytes).unwrap();
    assert_eq!(parse_client_hello(&bytes).unwrap(), Hello::Complete { server_name: Some("orders.cell-a.example.com".into()) });
}

#[test]
fn a_node_client_address_keeps_the_peer_host() {
    assert_eq!(client_address("10.0.0.7:7000", 6432).as_deref(), Some("10.0.0.7:6432"));
    assert_eq!(client_address("[fd00::7]:7000", 6432).as_deref(), Some("[fd00::7]:6432"));
    assert_eq!(client_address("no-port", 6432), None);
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
        Ingress::new(self.registers.clone(), self.cell.clone(), options, &TestHostClock).unwrap()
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
