//! A PostgreSQL wire server over a placed node serving one Multi database, `rtdb`, and a raw protocol client for it.

use rtdb_cell::seat::Seat;
use std::sync::{Arc, atomic::{AtomicI64, Ordering}};
use std::time::Duration;
use rtdb_auth::{AuthConfig, Authenticator, Secret};
use rtdb_budget::memory::MemoryBudget;
use rtdb_session::node_runtime::{Node, NodeOptions, NodeServices};
use rtdb_history::attachment::placement::AttachmentGeneration;
use rtdb_session::serving::Attachment;
use bijection_effects::{WallClock, WallTime};
use crate::fixtures::hosted_cell::HostedCell;
use rtdb_pgwire::{ServerConfig, ServerDriver, ServerHandle};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_value::{error::Result, timestamp::Timestamp};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use uuid::Uuid;

pub(super) const DATABASE: Uuid = Uuid::from_u128(0x5047_5749_5245);

struct Metrics;
impl CatalogMetrics for Metrics { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }

/// The one clock the node and the cell read, ticking a millisecond each time it is read.
struct TickClock(AtomicI64);
impl TickClock {
    fn tick(&self) -> Timestamp { Timestamp(self.0.fetch_add(1000, Ordering::Relaxed)) }
}
impl WallClock for TickClock { fn now(&self) -> WallTime { WallTime::from_micros(self.tick().0) } }

pub struct Running {
    pub node: Node,
    node_task: JoinHandle<Result<()>>,
    pub server: Served,
    server_task: JoinHandle<Result<()>>,
    pub(super) multi: Arc<Attachment>,
    seat: Seat,
    extra_seats: Vec<Seat>,
    pub(super) cell: HostedCell,
}

impl Running {
    pub fn wal_sample(&self) -> rtdb_log::memory::WalSample {
        self.cell.logs().wal_sample()
    }

    pub async fn start(config: ServerConfig, password: Option<&str>) -> Self {
        let authentication = match password {
            Some(password) => AuthConfig::SingleRootUser { password: Secret::new(password) },
            None => AuthConfig::InsecureLocalRoot,
        };
        Self::start_with(config, authentication).await
    }
    pub async fn start_with(config: ServerConfig, authentication: AuthConfig) -> Self {
        Self::start_with_services(config, authentication, |_| {}).await
    }
    pub async fn start_with_services(config: ServerConfig, authentication: AuthConfig, configure: impl FnOnce(&mut NodeServices)) -> Self {
        Self::start_with_roots(config, authentication, None, configure).await
    }
    /// A server whose startups admit capability chains under `roots`.
    pub async fn start_with_roots(
        config: ServerConfig, authentication: AuthConfig, roots: Option<Arc<dyn rtdb_auth::TrustRootLookup>>,
        configure: impl FnOnce(&mut NodeServices),
    ) -> Self {
        Self::start_with_databases(config, Front::Plain, authentication, roots, configure, 0).await
    }

    /// Serves pgwire behind a direct-TLS front, as a node's client front terminates TLS before pgwire startup.
    pub async fn start_behind_tls(
        config: ServerConfig, tls: Arc<rustls::ServerConfig>, authentication: AuthConfig,
        roots: Option<Arc<dyn rtdb_auth::TrustRootLookup>>,
    ) -> Self {
        Self::start_with_databases(config, Front::Tls(tls), authentication, roots, |_| {}, 0).await
    }

    pub async fn start_with_databases(
        config: ServerConfig, front: Front, authentication: AuthConfig, roots: Option<Arc<dyn rtdb_auth::TrustRootLookup>>,
        configure: impl FnOnce(&mut NodeServices), isolated_databases: u32,
    ) -> Self {
        let clock = Arc::new(TickClock(AtomicI64::new(1_000_000)));
        let cell = HostedCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || clock.tick())
        });
        Self::start_on(clock, cell, config, front, authentication, roots, configure, isolated_databases).await
    }

    pub(super) async fn start_on(
        clock: Arc<dyn WallClock>, cell: HostedCell, config: ServerConfig, front: Front, authentication: AuthConfig,
        roots: Option<Arc<dyn rtdb_auth::TrustRootLookup>>, configure: impl FnOnce(&mut NodeServices), isolated_databases: u32,
    ) -> Self {
        cell.create(DATABASE).await;
        let seat = Seat::new(cell.writer(DATABASE, 1).await);
        let multi = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory))
            .with_attachment_access(rtdb_history::attachment::access::AttachmentAccess::Open)
            .with_capability_scope("pool".to_owned(), rtdb_log::feed_key::at_birth(&[], DATABASE))));

        let auth = Authenticator::open(authentication, MemoryBudget::new(64 << 20), rtdb_effects::system::monotonic(), None).await.unwrap();
        let mut services = NodeServices { clock, ..crate::fixtures::node::local_services(Arc::new(Metrics)) };
        configure(&mut services);
        let mut options = NodeOptions::default();
        options.execution_memory_bytes = options.execution_memory_bytes.max((isolated_databases as usize + 1) * (64 << 20));
        let (node, driver) = crate::fixtures::node::open(options, services).await.unwrap();
        let node_task = tokio::spawn(driver.run());
        let permit = node.try_reserve_attachment_open().unwrap().expect("a fresh placed node has an open slot");
        let placement = AttachmentGeneration { database: DATABASE.into(), writer_epoch: 1 };
        node.attach_hosted("rtdb".to_owned(), Arc::clone(&multi), placement, permit).await.unwrap();
        let mut extra_seats = Vec::new();
        for index in 1..=isolated_databases {
            let database = Uuid::from_u128(DATABASE.as_u128() + u128::from(index));
            cell.create(database).await;
            let seat = Seat::new(cell.writer(database, 1).await);
            let serving = Arc::new(Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_history::attachment::access::AttachmentAccess::Open)));
            let permit = node.try_reserve_attachment_open().unwrap().expect("an open slot for the fixture database");
            let placement = AttachmentGeneration { database: database.into(), writer_epoch: 1 };
            node.attach_hosted(format!("rtdb_case_{index}"), serving, placement, permit).await.unwrap();
            extra_seats.push(seat);
        }
        let keyring = rtdb_session::portable::SessionStateKeyring::new(rtdb_session::portable::SessionStateKey::new(1, [0x57; 32]));
        let sessions = rtdb_session::host::SessionHost::new(node.clone(), Arc::new(keyring));
        let (server, server_task) = listen(config, front, sessions, auth, roots, node.memory().clone()).await;
        Self { node, node_task, server, server_task, multi, seat, extra_seats, cell }
    }

    pub async fn copy_applied_version(&self) -> rtdb_storage_encoding::coord::Version {
        self.seat.maintenance().applied_head().await.unwrap().applied_version()
    }

    /// Submits `ops` to the database as the typed retry `retry`.
    pub async fn submit_typed(&self, retry: u8, ops: Vec<rtdb_typed_model::submit::Mutation>) {
        let handle = self.seat.handle().as_ref();
        let epoch = handle.adapter_writer().await.unwrap().epoch;
        let submit = rtdb_typed_model::submit::Submit {
            fence_lineage: None, blinding: None, guards: vec![], within: None, ops,
            database_id: rtdb_storage_encoding::coord::LogId::of(rtdb_storage_encoding::coord::DatabaseId(DATABASE.into_bytes())).bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(),
        };
        handle.adapter_submit(epoch, [7; 32], submit, None, rtdb_domain::scope::DecisionScope::unrestricted()).await.unwrap();
    }

    /// Ensure a retained root covers everything written so far.
    pub async fn flush(&self) {
        let written = self.copy_applied_version().await;
        let (through, _) = self.seat.maintenance().retained_root(None).await.unwrap();
        assert!(through >= written.0, "the retained root covers the written rows");
    }

    pub async fn stop(self) {
        self.server.shutdown(); tokio::time::timeout(Duration::from_secs(10), self.server_task).await.unwrap().unwrap().unwrap();
        assert!(self.server.status().stopped); assert_eq!(self.server.status().active_connections, 0);
        for seat in self.extra_seats { seat.shutdown().await.unwrap(); }
        self.seat.shutdown().await.unwrap();
        self.node.shutdown(); tokio::time::timeout(Duration::from_secs(10), self.node_task).await.unwrap().unwrap().unwrap();
    }
}

/// A pgwire server and the loopback address its fixture listener bound.
#[derive(Clone)]
pub struct Served { handle: ServerHandle, address: rtdb_net::NetAddress }
impl Served {
    pub fn address(&self) -> &rtdb_net::NetAddress { &self.address }
}
impl std::ops::Deref for Served {
    type Target = ServerHandle;
    fn deref(&self) -> &ServerHandle { &self.handle }
}

/// How the fixture's listener hands pgwire its connections: in plaintext, as a local deployment's loopback listener
/// does, or after terminating direct TLS, as a node's client front does.
pub enum Front {
    Plain,
    Tls(Arc<rustls::ServerConfig>),
}

pub async fn listen(
    config: ServerConfig,
    front: Front,
    sessions: rtdb_session::host::SessionHost,
    auth: Arc<Authenticator>,
    roots: Option<Arc<dyn rtdb_auth::TrustRootLookup>>,
    memory: Arc<MemoryBudget>,
) -> (Served, JoinHandle<Result<()>>) {
    use rtdb_net::{Network, TcpNetwork, listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening}};
    let mode = match front {
        Front::Plain => ListenerMode::Plain,
        Front::Tls(tls) => ListenerMode::Tls { acceptance: rtdb_net::Acceptance::Tls(tls), alpn_protocols: Vec::new() },
    };
    let clock_port = sessions.monotonic();
    let network = TcpNetwork::new(clock_port.clone());
    let listener = network.bind(rtdb_net::NetAddress::Tcp((std::net::Ipv4Addr::LOCALHOST, 0).into())).await.unwrap();
    let address = listener.local_addr();
    let permits = config.maximum_connections.saturating_add(config.pending_connections);
    let (server, driver) = ServerDriver::without_listener(config, sessions, auth, roots).unwrap();
    let listening = Listening::new(
        listener, mode, AcceptConfig { max_connections: permits, ..Default::default() },
        Arc::new(AcceptMetrics::default()), clock_port, tokio_util::sync::CancellationToken::new(),
    );
    let serve = server.clone();
    let server_task = tokio::spawn(async move {
        let listening = listening.run(move |stream| {
            let _ = serve.serve_connection(stream);
            async {}
        }, move |mut stream| {
            let memory = memory.clone();
            async move { let _ = rtdb_pgwire::refuse_over_capacity(&mut stream, &memory).await; }
        });
        tokio::select! {
            result = driver.run() => result,
            result = listening => result,
        }
    });
    (Served { handle: server, address }, server_task)
}

pub struct Client<S = TcpStream> { pub stream: S, pub process: i32, pub secret: i32 }
impl Client {
    pub async fn connect(server: &Served, password: Option<&str>) -> Self {
        Self::connect_named(server, password, None).await
    }
    pub async fn connect_named(server: &Served, password: Option<&str>, name: Option<&str>) -> Self {
        Self::startup(server, "rtdb", "rtdb", password, name).await
            .unwrap_or_else(|error| panic!("Startup failed: {}", String::from_utf8_lossy(&error)))
    }

    pub async fn startup(
        server: &Served, user: &str, database: &str, password: Option<&str>, name: Option<&str>,
    ) -> std::result::Result<Self, Vec<u8>> {
        let stream = TcpStream::connect(server.address().as_tcp().unwrap()).await.unwrap();
        Self::startup_on(stream, user, database, password, name).await
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> Client<S> {
    pub async fn startup_on(
        mut stream: S, user: &str, database: &str, password: Option<&str>, name: Option<&str>,
    ) -> std::result::Result<Self, Vec<u8>> {
        let mut bytes = 196608i32.to_be_bytes().to_vec();
        bytes.extend_from_slice(b"user\0");
        bytes.extend_from_slice(&cstring(user));
        bytes.extend_from_slice(b"database\0");
        bytes.extend_from_slice(&cstring(database));
        if let Some(name) = name {
            bytes.extend_from_slice(b"application_name\0");
            bytes.extend_from_slice(&cstring(name));
        }
        bytes.push(0);
        stream.write_i32((bytes.len() + 4) as i32).await.unwrap(); stream.write_all(&bytes).await.unwrap();
        let mut client = Self { stream, process: 0, secret: 0 };
        loop {
            let (tag, bytes) = client.receive().await;
            match tag {
                b'R' if bytes == 3i32.to_be_bytes() => client.send(b'p', &cstring(password.unwrap())).await,
                b'K' => { client.process = i32::from_be_bytes(bytes[..4].try_into().unwrap()); client.secret = i32::from_be_bytes(bytes[4..].try_into().unwrap()); },
                b'Z' => { assert_eq!(bytes, b"I"); break; },
                b'E' => return Err(bytes),
                _ => (),
            }
        }
        assert!(client.process > 0);
        Ok(client)
    }
    pub async fn send(&mut self, tag: u8, bytes: &[u8]) { self.stream.write_u8(tag).await.unwrap(); self.stream.write_i32((bytes.len() + 4) as i32).await.unwrap(); self.stream.write_all(bytes).await.unwrap(); self.stream.flush().await.unwrap(); }
    pub async fn receive(&mut self) -> (u8, Vec<u8>) {
        tokio::time::timeout(Duration::from_secs(10), async {
            let tag = self.stream.read_u8().await.unwrap(); let length = self.stream.read_i32().await.unwrap();
            assert!((4..1_000_000).contains(&length)); let mut bytes = vec![0; (length - 4) as usize]; self.stream.read_exact(&mut bytes).await.unwrap(); (tag, bytes)
        }).await.unwrap()
    }
    pub async fn through(&mut self, end: u8) -> Vec<(u8, Vec<u8>)> { let mut result = Vec::new(); loop { let frame = self.receive().await; let done = frame.0 == end; result.push(frame); if done { return result; } } }
    pub async fn query(&mut self, sql: &str) -> Vec<(u8, Vec<u8>)> { self.send(b'Q', &cstring(sql)).await; self.through(b'Z').await }
    pub async fn parse(&mut self, name: &str, sql: &str, oids: &[i32]) { let mut bytes = cstring(name); bytes.extend_from_slice(&cstring(sql)); bytes.extend_from_slice(&(oids.len() as u16).to_be_bytes()); for oid in oids { bytes.extend_from_slice(&oid.to_be_bytes()); } self.send(b'P', &bytes).await; }
    pub async fn bind(&mut self, portal: &str, statement: &str) {
        self.bind_formats(portal, statement, &[]).await;
    }
    pub async fn bind_formats(&mut self, portal: &str, statement: &str, formats: &[u16]) {
        let mut bytes = cstring(portal);
        bytes.extend_from_slice(&cstring(statement));
        bytes.extend_from_slice(&[0; 4]);
        bytes.extend_from_slice(&(formats.len() as u16).to_be_bytes());
        for format in formats { bytes.extend_from_slice(&format.to_be_bytes()); }
        self.send(b'B', &bytes).await;
    }
    pub async fn execute(&mut self, portal: &str, rows: i32) { let mut bytes = cstring(portal); bytes.extend_from_slice(&rows.to_be_bytes()); self.send(b'E', &bytes).await; }
}
pub fn cstring(text: &str) -> Vec<u8> { let mut bytes = text.as_bytes().to_vec(); bytes.push(0); bytes }
pub fn tags(frames: &[(u8, Vec<u8>)]) -> Vec<u8> { frames.iter().map(|frame| frame.0).collect() }

pub fn error_fields(body: &[u8]) -> (String, String, serde_json::Value) {
    let field = |tag: u8| body.split(|&byte| byte == 0).find_map(|field| field.strip_prefix(&[tag])).unwrap();
    let text = |tag: u8| String::from_utf8(field(tag).to_vec()).unwrap();
    (text(b'C'), text(b'M'), serde_json::from_slice(field(b'D')).unwrap())
}
pub fn rows(frames: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<Vec<u8>>>> {
    frames.iter().filter(|frame| frame.0 == b'D').map(|(_, bytes)| {
        let count = u16::from_be_bytes(bytes[..2].try_into().unwrap()); let mut offset = 2;
        (0..count).map(|_| { let length = i32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()); offset += 4; if length < 0 { None } else { let value = bytes[offset..offset + length as usize].to_vec(); offset += length as usize; Some(value) } }).collect()
    }).collect()
}

impl Running {
    pub fn advance_keeper_clock(&self, micros: i64) {
        self.cell.set_keeper_interval(micros, micros + 1);
    }

    pub async fn compact_once(&self) {
        use rtdb_maintenance::jobs::{JobBuilder, JobReply};
        let writer = self.seat.maintenance();
        let Some(root) = writer.job_root().await.unwrap() else { return };
        let jobs = self.cell.jobs();
        let cancel = tokio_util::sync::CancellationToken::new();
        for request in jobs.compaction_requests(DATABASE, root).await.unwrap() {
            if let Some(built) = jobs.build(&request, &cancel).await.unwrap() {
                writer.accept_job(request, JobReply::Built(built)).await.unwrap();
            }
        }
    }
}
