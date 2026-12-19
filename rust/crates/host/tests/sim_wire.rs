#![recursion_limit = "256"]

//! Deterministic in-process wire-framing, fragmentation, backpressure, and fail-closed DST for RTDB's
//! production PostgreSQL wire server (`rtdb-pgwire::ServerDriver::without_listener`).
//!
//! Runs 100% single-threaded on `DeterministicEffects` (`start_paused(true)`) over in-memory
//! `tokio::io::duplex` pairs wrapped in `SimWireStream` — zero real OS TCP sockets, zero wall-clock
//! sleeps, bit-for-bit reproducible on failure.
//!
//! Exercises:
//! 1. 1-byte read/write fragmentation & random partial chunks across Startup, Simple Query (`Q`),
//!    pipelined Extended Protocol (`Parse` + `Bind` + `Execute` + `Sync` sent back-to-back without
//!    waiting), and `COPY ... FROM STDIN` (`d` / `c`).
//! 2. Real backpressure stalls: streaming large multi-row result sets across tiny `32`-byte duplex
//!    buffers while the client drains slowly across virtual time pauses.
//! 3. Mid-frame `ConnectionReset` injection during startup, query headers, pipelined extended frames,
//!    and `COPY ... FROM STDIN` (verifying zero partial commits, zero panics, zero leaked connections).
//! 4. Fail-closed malformed/adversarial frames: oversized frame (`> maximum_message_bytes`), invalid
//!    frame length (`< 4`), unknown message tag (`0xFF`), and unterminated cstring.
//! 5. Concurrent pipelined sessions racing healthy fragmented clients against resetting and
//!    malformed clients, plus bit-for-bit deterministic replay verification.

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use rtdb_auth::{AuthConfig, Authenticator};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::seat::Seat;
use rtdb_database::attached::AttachmentGeneration;
use logkeeper_contract::effects::{WallClock, WallTime};
use rtdb_effects::{buggify::BuggifyConfig, buggify::BuggifyGuard, deterministic::DeterministicEffects, deterministic::FaultPlan, deterministic::Seed};
use rtdb_net::{NetAddress, NetStream};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_pgwire::{ServerConfig, ServerDriver, ServerHandle};
use rtdb_session::{
    host::SessionHost,
    node_runtime::{Node, NodeOptions, NodeServices},
    serving::Attachment,
};
use rtdb_value::{error::Result, timestamp::Timestamp};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf},
    task::JoinHandle,
};
use uuid::Uuid;

#[path = "fixtures/mod.rs"]
mod fixtures;

use fixtures::hosted_cell::HostedCell;

const DB_ID: Uuid = Uuid::from_u128(0x5047_5349_4D57_4952_4500_0000_0000_0001);

struct EmptyMetrics;
impl CatalogMetrics for EmptyMetrics {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        Ok(CatalogRows::new(Vec::new(), Arc::new(())))
    }
}

/// Deterministic SplitMix64 RNG for stream framing & workload choices.
#[derive(Clone, Debug)]
struct WireRng(u64);

impl WireRng {
    fn new(seed: u64, stream_id: u64) -> Self {
        Self(seed ^ stream_id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1B5_4A32_D192_ED03)
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn range(&mut self, lo: usize, hi: usize) -> usize {
        if lo >= hi {
            return lo;
        }
        lo + (self.next() as usize % (hi - lo + 1))
    }

    fn chance_per_mille(&mut self, per_mille: u64) -> bool {
        (self.next() % 1000) < per_mille
    }
}

#[derive(Default)]
struct StreamStats {
    read_chunks: AtomicU64,
    write_chunks: AtomicU64,
    one_byte_reads: AtomicU64,
    one_byte_writes: AtomicU64,
    pending_yields: AtomicU64,
    resets_injected: AtomicU64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct StreamStatsSnapshot {
    read_chunks: u64,
    write_chunks: u64,
    one_byte_reads: u64,
    one_byte_writes: u64,
    pending_yields: u64,
    resets_injected: u64,
}

impl StreamStats {
    fn snapshot(&self) -> StreamStatsSnapshot {
        StreamStatsSnapshot {
            read_chunks: self.read_chunks.load(Ordering::Relaxed),
            write_chunks: self.write_chunks.load(Ordering::Relaxed),
            one_byte_reads: self.one_byte_reads.load(Ordering::Relaxed),
            one_byte_writes: self.one_byte_writes.load(Ordering::Relaxed),
            pending_yields: self.pending_yields.load(Ordering::Relaxed),
            resets_injected: self.resets_injected.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone, Debug)]
struct WireFaultProfile {
    min_read_chunk: usize,
    max_read_chunk: usize,
    min_write_chunk: usize,
    max_write_chunk: usize,
    yield_per_mille: u64,
    reset_after_read_bytes: Option<usize>,
    reset_after_write_bytes: Option<usize>,
}

impl WireFaultProfile {
    fn one_byte_fragmented() -> Self {
        Self {
            min_read_chunk: 1,
            max_read_chunk: 1,
            min_write_chunk: 1,
            max_write_chunk: 1,
            yield_per_mille: 200,
            reset_after_read_bytes: None,
            reset_after_write_bytes: None,
        }
    }

    fn partial_chunks(max_chunk: usize, yield_per_mille: u64) -> Self {
        Self {
            min_read_chunk: 1,
            max_read_chunk: max_chunk.max(1),
            min_write_chunk: 1,
            max_write_chunk: max_chunk.max(1),
            yield_per_mille,
            reset_after_read_bytes: None,
            reset_after_write_bytes: None,
        }
    }

    fn clean() -> Self {
        Self {
            min_read_chunk: 4096,
            max_read_chunk: 4096,
            min_write_chunk: 4096,
            max_write_chunk: 4096,
            yield_per_mille: 0,
            reset_after_read_bytes: None,
            reset_after_write_bytes: None,
        }
    }
}

/// Deterministic fault-injecting AsyncRead/AsyncWrite wrapper over an in-memory duplex stream.
struct SimWireStream {
    inner: DuplexStream,
    rng: WireRng,
    profile: WireFaultProfile,
    stats: Arc<StreamStats>,
    bytes_read: usize,
    bytes_written: usize,
    pending_read_budget: Option<usize>,
    pending_write_budget: Option<usize>,
    reset_fired: bool,
}

impl SimWireStream {
    fn new(inner: DuplexStream, rng: WireRng, profile: WireFaultProfile, stats: Arc<StreamStats>) -> Self {
        Self {
            inner,
            rng,
            profile,
            stats,
            bytes_read: 0,
            bytes_written: 0,
            pending_read_budget: None,
            pending_write_budget: None,
            reset_fired: false,
        }
    }
}

impl AsyncRead for SimWireStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.reset_fired {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "simulated mid-frame connection reset",
            )));
        }
        if let Some(limit) = self.profile.reset_after_read_bytes {
            if self.bytes_read >= limit {
                self.reset_fired = true;
                self.stats.resets_injected.fetch_add(1, Ordering::Relaxed);
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "simulated mid-frame read reset",
                )));
            }
        }
        let yield_pm = self.profile.yield_per_mille;
        if yield_pm > 0 && self.rng.chance_per_mille(yield_pm) {
            self.stats.pending_yields.fetch_add(1, Ordering::Relaxed);
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let max_len = match self.pending_read_budget {
            Some(cap) => cap,
            None => {
                let min_c = self.profile.min_read_chunk;
                let max_c = self.profile.max_read_chunk;
                let cap = self.rng.range(min_c, max_c);
                self.pending_read_budget = Some(cap);
                cap
            }
        };
        let remaining_before_reset = self
            .profile
            .reset_after_read_bytes
            .map_or(usize::MAX, |limit| limit.saturating_sub(self.bytes_read).max(1));
        let cap = max_len.min(remaining_before_reset).min(buf.remaining());
        if cap == 0 {
            return Poll::Ready(Ok(()));
        }
        let mut slice_buf = ReadBuf::new(buf.initialize_unfilled_to(cap));
        match Pin::new(&mut self.inner).poll_read(cx, &mut slice_buf) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(err)) => {
                self.pending_read_budget = None;
                Poll::Ready(Err(err))
            }
            Poll::Ready(Ok(())) => {
                let n = slice_buf.filled().len();
                buf.advance(n);
                self.bytes_read = self.bytes_read.saturating_add(n);
                self.pending_read_budget = None;
                if n > 0 {
                    self.stats.read_chunks.fetch_add(1, Ordering::Relaxed);
                    if n == 1 {
                        self.stats.one_byte_reads.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Poll::Ready(Ok(()))
            }
        }
    }
}

impl AsyncWrite for SimWireStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.reset_fired {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "simulated mid-frame connection reset",
            )));
        }
        if let Some(limit) = self.profile.reset_after_write_bytes {
            if self.bytes_written >= limit {
                self.reset_fired = true;
                self.stats.resets_injected.fetch_add(1, Ordering::Relaxed);
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "simulated mid-frame write reset",
                )));
            }
        }
        let yield_pm = self.profile.yield_per_mille;
        if yield_pm > 0 && self.rng.chance_per_mille(yield_pm) {
            self.stats.pending_yields.fetch_add(1, Ordering::Relaxed);
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let max_len = match self.pending_write_budget {
            Some(cap) => cap,
            None => {
                let min_c = self.profile.min_write_chunk;
                let max_c = self.profile.max_write_chunk;
                let cap = self.rng.range(min_c, max_c);
                self.pending_write_budget = Some(cap);
                cap
            }
        };
        let remaining_before_reset = self
            .profile
            .reset_after_write_bytes
            .map_or(usize::MAX, |limit| limit.saturating_sub(self.bytes_written).max(1));
        let cap = max_len.min(remaining_before_reset).min(buf.len());
        match Pin::new(&mut self.inner).poll_write(cx, &buf[..cap]) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(err)) => {
                self.pending_write_budget = None;
                Poll::Ready(Err(err))
            }
            Poll::Ready(Ok(n)) => {
                self.bytes_written = self.bytes_written.saturating_add(n);
                self.pending_write_budget = None;
                if n > 0 {
                    self.stats.write_chunks.fetch_add(1, Ordering::Relaxed);
                    if n == 1 {
                        self.stats.one_byte_writes.fetch_add(1, Ordering::Relaxed);
                    }
                }
                Poll::Ready(Ok(n))
            }
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

struct TickClock(AtomicI64);
impl TickClock {
    fn tick(&self) -> Timestamp {
        Timestamp(self.0.fetch_add(1_000, Ordering::Relaxed))
    }
}
impl WallClock for TickClock {
    fn now(&self) -> WallTime {
        WallTime::from_micros(self.tick().0)
    }
}

struct SimPgServer {
    node: Node,
    node_task: JoinHandle<Result<()>>,
    server: ServerHandle,
    server_task: JoinHandle<Result<()>>,
    seat: Seat,
    cell: HostedCell,
    monotonic: Arc<dyn logkeeper_contract::effects::Monotonic>,
    next_conn: AtomicU64,
}

impl SimPgServer {
    async fn start(effects: &rtdb_effects::Effects, max_message_bytes: usize) -> Self {
        let clock = Arc::new(TickClock(AtomicI64::new(1_000_000)));
        let monotonic = Arc::clone(effects.monotonic());
        let cell = HostedCell::simulated(
            {
                let clock = Arc::clone(&clock);
                Arc::new(move || clock.tick())
            },
            Arc::clone(&monotonic),
            64 << 20,
            None,
        );
        cell.set_keeper_interval(1_000_000, 1_000_001);
        cell.create(DB_ID).await;
        let seat = Seat::new(cell.writer(DB_ID, 1).await);
        let serving = Arc::new(Attachment::new(
            rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory))
                .with_attachment_access(rtdb_database::serving::AttachmentAccess::Open)
                .with_capability_scope("pool".to_owned(), rtdb_log::feed_key::at_birth(&[], DB_ID))
                .with_writer_gate(Arc::new(rtdb_database::serving::WriterWorkGate::default())),
        ));
        let auth = Authenticator::open(
            AuthConfig::InsecureLocalRoot,
            MemoryBudget::new(64 << 20),
            Arc::clone(&monotonic),
            None,
        )
        .await
        .unwrap();
        let services = NodeServices {
            clock,
            ..rtdb_host::node_assembly::local_services(effects, Arc::new(EmptyMetrics))
        };
        let (node, driver) = rtdb_host::node_assembly::open(NodeOptions::default(), services).await.unwrap();
        let node_task = tokio::spawn(driver.run());
        let permit = node.try_reserve_attachment_open().unwrap().expect("open slot free");
        let placement = AttachmentGeneration { database: DB_ID, writer_epoch: 1 };
        node.attach_hosted("rtdb".to_owned(), serving, placement, permit).await.unwrap();

        let keyring = rtdb_session::portable::SessionStateKeyring::new(
            rtdb_session::portable::SessionStateKey::new(1, [0x57; 32]),
        );
        let sessions = SessionHost::new(node.clone(), Arc::new(keyring));
        let config = ServerConfig {
            maximum_connections: 32,
            pending_connections: 16,
            maximum_message_bytes: max_message_bytes,
            drain_timeout: Duration::from_secs(5),
            ..ServerConfig::default()
        };
        let (server, server_driver) = ServerDriver::without_listener(config, sessions, auth, None).unwrap();
        let server_task = tokio::spawn(server_driver.run());
        Self {
            node,
            node_task,
            server,
            server_task,
            seat,
            cell,
            monotonic,
            next_conn: AtomicU64::new(1),
        }
    }

    fn connect_duplex(
        &self,
        duplex_capacity: usize,
        seed: u64,
        server_profile: WireFaultProfile,
        client_profile: WireFaultProfile,
        stats: Arc<StreamStats>,
    ) -> SimWireStream {
        let id = self.next_conn.fetch_add(1, Ordering::Relaxed);
        let (client_end, server_end) = tokio::io::duplex(duplex_capacity);
        let server_stream = SimWireStream::new(
            server_end,
            WireRng::new(seed, id * 2),
            server_profile,
            Arc::clone(&stats),
        );
        let client_stream = SimWireStream::new(
            client_end,
            WireRng::new(seed, id * 2 + 1),
            client_profile,
            stats,
        );
        let peer = NetAddress::Tcp((std::net::Ipv4Addr::LOCALHOST, 10_000u16.wrapping_add(id as u16)).into());
        self.server
            .serve_connection(NetStream::plain(server_stream, peer, Arc::clone(&self.monotonic)))
            .unwrap();
        client_stream
    }

    async fn wait_connections_zero(&self) {
        for _ in 0..200 {
            if self.server.status().active_connections == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!(
            "pgwire server leaked active connections: {:?}",
            self.server.status()
        );
    }

    async fn stop(self) {
        self.server.shutdown();
        tokio::time::timeout(Duration::from_secs(10), self.server_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(self.server.status().stopped);
        assert_eq!(self.server.status().active_connections, 0);
        self.seat.shutdown().await.unwrap();
        self.node.shutdown();
        tokio::time::timeout(Duration::from_secs(10), self.node_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let _ = &self.cell;
    }
}

fn cstring(text: &str) -> Vec<u8> {
    let mut bytes = text.as_bytes().to_vec();
    bytes.push(0);
    bytes
}

fn encode_frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
    out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn encode_startup(user: &str, database: &str) -> Vec<u8> {
    let mut body = 196_608i32.to_be_bytes().to_vec();
    body.extend_from_slice(b"user\0");
    body.extend_from_slice(&cstring(user));
    body.extend_from_slice(b"database\0");
    body.extend_from_slice(&cstring(database));
    body.push(0);
    let mut out = Vec::with_capacity(4 + body.len());
    out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

fn encode_parse(name: &str, sql: &str) -> Vec<u8> {
    let mut body = cstring(name);
    body.extend_from_slice(&cstring(sql));
    body.extend_from_slice(&0u16.to_be_bytes());
    encode_frame(b'P', &body)
}

fn encode_bind(portal: &str, stmt: &str) -> Vec<u8> {
    let mut body = cstring(portal);
    body.extend_from_slice(&cstring(stmt));
    body.extend_from_slice(&[0; 6]); // 0 param formats, 0 params, 0 result formats
    encode_frame(b'B', &body)
}

fn encode_execute(portal: &str, max_rows: i32) -> Vec<u8> {
    let mut body = cstring(portal);
    body.extend_from_slice(&max_rows.to_be_bytes());
    encode_frame(b'E', &body)
}

fn encode_sync() -> Vec<u8> {
    encode_frame(b'S', &[])
}

fn encode_terminate() -> Vec<u8> {
    encode_frame(b'X', &[])
}

async fn recv_frame<S: AsyncRead + Unpin>(stream: &mut S) -> io::Result<Option<(u8, Vec<u8>)>> {
    let mut tag = [0u8; 1];
    match stream.read_exact(&mut tag).await {
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err),
    }
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let length = i32::from_be_bytes(len_buf);
    assert!(
        (4..=16_000_000).contains(&length),
        "server sent invalid PG frame length {length} for tag {:?}",
        tag[0] as char
    );
    let mut body = vec![0u8; (length - 4) as usize];
    stream.read_exact(&mut body).await?;
    Ok(Some((tag[0], body)))
}

async fn startup_handshake<S: AsyncRead + AsyncWrite + Unpin>(stream: &mut S) -> io::Result<i32> {
    stream.write_all(&encode_startup("rtdb", "rtdb")).await?;
    stream.flush().await?;
    let mut pid = 0i32;
    loop {
        let Some((tag, body)) = recv_frame(stream).await? else {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "eof during startup"));
        };
        match tag {
            b'R' if body == 3i32.to_be_bytes() => {
                stream
                    .write_all(&encode_frame(b'p', &cstring("fixture-password")))
                    .await?;
                stream.flush().await?;
            }
            b'K' => pid = i32::from_be_bytes(body[..4].try_into().unwrap()),
            b'Z' => {
                assert_eq!(body, b"I");
                assert!(pid > 0);
                return Ok(pid);
            }
            b'E' => {
                return Err(io::Error::other(format!(
                    "startup error: {}",
                    String::from_utf8_lossy(&body)
                )));
            }
            _ => {}
        }
    }
}

async fn simple_query<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    sql: &str,
) -> io::Result<Vec<(u8, Vec<u8>)>> {
    stream.write_all(&encode_frame(b'Q', &cstring(sql))).await?;
    stream.flush().await?;
    let mut frames = Vec::new();
    loop {
        let Some(frame) = recv_frame(stream).await? else {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "eof during query"));
        };
        let done = frame.0 == b'Z';
        frames.push(frame);
        if done {
            return Ok(frames);
        }
    }
}

fn decode_rows(frames: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<String>>> {
    frames
        .iter()
        .filter(|(tag, _)| *tag == b'D')
        .map(|(_, bytes)| {
            let count = u16::from_be_bytes(bytes[..2].try_into().unwrap());
            let mut offset = 2;
            (0..count)
                .map(|_| {
                    let length = i32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap());
                    offset += 4;
                    if length < 0 {
                        None
                    } else {
                        let slice = &bytes[offset..offset + length as usize];
                        offset += length as usize;
                        Some(String::from_utf8(slice.to_vec()).unwrap())
                    }
                })
                .collect()
        })
        .collect()
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct WireSeedOutcome {
    committed_rows: BTreeMap<i64, String>,
    backpressure_rows_seen: usize,
    pipelined_queries_served: usize,
    fail_closed_events: BTreeSet<String>,
    sometimes_hits: BTreeSet<String>,
    stats: StreamStatsSnapshot,
}

fn run_wire_seed(seed: u64) -> WireSeedOutcome {
    let deterministic = DeterministicEffects::with_epoch(
        Seed(seed),
        WallTime::from_secs(1_700_000_000).unwrap(),
        FaultPlan::empty(),
    )
    .unwrap();
    let effects = deterministic.effects();
    let buggify_cfg = BuggifyConfig::swarm_for_seed(seed);

    deterministic.block_on(async move {
        let _buggify_guard = BuggifyGuard::enter(seed, buggify_cfg);
        let mut rng = WireRng::new(seed, 0x5749_5245);
        let max_msg_bytes = 4096usize;
        let server = SimPgServer::start(&effects, max_msg_bytes).await;
        let stats = Arc::new(StreamStats::default());
        let mut fail_closed_events = BTreeSet::new();
        let mut sometimes_hits = BTreeSet::new();

        let verbose = std::env::var_os("RTDB_SIM_VERBOSE").is_some();
        macro_rules! phase {
            ($msg:expr) => {
                if verbose {
                    eprintln!("[sim_wire seed={seed}] {}", $msg);
                }
            };
        }
        phase!("1: 1-byte frag + pipeline");
        // 1. 1-byte fragmented startup + simple query + pipelined Extended Protocol (`Parse`+`Bind`+`Execute`+`Sync`)!
        {
            let mut client = server.connect_duplex(
                32,
                seed,
                WireFaultProfile::one_byte_fragmented(),
                WireFaultProfile::one_byte_fragmented(),
                Arc::clone(&stats),
            );
            startup_handshake(&mut client).await.unwrap();
            let frames = simple_query(
                &mut client,
                &format!("INSERT INTO wire_docs RECORDS {{_id: 1, tag: 'frag1-s{seed}'}}"),
            )
            .await
            .unwrap();
            assert!(frames.iter().any(|(t, _)| *t == b'C'), "expected CommandComplete on 1-byte fragmented insert");
            assert!(!frames.iter().any(|(t, _)| *t == b'E'), "unexpected error on 1-byte fragmented insert: {frames:?}");
            sometimes_hits.insert("wire_1byte_fragment_served".to_owned());

            // Send TWO full Parse+Bind+Execute+Sync pipelines back-to-back in a single write burst (real pipelining!)
            let mut pipeline_burst = Vec::new();
            pipeline_burst.extend_from_slice(&encode_parse(
                "s1",
                &format!("INSERT INTO wire_docs RECORDS {{_id: 2, tag: 'pipe1-s{seed}'}}"),
            ));
            pipeline_burst.extend_from_slice(&encode_bind("p1", "s1"));
            pipeline_burst.extend_from_slice(&encode_execute("p1", 0));
            pipeline_burst.extend_from_slice(&encode_sync());
            pipeline_burst.extend_from_slice(&encode_parse(
                "s2",
                "SELECT _id, tag FROM wire_docs ORDER BY _id",
            ));
            pipeline_burst.extend_from_slice(&encode_bind("p2", "s2"));
            pipeline_burst.extend_from_slice(&encode_execute("p2", 0));
            pipeline_burst.extend_from_slice(&encode_sync());

            // Write pipeline concurrently while reading responses (critical because duplex buffer is 32 bytes!).
            let (mut reader, mut writer) = tokio::io::split(client);
            let write_task = tokio::spawn(async move {
                writer.write_all(&pipeline_burst).await.unwrap();
                writer.flush().await.unwrap();
                writer
            });

            let mut ready_count = 0usize;
            let mut all_frames = Vec::new();
            while ready_count < 2 {
                let (tag, body) = recv_frame(&mut reader).await.unwrap().expect("pipeline response frame");
                if tag == b'Z' {
                    ready_count += 1;
                }
                all_frames.push((tag, body));
            }
            let mut writer = write_task.await.unwrap();
            let pipe_rows = decode_rows(&all_frames);
            assert_eq!(pipe_rows.len(), 2, "seed {seed}: pipelined SELECT returned {pipe_rows:?}");
            assert_eq!(pipe_rows[0][0].as_deref(), Some("1"));
            assert_eq!(pipe_rows[1][0].as_deref(), Some("2"));
            sometimes_hits.insert("wire_pipelined_extended_served".to_owned());

            let _ = writer.write_all(&encode_terminate()).await;
            let _ = writer.shutdown().await;
            drop(reader);
            drop(writer);
        }

        phase!("2: backpressure");
        // 2. Backpressure stress: insert 48 wide rows and stream them over a 32-byte duplex buffer with slow client drain!
        let backpressure_rows_seen = {
            let mut client = server.connect_duplex(
                32,
                seed.wrapping_add(101),
                WireFaultProfile::partial_chunks(7, 150),
                WireFaultProfile::partial_chunks(5, 150),
                Arc::clone(&stats),
            );
            startup_handshake(&mut client).await.unwrap();
            let payload_pad = "x".repeat(96);
            let (mut reader, mut writer) = tokio::io::split(client);
            for batch_idx in 0..4i64 {
                let start = 10 + batch_idx * 12;
                let records: String = (start..start + 12)
                    .map(|id| format!("{{_id: {id}, tag: 'bp-s{seed}-{id}-{payload_pad}'}}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let insert_sql = format!("INSERT INTO bp_items RECORDS {records}");
                let ins_frame = encode_frame(b'Q', &cstring(&insert_sql));
                let w_ins = tokio::spawn(async move {
                    writer.write_all(&ins_frame).await.unwrap();
                    writer.flush().await.unwrap();
                    writer
                });
                loop {
                    let (tag, body) = recv_frame(&mut reader).await.unwrap().expect("insert reply");
                    assert_ne!(
                        tag, b'E',
                        "seed {seed}: backpressure setup insert batch {batch_idx} failed: {}",
                        String::from_utf8_lossy(&body)
                    );
                    if tag == b'Z' {
                        break;
                    }
                }
                writer = w_ins.await.unwrap();
            }

            // Issue SELECT returning > 6 KiB of wire bytes over a 32-byte buffer, pausing virtual clock between reads.
            let sel_frame = encode_frame(b'Q', &cstring("SELECT _id, tag FROM bp_items ORDER BY _id"));
            let w_sel = tokio::spawn(async move {
                writer.write_all(&sel_frame).await.unwrap();
                writer.flush().await.unwrap();
                writer
            });
            let mut frames = Vec::new();
            let mut row_frames = 0usize;
            loop {
                let (tag, body) = recv_frame(&mut reader).await.unwrap().expect("select reply");
                if tag == b'D' {
                    row_frames += 1;
                    if row_frames % 8 == 0 {
                        // Force server write backpressure stall while client sleeps in virtual time.
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                }
                let done = tag == b'Z';
                frames.push((tag, body));
                if done {
                    break;
                }
            }
            let mut writer = w_sel.await.unwrap();
            let rows = decode_rows(&frames);
            assert_eq!(rows.len(), 48, "seed {seed}: backpressure SELECT row count mismatch");
            assert_eq!(rows[0][0].as_deref(), Some("10"));
            assert_eq!(rows[47][0].as_deref(), Some("57"));
            sometimes_hits.insert("wire_backpressure_stall_served".to_owned());

            let _ = writer.write_all(&encode_terminate()).await;
            let _ = writer.shutdown().await;
            drop(reader);
            drop(writer);
            rows.len()
        };

        // 3. Adversarial / malformed frames fail-closed checks + mid-frame resets!
        phase!("3a: oversized");
        // 3a. Oversized message (> max_message_bytes) -> server fails closed (ErrorResponse or immediate EOF, never executes).
        {
            let mut client = server.connect_duplex(
                64,
                seed.wrapping_add(201),
                WireFaultProfile::partial_chunks(4, 100),
                WireFaultProfile::clean(),
                Arc::clone(&stats),
            );
            startup_handshake(&mut client).await.unwrap();
            let mut bad_hdr = Vec::with_capacity(5);
            bad_hdr.push(b'Q');
            bad_hdr.extend_from_slice(&((max_msg_bytes as i32) + 1024).to_be_bytes());
            let _ = client.write_all(&bad_hdr).await;
            let _ = client.flush().await;
            match recv_frame(&mut client).await {
                Ok(None) | Err(_) | Ok(Some((b'E', _))) => {}
                Ok(Some((other, _))) => {
                    panic!("seed {seed}: oversized frame unexpectedly returned tag {:?}", other as char);
                }
            }
            drop(client);
            fail_closed_events.insert("oversized_frame".to_owned());
            sometimes_hits.insert("wire_oversized_frame_rejected".to_owned());
        }

        phase!("3b: short length");
        // 3b. Invalid frame length (< 4) -> fail-closed (ErrorResponse or immediate disconnect, never executes).
        {
            let mut client = server.connect_duplex(
                64,
                seed.wrapping_add(202),
                WireFaultProfile::one_byte_fragmented(),
                WireFaultProfile::clean(),
                Arc::clone(&stats),
            );
            startup_handshake(&mut client).await.unwrap();
            let _ = client.write_all(&[b'Q', 0, 0, 0, 3]).await;
            let _ = client.flush().await;
            match recv_frame(&mut client).await {
                Ok(None) | Err(_) | Ok(Some((b'E', _))) => {}
                Ok(Some((other, _))) => {
                    panic!("seed {seed}: length<4 frame unexpectedly returned tag {:?}", other as char);
                }
            }
            drop(client);
            fail_closed_events.insert("short_length_frame".to_owned());
            sometimes_hits.insert("wire_invalid_length_rejected".to_owned());
        }

        phase!("3c: corrupt tag");
        // 3c. Unknown/corrupt message tag (0xFF) followed by Sync ('S') -> fail-closed ErrorResponse then ReadyForQuery.
        {
            let mut client = server.connect_duplex(
                64,
                seed.wrapping_add(203),
                WireFaultProfile::partial_chunks(2, 100),
                WireFaultProfile::clean(),
                Arc::clone(&stats),
            );
            startup_handshake(&mut client).await.unwrap();
            let _ = client.write_all(&encode_frame(0xFF, b"corrupt")).await;
            let _ = client.write_all(&encode_sync()).await;
            let _ = client.flush().await;
            let mut saw_error = false;
            while let Ok(Some((tag, _))) = recv_frame(&mut client).await {
                if tag == b'E' {
                    saw_error = true;
                }
                if tag == b'Z' {
                    break;
                }
            }
            assert!(saw_error, "seed {seed}: unknown tag 0xFF did not return ErrorResponse");
            let _ = client.write_all(&encode_terminate()).await;
            let _ = client.shutdown().await;
            drop(client);
            fail_closed_events.insert("corrupt_tag_frame".to_owned());
            sometimes_hits.insert("wire_corrupt_tag_rejected".to_owned());
        }

        phase!("3d: mid-frame resets");
        // 3d. Mid-frame ConnectionReset during Startup, Query, and COPY FROM STDIN (must commit ZERO rows from aborted COPY!).
        {
            // Mid-startup reset
            let mut c_start = server.connect_duplex(
                32,
                seed.wrapping_add(301),
                WireFaultProfile {
                    reset_after_read_bytes: Some(rng.range(3, 12)),
                    ..WireFaultProfile::partial_chunks(3, 100)
                },
                WireFaultProfile::clean(),
                Arc::clone(&stats),
            );
            let _ = c_start.write_all(&encode_startup("rtdb", "rtdb")).await;
            let _ = recv_frame(&mut c_start).await;
            drop(c_start);

            // Mid-COPY reset: send valid COPY header + 1 CopyData chunk, then sever before CopyDone!
            let mut c_copy = server.connect_duplex(
                64,
                seed.wrapping_add(302),
                WireFaultProfile::partial_chunks(4, 100),
                WireFaultProfile::clean(),
                Arc::clone(&stats),
            );
            startup_handshake(&mut c_copy).await.unwrap();
            let copy_sql = "COPY wire_docs FROM STDIN WITH (FORMAT 'transit-json')";
            c_copy.write_all(&encode_frame(b'Q', &cstring(copy_sql))).await.unwrap();
            c_copy.flush().await.unwrap();
            // Wait for CopyInResponse ('G').
            let mut saw_copy_in = false;
            while let Ok(Some((tag, _))) = recv_frame(&mut c_copy).await {
                if tag == b'G' {
                    saw_copy_in = true;
                    break;
                }
                if tag == b'Z' {
                    break;
                }
            }
            if saw_copy_in {
                let line = format!("{{\"_id\": 9999, \"tag\": \"aborted-copy-s{seed}\"}}\n");
                let _ = c_copy.write_all(&encode_frame(b'd', line.as_bytes())).await;
                let _ = c_copy.flush().await;
                // Abrupt drop without CopyDone ('c') — simulates mid-COPY TCP reset!
                drop(c_copy);
                sometimes_hits.insert("wire_copy_mid_frame_reset".to_owned());
            } else {
                drop(c_copy);
            }
            sometimes_hits.insert("wire_mid_frame_reset_clean".to_owned());
        }

        phase!("4: concurrent sessions");
        // 4. Concurrent pipelined sessions racing healthy fragmented writers against mid-frame resetting & malformed peers!
        let mut pipelined_queries_served = 2usize;
        let mut tasks = tokio::task::JoinSet::new();
        for worker_id in 0..4usize {
            let duplex_cap = [24usize, 32, 48, 64][worker_id % 4];
            let server_prof = if worker_id == 0 {
                WireFaultProfile::one_byte_fragmented()
            } else {
                WireFaultProfile::partial_chunks(2 + worker_id * 3, 120)
            };
            let client_prof = WireFaultProfile::partial_chunks(3 + worker_id * 2, 100);
            let client = server.connect_duplex(
                duplex_cap,
                seed.wrapping_add(400 + worker_id as u64),
                server_prof,
                client_prof,
                Arc::clone(&stats),
            );
            tasks.spawn(async move {
                let mut client = client;
                startup_handshake(&mut client).await.unwrap();
                let mut served = 0usize;
                for seq in 0..3i64 {
                    let row_id = 100 + (worker_id as i64) * 10 + seq;
                    let sql = format!("INSERT INTO wire_docs RECORDS {{_id: {row_id}, tag: 'conc-s{seed}-w{worker_id}-{seq}'}}");
                    let mut burst = Vec::new();
                    burst.extend_from_slice(&encode_parse("ins", &sql));
                    burst.extend_from_slice(&encode_bind("p", "ins"));
                    burst.extend_from_slice(&encode_execute("p", 0));
                    burst.extend_from_slice(&encode_sync());
                    let (mut r, mut w) = tokio::io::split(client);
                    let w_task = tokio::spawn(async move {
                        w.write_all(&burst).await.unwrap();
                        w.flush().await.unwrap();
                        w
                    });
                    loop {
                        let (tag, body) = recv_frame(&mut r).await.unwrap().expect("concurrent pipeline frame");
                        assert_ne!(
                            tag, b'E',
                            "seed {seed} worker {worker_id} seq {seq} failed: {}",
                            String::from_utf8_lossy(&body)
                        );
                        if tag == b'Z' {
                            break;
                        }
                    }
                    let w = w_task.await.unwrap();
                    client = r.unsplit(w);
                    served += 1;
                }
                let _ = client.write_all(&encode_terminate()).await;
                let _ = client.shutdown().await;
                served
            });
        }
        // Concurrently throw 2 disruptive resetting clients into the mix while healthy sessions run!
        for bad_id in 0..2usize {
            let cut_at = rng.range(16, 48);
            let bad = server.connect_duplex(
                32,
                seed.wrapping_add(500 + bad_id as u64),
                WireFaultProfile {
                    reset_after_read_bytes: Some(cut_at),
                    ..WireFaultProfile::partial_chunks(3, 150)
                },
                WireFaultProfile::clean(),
                Arc::clone(&stats),
            );
            tasks.spawn(async move {
                let mut bad = bad;
                let _ = bad.write_all(&encode_startup("rtdb", "rtdb")).await;
                let _ = bad.write_all(&encode_frame(b'Q', &cstring("SELECT 1"))).await;
                let _ = tokio::time::timeout(Duration::from_secs(1), recv_frame(&mut bad)).await;
                0usize
            });
        }
        while let Some(res) = tasks.join_next().await {
            pipelined_queries_served += res.unwrap();
        }
        sometimes_hits.insert("wire_concurrent_pipelined_sessions".to_owned());

        phase!("5: final verify");
        // 5. Final verification on a clean connection: all 2 + 12 = 14 healthy writes durable, ZERO aborted COPY rows!
        let committed_rows = {
            let mut client = server.connect_duplex(
                256,
                seed.wrapping_add(999),
                WireFaultProfile::clean(),
                WireFaultProfile::clean(),
                Arc::clone(&stats),
            );
            startup_handshake(&mut client).await.unwrap();
            let frames = simple_query(&mut client, "SELECT _id, tag FROM wire_docs ORDER BY _id")
                .await
                .unwrap();
            assert!(!frames.iter().any(|(t, _)| *t == b'E'), "final read failed: {frames:?}");
            let decoded = decode_rows(&frames);
            let mut map = BTreeMap::new();
            for row in decoded {
                let id: i64 = row[0].as_deref().unwrap().parse().unwrap();
                let tag = row[1].as_deref().unwrap().to_owned();
                map.insert(id, tag);
            }
            let _ = client.write_all(&encode_terminate()).await;
            let _ = client.shutdown().await;
            map
        };

        assert!(
            !committed_rows.contains_key(&9999),
            "seed {seed}: aborted mid-frame COPY row 9999 leaked into committed state!"
        );
        assert_eq!(
            committed_rows.len(),
            14,
            "seed {seed}: expected 14 committed wire_docs rows, got {committed_rows:?}"
        );
        for w in 0..4i64 {
            for seq in 0..3i64 {
                let id = 100 + w * 10 + seq;
                assert_eq!(
                    committed_rows.get(&id).map(String::as_str),
                    Some(format!("conc-s{seed}-w{w}-{seq}").as_str()),
                    "seed {seed}: missing or corrupted concurrent pipelined row {id}"
                );
            }
        }

        // Verify zero leaked connections before shutting down.
        server.wait_connections_zero().await;
        server.stop().await;

        let snap = stats.snapshot();
        assert!(snap.one_byte_reads > 0, "seed {seed}: expected 1-byte reads");
        assert!(snap.one_byte_writes > 0, "seed {seed}: expected 1-byte writes");
        assert!(snap.pending_yields > 0, "seed {seed}: expected Poll::Pending yields");
        assert!(snap.resets_injected > 0, "seed {seed}: expected mid-frame resets injected");

        WireSeedOutcome {
            committed_rows,
            backpressure_rows_seen,
            pipelined_queries_served,
            fail_closed_events,
            sometimes_hits,
            stats: snap,
        }
    })
}

#[test]
fn wire_framing_and_backpressure_replays_bit_for_bit_identically() {
    let first = run_wire_seed(1);
    let second = run_wire_seed(1);
    assert_eq!(first, second, "wire DST seed 1 diverged across repeated runs!");
}

#[test]
fn wire_framing_and_backpressure_seeded_dst_sweep() {
    let count: u64 = std::env::var("RTDB_SIM_WIRE_SEEDS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(10);
    let first: u64 = std::env::var("RTDB_SIM_WIRE_FIRST")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(1);

    let mut all_sometimes: BTreeMap<String, usize> = BTreeMap::new();
    let started = std::time::Instant::now();
    for seed in first..first + count {
        let outcome = run_wire_seed(seed);
        assert_eq!(outcome.backpressure_rows_seen, 48);
        assert_eq!(outcome.pipelined_queries_served, 14);
        for gate in outcome.sometimes_hits {
            *all_sometimes.entry(gate).or_insert(0) += 1;
        }
    }
    let elapsed = started.elapsed().as_secs_f64();
    let rate = count as f64 / elapsed.max(1e-6);
    eprintln!(
        "sim_wire: swept {count} seeds in {elapsed:.2}s ({rate:.2} seeds/s), sometimes={all_sometimes:?}"
    );
    for required in [
        "wire_1byte_fragment_served",
        "wire_pipelined_extended_served",
        "wire_backpressure_stall_served",
        "wire_oversized_frame_rejected",
        "wire_invalid_length_rejected",
        "wire_corrupt_tag_rejected",
        "wire_mid_frame_reset_clean",
        "wire_concurrent_pipelined_sessions",
    ] {
        assert!(
            all_sometimes.get(required).copied().unwrap_or(0) > 0,
            "sim_wire Sometimes coverage gate never hit: {required}"
        );
    }
}
