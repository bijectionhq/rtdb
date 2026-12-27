#![recursion_limit = "256"]

//! Deterministic in-process wire-framing, fragmentation, backpressure, and fail-closed DST for RTDB's
//! production wire servers:
//! - PostgreSQL wire server (`rtdb-pgwire::ServerDriver::without_listener`)
//! - Production gRPC/HTTP2 adapter & Flight SQL server (`rtdb-adapter-server::DataService` +
//!   `rtdb-flight-sql::ServerDriver` behind `rtdb-grpc::AdmissionLayer` + `GrpcPathRouter` over Hyper)
//!
//! Runs 100% single-threaded on `DeterministicEffects` (`start_paused(true)`) over in-memory
//! `tokio::io::duplex` pairs wrapped in the one deterministic pipe (`logkeeper_wire_sim::SimWire`), each end's
//! profile its fault source — zero real OS TCP sockets, zero wall-clock sleeps, bit-for-bit reproducible
//! on failure.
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

include!("support/allocator.rs");

use rtdb_guidance as _;
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    num::NonZeroUsize,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use logkeeper_wire_sim::{SharedFaults, SimWire, WireFaults, WireOp, WireStep, WireTransfer};

use rtdb_auth::{AuthConfig, Authenticator};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::seat::Seat;
use rtdb_history::attachment::placement::AttachmentGeneration;
use bijection_effects::{WallClock, WallTime};
use rtdb_buggify::{BuggifyConfig, BuggifyGuard, BuggifyReport, BuggifySweepStats};
use rtdb_effects::{
    deterministic::{DeterministicEffects, FaultPlan, Seed},
};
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
#[path = "support/seed.rs"]
mod seed;
#[path = "support/shrink.rs"]
mod shrink;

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
    streams: parking_lot::Mutex<Vec<Vec<u8>>>,
    read_chunks: AtomicU64,
    write_chunks: AtomicU64,
    one_byte_reads: AtomicU64,
    one_byte_writes: AtomicU64,
    pending_yields: AtomicU64,
    resets_injected: AtomicU64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct StreamStatsSnapshot {
    streams: Vec<Vec<u8>>,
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
            streams: self.streams.lock().clone(),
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

/// Capture each direction independently, in connection creation order, below fragmentation and resets.
struct RecordedEnd {
    pipe: DuplexStream,
    stats: Arc<StreamStats>,
    direction: usize,
}

impl AsyncRead for RecordedEnd {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.pipe).poll_read(cx, buf)
    }
}

impl AsyncWrite for RecordedEnd {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let n = std::task::ready!(Pin::new(&mut self.pipe).poll_write(cx, buf))?;
        self.stats.streams.lock()[self.direction].extend_from_slice(&buf[..n]);
        Poll::Ready(Ok(n))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.pipe).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.pipe).poll_shutdown(cx)
    }
}

/// The profile as a fault source of the one deterministic pipe (`logkeeper_wire_sim::SimWire`), for one end:
/// a chunk drawn per operation, a cooperative yield, and a mid-frame reset at an exact byte offset.
struct ProfiledWire {
    rng: WireRng,
    profile: WireFaultProfile,
    stats: Arc<StreamStats>,
    bytes_read: usize,
    bytes_written: usize,
}

impl ProfiledWire {
    fn end(inner: DuplexStream, rng: WireRng, profile: WireFaultProfile, stats: Arc<StreamStats>) -> SimWire<RecordedEnd> {
        let direction = {
            let mut streams = stats.streams.lock();
            streams.push(Vec::new());
            streams.len() - 1
        };
        let end = RecordedEnd { pipe: inner, stats: Arc::clone(&stats), direction };
        let source: SharedFaults = Arc::new(parking_lot::Mutex::new(Self { rng, profile, stats, bytes_read: 0, bytes_written: 0 }));
        SimWire::new(end, source)
    }
}

impl WireFaults for ProfiledWire {
    fn step(&mut self, op: WireOp, offered: usize) -> WireStep {
        let profile = &self.profile;
        let (crossed, reset_after, min_chunk, max_chunk) = match op {
            WireOp::Read => (self.bytes_read, profile.reset_after_read_bytes, profile.min_read_chunk, profile.max_read_chunk),
            WireOp::Write => (self.bytes_written, profile.reset_after_write_bytes, profile.min_write_chunk, profile.max_write_chunk),
        };
        if reset_after.is_some_and(|limit| crossed >= limit) {
            self.stats.resets_injected.fetch_add(1, Ordering::Relaxed);
            return WireStep::Reset;
        }
        let yield_pm = profile.yield_per_mille;
        if yield_pm > 0 && self.rng.chance_per_mille(yield_pm) {
            self.stats.pending_yields.fetch_add(1, Ordering::Relaxed);
            return WireStep::Stall(Box::pin(tokio::task::yield_now()));
        }
        let before_reset = reset_after.map_or(usize::MAX, |limit| limit.saturating_sub(crossed).max(1));
        let cap = self.rng.range(min_chunk, max_chunk).min(before_reset);
        match NonZeroUsize::new(cap) {
            Some(cap) if cap.get() < offered => WireStep::Fragment(cap),
            _ => WireStep::Whole,
        }
    }

    fn moved(&mut self, WireTransfer { op, bytes, .. }: WireTransfer) {
        let (crossed, chunks, one_byte) = match op {
            WireOp::Read => (&mut self.bytes_read, &self.stats.read_chunks, &self.stats.one_byte_reads),
            WireOp::Write => (&mut self.bytes_written, &self.stats.write_chunks, &self.stats.one_byte_writes),
        };
        *crossed = crossed.saturating_add(bytes);
        if bytes > 0 {
            chunks.fetch_add(1, Ordering::Relaxed);
            if bytes == 1 {
                one_byte.fetch_add(1, Ordering::Relaxed);
            }
        }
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
    monotonic: Arc<dyn bijection_effects::Monotonic>,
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
            effects,
            64 << 20,
            None,
        );
        cell.set_keeper_interval(1_000_000, 1_000_001);
        cell.create(DB_ID).await;
        let seat = Seat::new(cell.writer(DB_ID, 1).await);
        let serving = Arc::new(Attachment::new(
            rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory))
                .with_attachment_access(rtdb_history::attachment::access::AttachmentAccess::Open)
                .with_capability_scope("pool".to_owned(), rtdb_log::feed_key::at_birth(&[], DB_ID)),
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
            ..rtdb_engine::node_assembly::local_services(effects, Arc::new(EmptyMetrics))
        };
        let (node, driver) = rtdb_engine::node_assembly::open(NodeOptions::default(), services).await.unwrap();
        let node_task = tokio::spawn(driver.run());
        let permit = node.try_reserve_attachment_open().unwrap().expect("open slot free");
        let placement = AttachmentGeneration { database: DB_ID.into(), writer_epoch: 1 };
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
    ) -> SimWire<RecordedEnd> {
        let id = self.next_conn.fetch_add(1, Ordering::Relaxed);
        let (client_end, server_end) = tokio::io::duplex(duplex_capacity);
        let server_stream = ProfiledWire::end(server_end, WireRng::new(seed, id * 2), server_profile, Arc::clone(&stats));
        let client_stream = ProfiledWire::end(client_end, WireRng::new(seed, id * 2 + 1), client_profile, stats);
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
    buggify: BuggifyReport,
    stats: StreamStatsSnapshot,
}

fn run_wire_seed(seed: u64) -> WireSeedOutcome {
    run_wire_seed_masked(seed, shrink::Mask::All)
}

// Both protocols use the same IDs for the initial two writes and read, each wide row,
// the slow read, each concurrent write and each disruptive peer. The last five are protocol specific.
const WIRE_STEPS: u64 = 71;

struct WirePlan {
    initial: [bool; 3],
    wide: [bool; 48],
    drain: bool,
    workers: [[bool; 3]; 4],
    peers: [bool; 2],
    protocol: [bool; 5],
}

impl WirePlan {
    fn new(mask: &shrink::Mask) -> Self {
        Self {
            initial: mask.steps(0),
            wide: mask.steps(3),
            drain: mask.keeps(51),
            workers: std::array::from_fn(|worker| mask.steps(52 + worker as u64 * 3)),
            peers: mask.steps(64),
            protocol: mask.steps(66),
        }
    }

    fn wide_rows(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.wide.len()).filter(move |&i| self.wide[i])
    }

    fn writes(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        self.workers.iter().enumerate().flat_map(|(worker, ops)| {
            ops.iter().enumerate().filter_map(move |(seq, &keep)| keep.then_some((worker, seq)))
        })
    }
}

// Removing every insert can also remove the table's implicit creation.
fn check_query_frames(seed: u64, frames: &[(u8, Vec<u8>)], expect_empty: bool) {
    for (tag, body) in frames {
        if *tag == b'E' {
            let missing_table = body.split(|&byte| byte == 0).any(|field| field == b"C42P01");
            assert!(expect_empty && missing_table, "seed {seed}: query error: {}", String::from_utf8_lossy(body));
        }
    }
}

fn run_wire_seed_masked(seed: u64, mask: shrink::Mask) -> WireSeedOutcome {
    let deterministic = DeterministicEffects::with_epoch(
        Seed(seed),
        WallTime::from_secs(1_700_000_000).unwrap(),
        FaultPlan::empty(),
    )
    .unwrap();
    let effects = deterministic.effects();
    let buggify_cfg = BuggifyConfig::swarm_for_seed(seed);

    deterministic.block_on(async move {
        let buggify_guard = BuggifyGuard::enter(seed, buggify_cfg);
        let plan = WirePlan::new(&mask);
        shrink::observe("wire setup", 0, (plan.initial, plan.drain, plan.wide.contains(&true)));
        let [simple, insert, select] = plan.initial;
        let [oversized, short, corrupt, startup_reset, copy_reset] = plan.protocol;
        let pipelines = usize::from(insert) + usize::from(select);
        let mut expected = BTreeMap::new();
        if simple {
            expected.insert(1i64, format!("frag1-s{seed}"));
        }
        if insert {
            expected.insert(2, format!("pipe1-s{seed}"));
        }
        let mut rng = WireRng::new(seed, 0x5749_5245);
        let max_msg_bytes = 4096usize;
        let server = SimPgServer::start(&effects, max_msg_bytes).await;
        let stats = Arc::new(StreamStats::default());
        let mut fail_closed_events = BTreeSet::new();
        let mut sometimes_hits = BTreeSet::new();

        let verbose = std::env::var_os("RTDB_SIM_VERBOSE").is_some();
        macro_rules! phase {
            ($msg:expr) => {
                shrink::observe("wire phase", 0, $msg);
                if verbose {
                    eprintln!("[sim_wire seed={seed}] {}", $msg);
                }
            };
        }
        phase!("1: 1-byte frag + pipeline");
        // 1. 1-byte fragmented startup + simple query + pipelined Extended Protocol (`Parse`+`Bind`+`Execute`+`Sync`)!
        if plan.initial.contains(&true) {
            let mut client = server.connect_duplex(
                32,
                seed,
                WireFaultProfile::one_byte_fragmented(),
                WireFaultProfile::one_byte_fragmented(),
                Arc::clone(&stats),
            );
            startup_handshake(&mut client).await.unwrap();
            if simple {
                let frames = simple_query(
                    &mut client,
                    &format!("INSERT INTO wire_docs RECORDS {{_id: 1, tag: 'frag1-s{seed}'}}"),
                )
                .await
                .unwrap();
                assert!(frames.iter().any(|(t, _)| *t == b'C'), "expected CommandComplete on 1-byte fragmented insert");
                assert!(!frames.iter().any(|(t, _)| *t == b'E'), "unexpected error on 1-byte fragmented insert: {frames:?}");
                sometimes_hits.insert("wire_1byte_fragment_served".to_owned());
            }

            // Each retained extended query contributes one Sync and one ReadyForQuery.
            let mut pipeline_burst = Vec::new();
            if insert {
                pipeline_burst.extend_from_slice(&encode_parse(
                    "s1",
                    &format!("INSERT INTO wire_docs RECORDS {{_id: 2, tag: 'pipe1-s{seed}'}}"),
                ));
                pipeline_burst.extend_from_slice(&encode_bind("p1", "s1"));
                pipeline_burst.extend_from_slice(&encode_execute("p1", 0));
                pipeline_burst.extend_from_slice(&encode_sync());
            }
            if select {
                pipeline_burst.extend_from_slice(&encode_parse(
                    "s2",
                    "SELECT _id, tag FROM wire_docs ORDER BY _id",
                ));
                pipeline_burst.extend_from_slice(&encode_bind("p2", "s2"));
                pipeline_burst.extend_from_slice(&encode_execute("p2", 0));
                pipeline_burst.extend_from_slice(&encode_sync());
            }

            // Write concurrently with the reader to avoid filling the 32-byte buffer.
            let (mut reader, mut writer) = tokio::io::split(client);
            let write_task = tokio::spawn(async move {
                writer.write_all(&pipeline_burst).await.unwrap();
                writer.flush().await.unwrap();
                writer
            });

            let mut ready_count = 0usize;
            let mut all_frames = Vec::new();
            while ready_count < pipelines {
                let (tag, body) = recv_frame(&mut reader).await.unwrap().expect("pipeline response frame");
                if tag == b'Z' {
                    ready_count += 1;
                }
                all_frames.push((tag, body));
            }
            let mut writer = write_task.await.unwrap();
            check_query_frames(seed, &all_frames, expected.is_empty());
            if select {
                let pipe_rows = decode_rows(&all_frames);
                assert_eq!(pipe_rows.len(), expected.len(), "seed {seed}: pipelined SELECT returned {pipe_rows:?}");
                for (row, id) in pipe_rows.iter().zip(expected.keys()) {
                    assert_eq!(row[0].as_deref().unwrap().parse::<i64>().unwrap(), *id);
                }
            }
            if pipelines == 2 {
                sometimes_hits.insert("wire_pipelined_extended_served".to_owned());
            }

            let _ = writer.write_all(&encode_terminate()).await;
            let _ = writer.shutdown().await;
            drop(reader);
            drop(writer);
        }

        phase!("2: backpressure");
        // 2. Backpressure stress: insert 48 wide rows and stream them over a 32-byte duplex buffer with slow client drain!
        let mut backpressure_rows_seen = 0;
        if plan.drain || plan.wide.contains(&true) {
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
            for batch_idx in 0..4usize {
                let records = plan.wide_rows()
                    .filter(|&i| i / 12 == batch_idx)
                    .map(|i| i + 10)
                    .map(|id| format!("{{_id: {id}, tag: 'bp-s{seed}-{id}-{payload_pad}'}}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                if records.is_empty() {
                    continue;
                }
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

            if plan.drain {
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
                writer = w_sel.await.unwrap();
                check_query_frames(seed, &frames, !plan.wide.contains(&true));
                let rows = decode_rows(&frames);
                shrink::observe("drain", 0, &rows);
                assert_eq!(rows.len(), plan.wide_rows().count(), "seed {seed}: backpressure SELECT row count mismatch");
                for (row, i) in rows.iter().zip(plan.wide_rows()) {
                    assert_eq!(row[0].as_deref().unwrap().parse::<usize>().unwrap(), 10 + i);
                }
                backpressure_rows_seen = rows.len();
                sometimes_hits.insert("wire_backpressure_stall_served".to_owned());
            }
            let _ = writer.write_all(&encode_terminate()).await;
            let _ = writer.shutdown().await;
            drop(reader);
            drop(writer);
        }

        // 3. Adversarial / malformed frames fail-closed checks + mid-frame resets!
        phase!("3a: oversized");
        // 3a. Oversized message (> max_message_bytes) -> server fails closed (ErrorResponse or immediate EOF, never executes).
        if oversized {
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
        if short {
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
        if corrupt {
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
        let startup_cut = rng.range(3, 12);
        if startup_reset {
            let mut c_start = server.connect_duplex(
                32,
                seed.wrapping_add(301),
                WireFaultProfile {
                    reset_after_read_bytes: Some(startup_cut),
                    ..WireFaultProfile::partial_chunks(3, 100)
                },
                WireFaultProfile::clean(),
                Arc::clone(&stats),
            );
            let _ = c_start.write_all(&encode_startup("rtdb", "rtdb")).await;
            let _ = recv_frame(&mut c_start).await;
            drop(c_start);
        }
        if copy_reset {
            // InsecureLocalRoot sends only the startup packet before the query.
            // Deliver a valid row, then reset in the middle of CopyDone's length field.
            let query = encode_frame(b'Q', &cstring("COPY wire_docs FROM STDIN WITH (FORMAT 'transit-json')"));
            let row = format!(r#"["^ ","_id",9999,"tag","aborted-copy-s{seed}"]"#);
            let data = encode_frame(b'd', row.as_bytes());
            let cut = encode_startup("rtdb", "rtdb").len() + query.len() + data.len() + 3;
            let mut c_copy = server.connect_duplex(
                64,
                seed.wrapping_add(302),
                WireFaultProfile::partial_chunks(4, 100),
                WireFaultProfile { reset_after_write_bytes: Some(cut), ..WireFaultProfile::clean() },
                Arc::clone(&stats),
            );
            startup_handshake(&mut c_copy).await.unwrap();
            c_copy.write_all(&query).await.unwrap();
            c_copy.flush().await.unwrap();
            while let Some((tag, _)) = recv_frame(&mut c_copy).await.unwrap() {
                if tag == b'G' {
                    c_copy.write_all(&data).await.unwrap();
                    let reset = c_copy.write_all(&encode_frame(b'c', &[])).await.unwrap_err();
                    assert_eq!(reset.kind(), io::ErrorKind::ConnectionReset);
                    sometimes_hits.insert("wire_copy_mid_frame_reset".to_owned());
                    break;
                }
                if tag == b'Z' {
                    break;
                }
            }
            drop(c_copy);
            sometimes_hits.insert("wire_mid_frame_reset_clean".to_owned());
        }

        phase!("4: concurrent sessions");
        // 4. Concurrent pipelined sessions racing healthy fragmented writers against mid-frame resetting & malformed peers!
        let mut pipelined_queries_served = pipelines;
        let mut tasks = tokio::task::JoinSet::new();
        for (worker_id, ops) in plan.workers.into_iter().enumerate() {
            if !ops.contains(&true) {
                continue;
            }
            shrink::observe("worker", worker_id as u64, ());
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
                for (seq, keep) in ops.into_iter().enumerate() {
                    if !keep {
                        continue;
                    }
                    let seq = seq as i64;
                    let row_id = 100 + (worker_id as i64) * 10 + seq;
                    shrink::observe_bytes("pipeline", worker_id as u64, &row_id.to_le_bytes());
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
                    shrink::observe_bytes("ready", worker_id as u64, &row_id.to_le_bytes());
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
            if !plan.peers[bad_id] {
                continue;
            }
            shrink::observe_bytes("peer reset", bad_id as u64, &cut_at.to_le_bytes());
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
        assert_eq!(pipelined_queries_served, pipelines + plan.writes().count());
        for (w, seq) in plan.writes() {
            expected.insert((100 + w * 10 + seq) as i64, format!("conc-s{seed}-w{w}-{seq}"));
        }
        if plan.workers.iter().filter(|ops| ops.contains(&true)).count() > 1 {
            sometimes_hits.insert("wire_concurrent_pipelined_sessions".to_owned());
        }

        phase!("5: final verify");
        // 5. Final verification on a clean connection: all retained healthy writes durable, ZERO aborted COPY rows!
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
            check_query_frames(seed, &frames, expected.is_empty());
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
        assert_eq!(committed_rows, expected, "seed {seed}: committed wire_docs mismatch");

        // Verify zero leaked connections before shutting down.
        server.wait_connections_zero().await;
        server.stop().await;

        let snap = stats.snapshot();
        if plan.initial.contains(&true) {
            assert!(snap.one_byte_reads > 0, "seed {seed}: expected 1-byte reads");
            assert!(snap.one_byte_writes > 0, "seed {seed}: expected 1-byte writes");
            assert!(snap.pending_yields > 0, "seed {seed}: expected Poll::Pending yields");
        }
        if startup_reset || copy_reset {
            assert!(snap.resets_injected > 0, "seed {seed}: expected mid-frame resets injected");
        }

        let buggify = buggify_guard.finish();
        if buggify.total_fires() > 0 {
            sometimes_hits.insert("buggify_fired".to_owned());
        }

        WireSeedOutcome {
            committed_rows,
            backpressure_rows_seen,
            pipelined_queries_served,
            fail_closed_events,
            sometimes_hits,
            buggify,
            stats: snap,
        }
    })
}

fn write_wire_receipt(
    env_var: &str,
    suite: &str,
    required: &[&str],
    seeds: &[u64],
    elapsed_secs: f64,
    seeds_per_sec: f64,
    sometimes_map: &BTreeMap<String, usize>,
    buggify_sweep: &BuggifySweepStats,
) {
    if let Ok(path) = std::env::var(env_var) {
        let buggify_snap = buggify_sweep.stats().sites;
        let buggify_sites: serde_json::Map<String, serde_json::Value> = buggify_snap
            .iter()
            .map(|(site, s)| {
                (
                    (*site).to_owned(),
                    serde_json::json!({
                        "active_seeds": s.active_seeds,
                        "hits": s.hits,
                        "fires": s.fires,
                    }),
                )
            })
            .collect();
        let receipt = serde_json::json!({
            "suite": suite,
            "seeds": seeds,
            "seed_count": seeds.len(),
            "elapsed_secs": elapsed_secs,
            "seeds_per_sec": seeds_per_sec,
            "sometimes_hits": sometimes_map,
            "coverage_min_seeds": 1,
            "required_gates": required,
            "buggify_compiled": rtdb_buggify::is_compiled(),
            "buggify_fires": buggify_sweep.stats().total_fires(),
            "buggify_sites": buggify_sites,
            "failures": [],
        });
        std::fs::write(&path, serde_json::to_string_pretty(&receipt).unwrap())
            .unwrap_or_else(|e| panic!("failed to write {suite} receipt to {path}: {e}"));
    }
}

fn configured_wire_seeds(default_count: u64) -> Vec<u64> {
    if let Ok(single) = std::env::var("RTDB_SIM_WIRE_SEED") {
        return vec![single.trim().parse().expect("RTDB_SIM_WIRE_SEED must be an integer")];
    }
    let count: u64 = std::env::var("RTDB_SIM_WIRE_SEEDS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default_count);
    let first: u64 = std::env::var("RTDB_SIM_WIRE_FIRST")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(1);
    (first..first + count).collect()
}

#[test]
fn wire_framing_and_backpressure_replays_bit_for_bit_identically() {
    let first = run_wire_seed(1);
    let second = run_wire_seed(1);
    assert_eq!(first, second, "wire DST seed 1 diverged across repeated runs!");
}

#[test]
fn wire_framing_and_backpressure_seeded_dst_sweep() {
    let seeds = shrink::seeds(|| configured_wire_seeds(10));
    let pinned = std::env::var_os("RTDB_SIM_WIRE_SEED").is_some();
    let workers = std::env::var("RTDB_SIM_WIRE_THREADS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(2usize)
        .clamp(1, seeds.len().max(1));
    let next = std::sync::atomic::AtomicUsize::new(0);
    let failed = std::sync::atomic::AtomicBool::new(false);
    let all_sometimes = std::sync::Mutex::new(BTreeMap::<String, usize>::new());
    let buggify_sweep = BuggifySweepStats::new();
    let started = std::time::Instant::now();

    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                let seeds_ref = &seeds;
                let next_ref = &next;
                let failed_ref = &failed;
                let sometimes_ref = &all_sometimes;
                let buggify_ref = &buggify_sweep;
                scope.spawn(move || loop {
                    if failed_ref.load(Ordering::Acquire) {
                        break;
                    }
                    let idx = next_ref.fetch_add(1, Ordering::Relaxed);
                    let Some(&seed) = seeds_ref.get(idx) else { break };
                    let replay_env = if pinned { format!("RTDB_SIM_WIRE_SEED={seed} ") } else { String::new() };
                    let outcome = shrink::run(seed, WIRE_STEPS, failed_ref, &replay_env, |mask| {
                        seed::sweep(seed, pinned, false, || run_wire_seed_masked(seed, mask))
                    });
                    buggify_ref.merge(&outcome.buggify);
                    let mut guard = sometimes_ref.lock().unwrap();
                    for gate in outcome.sometimes_hits {
                        *guard.entry(gate).or_insert(0) += 1;
                    }
                })
            })
            .collect();
        for handle in handles {
            if let Err(payload) = handle.join() {
                std::panic::resume_unwind(payload);
            }
        }
    });

    let elapsed = started.elapsed().as_secs_f64();
    let rate = seeds.len() as f64 / elapsed.max(1e-6);
    let all_sometimes = all_sometimes.into_inner().unwrap();
    eprintln!(
        "sim_wire(pgwire): swept {} seeds across {workers} workers in {elapsed:.2}s ({rate:.2} seeds/s), buggify_compiled={} fires={}, sometimes={all_sometimes:?}",
        seeds.len(),
        rtdb_buggify::is_compiled(),
        buggify_sweep.stats().total_fires(),
    );
    write_wire_receipt(
        "RTDB_SIM_WIRE_RECEIPT_PATH",
        "sim_wire_pgwire",
        REQUIRED,
        &seeds,
        elapsed,
        rate,
        &all_sometimes,
        &buggify_sweep,
    );
    const REQUIRED: &[&str] = &[
        "wire_1byte_fragment_served",
        "wire_pipelined_extended_served",
        "wire_backpressure_stall_served",
        "wire_oversized_frame_rejected",
        "wire_invalid_length_rejected",
        "wire_corrupt_tag_rejected",
        "wire_mid_frame_reset_clean",
        "wire_copy_mid_frame_reset",
        "wire_concurrent_pipelined_sessions",
    ];
    if std::env::var_os("RTDB_DST_MASK").is_some() || std::env::var_os("RTDB_DST_FLEET_SHARD").is_some() {
        return;
    }
    for &required in REQUIRED {
        assert!(
            all_sometimes.get(required).copied().unwrap_or(0) > 0,
            "sim_wire(pgwire) Sometimes coverage gate never hit: {required}"
        );
    }
    if seeds.len() >= 8 && rtdb_buggify::is_compiled() {
        assert!(
            all_sometimes.get("buggify_fired").copied().unwrap_or(0) > 0,
            "sim_wire(pgwire) BUGGIFY was compiled in but never fired across {} seeds!",
            seeds.len()
        );
    }
}

// =================================================================================================
// Production gRPC/HTTP2 wire DST: `rtdb-adapter-server` (`DataService`) + `rtdb-flight-sql`
// over `rtdb-grpc::{AdmissionLayer, GrpcPathRouter}` and `logkeeper_wire_sim::SimWire`.
// =================================================================================================

struct SimGrpcServer {
    node: Node,
    node_task: JoinHandle<Result<()>>,
    router: rtdb_grpc::router::GrpcPathRouter,
    connections: tokio::task::JoinSet<()>,
    flight_handle: rtdb_flight_sql::ServerHandle,
    flight_task: JoinHandle<Result<()>>,
    seat: Seat,
    cell: HostedCell,
    monotonic: Arc<dyn bijection_effects::Monotonic>,
    next_conn: AtomicU64,
}

impl SimGrpcServer {
    async fn start(effects: &rtdb_effects::Effects) -> Self {
        let clock = Arc::new(TickClock(AtomicI64::new(1_000_000)));
        let monotonic = Arc::clone(effects.monotonic());
        let cell = HostedCell::simulated(
            {
                let clock = Arc::clone(&clock);
                Arc::new(move || clock.tick())
            },
            effects,
            64 << 20,
            None,
        );
        cell.set_keeper_interval(1_000_000, 1_000_001);
        cell.create(DB_ID).await;
        let seat = Seat::new(cell.writer(DB_ID, 1).await);
        let serving = Arc::new(Attachment::new(
            rtdb_database::serving::HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory))
                .with_attachment_access(rtdb_history::attachment::access::AttachmentAccess::Open)
                .with_capability_scope("pool".to_owned(), rtdb_log::feed_key::at_birth(&[], DB_ID)),
        ));
        let auth = Authenticator::open(
            AuthConfig::UserList {
                users: BTreeMap::new(),
                rules: vec![rtdb_auth::MethodRule::any(rtdb_auth::Method::Trust)],
                grants: [(
                    "rtdb".to_owned(),
                    [(
                        "rtdb".to_owned(),
                        rtdb_auth::PolicyGrant::rights(rtdb_auth::RightSet::DATABASE_ALL),
                    )]
                    .into(),
                )]
                .into(),
            },
            MemoryBudget::new(64 << 20),
            Arc::clone(&monotonic),
            None,
        )
        .await
        .unwrap();
        let services = NodeServices {
            clock: Arc::clone(&clock) as Arc<dyn WallClock>,
            ..rtdb_engine::node_assembly::local_services(effects, Arc::new(EmptyMetrics))
        };
        let (node, driver) = rtdb_engine::node_assembly::open(NodeOptions::default(), services).await.unwrap();
        let node_task = tokio::spawn(driver.run());
        let permit = node.try_reserve_attachment_open().unwrap().expect("open slot free");
        let placement = AttachmentGeneration { database: DB_ID.into(), writer_epoch: 1 };
        node.attach_hosted("rtdb".to_owned(), serving, placement, permit).await.unwrap();

        let keyring = rtdb_session::portable::SessionStateKeyring::new(
            rtdb_session::portable::SessionStateKey::new(1, [0x58; 32]),
        );
        let sessions = SessionHost::new(node.clone(), Arc::new(keyring));
        let cancel = tokio_util::sync::CancellationToken::new();
        let admission = rtdb_grpc::admission::AdmissionLayer::new(
            auth.clone(),
            None,
            node.memory(),
            Arc::clone(&monotonic),
            Arc::clone(&clock) as Arc<dyn WallClock>,
            cancel.child_token(),
            64,
        );
        let data = rtdb_adapter_services::data::service::DataService::new(
            node.serving_catalog(),
            Arc::clone(&monotonic),
            Arc::clone(&clock) as Arc<dyn WallClock>,
            rtdb_adapter_services::data::service::DataRoutes::Catalog,
            admission.bearers().cloned(),
            Duration::from_secs(300),
        );
        let mut router = rtdb_grpc::router::GrpcPathRouter::new(Arc::clone(&monotonic));
        router.register_admitted(admission.admit(data));

        let (flight_handle, flight_driver) = rtdb_flight_sql::ServerDriver::new(
            rtdb_flight_sql::FlightTransport::default(),
            rtdb_flight_sql::FlightPorts::default(),
            sessions,
            auth,
        )
        .unwrap();
        flight_driver.register_flight(&mut router);
        let flight_task = tokio::spawn(flight_driver.run());

        Self {
            node,
            node_task,
            router,
            connections: tokio::task::JoinSet::new(),
            flight_handle,
            flight_task,
            seat,
            cell,
            monotonic,
            next_conn: AtomicU64::new(1),
        }
    }

    fn connect_raw_duplex(
        &mut self,
        duplex_capacity: usize,
        seed: u64,
        server_profile: WireFaultProfile,
        client_profile: WireFaultProfile,
        stats: Arc<StreamStats>,
    ) -> (SimWire<RecordedEnd>, NetAddress) {
        let id = self.next_conn.fetch_add(1, Ordering::Relaxed);
        let (client_end, server_end) = tokio::io::duplex(duplex_capacity);
        let server_stream = ProfiledWire::end(server_end, WireRng::new(seed, id * 2), server_profile, Arc::clone(&stats));
        let client_stream = ProfiledWire::end(client_end, WireRng::new(seed, id * 2 + 1), client_profile, stats);
        let peer = NetAddress::Tcp((std::net::Ipv4Addr::LOCALHOST, 20_000u16.wrapping_add(id as u16)).into());
        let stream = NetStream::plain(server_stream, peer.clone(), Arc::clone(&self.monotonic));
        let remote = peer.as_tcp();
        let router = self.router.clone();
        self.connections.spawn(async move {
            use hyper_util::rt::{TokioExecutor, TokioIo};
            use tower::ServiceExt as _;

            let service = hyper::service::service_fn(move |mut request: http::Request<hyper::body::Incoming>| {
                request.extensions_mut().insert(rtdb_grpc::origin::RequestOrigin {
                    remote,
                    proof: rtdb_crypto::ConnectionProof::Anonymous,
                    listener: rtdb_auth::ListenerAuth::Plain,
                    ..Default::default()
                });
                router.clone().oneshot(request)
            });
            // Tonic's listener hides Hyper's Date switch. Keep the listener's header budget and
            // dispatch through the same admission and egress router without consulting host time.
            let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                .max_header_list_size(rtdb_auth::MAX_REQUEST_HEADER_LIST_BYTES)
                .auto_date_header(false)
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
        (client_stream, peer)
    }

    async fn connect_channel(
        &mut self,
        duplex_capacity: usize,
        seed: u64,
        server_profile: WireFaultProfile,
        client_profile: WireFaultProfile,
        stats: Arc<StreamStats>,
    ) -> tonic::transport::Channel {
        const ATTEMPTS: u64 = 16;
        const STRIDE: u64 = 0x9E37_79B9_7F4A_7C15;
        // Each channel consumes its only stream. Redial with the same fault profiles before any RPC.
        let mut attempt = 0u64;
        loop {
            let wire_seed = seed.wrapping_add(attempt.wrapping_mul(STRIDE));
            let (client_stream, peer) = self.connect_raw_duplex(
                duplex_capacity, wire_seed, server_profile.clone(), client_profile.clone(), Arc::clone(&stats),
            );
            attempt += 1;
            match rtdb_grpc::client::channel(
                tonic::transport::Endpoint::from_static("http://grpc.test"),
                NetStream::plain(client_stream, peer, Arc::clone(&self.monotonic)),
            ).await {
                Ok(channel) => return channel,
                Err(_) if attempt < ATTEMPTS => tokio::task::yield_now().await,
                Err(error) => panic!("seed {seed}: gRPC handshake failed after {attempt} attempts: {error:?}"),
            }
        }
    }

    async fn stop(mut self) {
        self.connections.abort_all();
        while let Some(joined) = self.connections.join_next().await {
            if let Err(error) = joined {
                assert!(error.is_cancelled(), "gRPC connection panicked: {error}");
            }
        }
        drop(self.router);
        self.flight_handle.shutdown();
        tokio::time::timeout(Duration::from_secs(10), self.flight_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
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

#[test]
fn the_time_of_a_copy_counts_from_its_start_to_the_end_of_its_input() {
    let deterministic = DeterministicEffects::new(Seed(11), FaultPlan::empty()).unwrap();
    let effects = deterministic.effects();
    deterministic.block_on(async move {
        let server = SimPgServer::start(&effects, 4096).await;
        let mut client = server.connect_duplex(
            4096, 11, WireFaultProfile::clean(), WireFaultProfile::clean(), Arc::new(StreamStats::default()),
        );
        startup_handshake(&mut client).await.unwrap();
        simple_query(&mut client, "SET statement_timeout = '60s'").await.unwrap();
        for (id, wait, kept) in [(1, 30, true), (2, 61, false)] {
            let copy = "COPY timed_docs FROM STDIN WITH (FORMAT 'transit-json')";
            client.write_all(&encode_frame(b'Q', &cstring(copy))).await.unwrap();
            client.flush().await.unwrap();
            assert_eq!(recv_frame(&mut client).await.unwrap().unwrap().0, b'G');
            client.write_all(&encode_frame(b'd', format!(r#"["^ ","_id",{id}]"#).as_bytes())).await.unwrap();
            client.flush().await.unwrap();
            tokio::time::sleep(Duration::from_secs(wait)).await;
            client.write_all(&encode_frame(b'c', &[])).await.unwrap();
            client.flush().await.unwrap();
            let mut refused = None;
            loop {
                let (tag, body) = recv_frame(&mut client).await.unwrap().unwrap();
                match tag {
                    b'E' => refused = Some(body),
                    b'Z' => break,
                    _ => {}
                }
            }
            assert_eq!(refused.is_none(), kept, "a COPY whose input took {wait} s");
            assert!(refused.is_none_or(|body| body.split(|&byte| byte == 0).any(|field| field == b"C57014")));
        }
        let frames = simple_query(&mut client, "SELECT _id FROM timed_docs").await.unwrap();
        assert_eq!(decode_rows(&frames), [[Some("1".to_owned())]]);
        client.write_all(&encode_terminate()).await.unwrap();
        drop(client);
        server.wait_connections_zero().await;
        server.stop().await;
    });
}

#[test]
fn grpc_connect_redials_a_stream_closed_before_handshake() {
    let deterministic = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
    let effects = deterministic.effects();
    deterministic.block_on(async move {
        let mut server = SimGrpcServer::start(&effects).await;
        let first = server.next_conn.load(Ordering::Relaxed);
        let mut connect = Box::pin(server.connect_channel(
            64, u64::MAX, WireFaultProfile::one_byte_fragmented(), WireFaultProfile::clean(),
            Arc::new(StreamStats::default()),
        ));
        let injected = rtdb_buggify::is_compiled();
        if injected {
            let guard = BuggifyGuard::enter(7, BuggifyConfig::always_active(1_000_000));
            assert!(futures::poll!(connect.as_mut()).is_pending());
            assert_eq!(guard.finish().sites["grpc::closed_channel_on_connect"].fires, 1);
        }
        drop(connect.await);
        assert_eq!(server.next_conn.load(Ordering::Relaxed) - first, if injected { 2 } else { 1 });
        server.stop().await;
    });
}

fn adapter_db_id() -> rtdb_value::coord::DatabaseId {
    rtdb_value::coord::DatabaseId::from(DB_ID)
}

fn adapter_submit_body(
    retry_key_num: u64,
    ops: Vec<rtdb_typed_model::submit::Mutation>,
) -> rtdb_adapter_api::data::v1::SubmitRequest {
    let mut key = [0u8; 16];
    key[..8].copy_from_slice(&retry_key_num.max(1).to_be_bytes());
    key[8..].copy_from_slice(&0xAD4F_5749_5245_0001u64.to_be_bytes());
    let submit = rtdb_typed_model::submit::Submit {
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(adapter_db_id()).bytes(),
        retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual(key).unwrap(),
        guards: vec![],
        ops,

        within: None,
    };
    rtdb_adapter_api::typed::submit_to_wire(
        &submit,
        adapter_db_id(),
        "rtdb",
        None,
        None,
    )
    .unwrap()
}

fn adapter_put_op(
    table: &rtdb_typed_model::model::TableName,
    id: &str,
    tag: &str,
) -> rtdb_typed_model::submit::Mutation {
    rtdb_typed_model::submit::Mutation::Put {
        table: table.clone(),
        row: rtdb_typed_model::submit::PutRow {
            id: id.as_bytes().to_vec(),
            place: b"p".to_vec(),
            units: Default::default(),
            valid_from: None,
            valid_to: None,
            expires: None,
            columns: BTreeMap::from([(
                "tag".to_owned(),
                rtdb_typed_model::submit::Term::Value(rtdb_typed_model::model::Value::Utf8(tag.to_owned())),
            )]),

        },
    }
}

async fn adapter_submit_ok(
    client: &mut rtdb_adapter_api::DataClient<tonic::transport::Channel>,
    body: rtdb_adapter_api::data::v1::SubmitRequest,
) {
    let mut req = tonic::Request::new(futures::stream::once(std::future::ready(body)));
    req.metadata_mut()
        .insert("authorization", "Basic cnRkYjo=".parse().unwrap());
    let mut replies = client
        .submit(req)
        .await
        .unwrap()
        .into_inner();
    let mut applied = false;
    while let Some(reply) = replies.message().await.unwrap() {
        match reply.outcome {
            Some(rtdb_adapter_api::data::v1::submit_reply::Outcome::Applied(_)) => applied = true,
            Some(rtdb_adapter_api::data::v1::submit_reply::Outcome::Refusal(r)) => {
                panic!("adapter Submit unexpectedly refused: {r:?}");
            }
            _ => {}
        }
    }
    assert!(applied, "adapter Submit stream closed without Applied outcome");
}

fn decode_adapter_rows(arrow_ipc: &[u8]) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    if arrow_ipc.is_empty() {
        return out;
    }
    let reader = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(arrow_ipc), None).unwrap();
    for batch in reader {
        let batch = batch.unwrap();
        let id_idx = batch.schema().index_of("_id").unwrap();
        let tag_idx = batch.schema().index_of("tag").unwrap();
        let ids = batch
            .column(id_idx)
            .as_any()
            .downcast_ref::<arrow_array::BinaryArray>()
            .unwrap();
        let tags = batch
            .column(tag_idx)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            let id = String::from_utf8(ids.value(row).to_vec()).unwrap();
            let tag = tags.value(row).to_owned();
            out.insert(id, tag);
        }
    }
    out
}

async fn adapter_read_all(
    client: &mut rtdb_adapter_api::DataClient<tonic::transport::Channel>,
    table: &rtdb_typed_model::model::TableName,
    limit: u32,
    slow_drain: bool,
) -> BTreeMap<String, String> {
    let query = rtdb_typed_model::query::Query {
        predicate: rtdb_typed_model::filter::Predicate {
            table: table.clone(),
            places: BTreeSet::from([b"p".to_vec()]),
            families: Default::default(),
            valid: rtdb_typed_model::filter::ValidSelect::All,
            filter: None,
        },
        shape: rtdb_typed_model::query::Shape::PrimaryRows {
            project: rtdb_typed_model::query::Projection::All,
            limit,
            after: None,
            include_system_from: false,
        },
        staged: Default::default(),
        section_after: None,
    };
    let wire_query = rtdb_adapter_api::typed::query_to_wire(&query, None).unwrap();
    let mut req = tonic::Request::new(rtdb_adapter_api::data::v1::ReadRequest {
        database: "rtdb".into(),
        identity: Some(rtdb_adapter_api::data::v1::read_request::Identity::DatabaseId(bytes::Bytes::copy_from_slice(&adapter_db_id().0))),
        queries: vec![wire_query],
        ..Default::default()
    });
    req.metadata_mut()
        .insert("authorization", "Basic cnRkYjo=".parse().unwrap());
    let mut stream = client
        .read(req)
        .await
        .unwrap()
        .into_inner();
    let mut out = BTreeMap::new();
    while let Some(reply) = stream.message().await.unwrap() {
        if slow_drain {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        if let Some(rtdb_adapter_api::data::v1::read_reply::Outcome::Page(page)) = reply.outcome {
            for answer in page.answers {
                if let Some(rtdb_adapter_api::data::v1::answer::Answer::Rows(rows)) = answer.answer {
                    out.extend(decode_adapter_rows(&rows.arrow_ipc));
                }
            }
        }
    }
    out
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AdapterWireSeedOutcome {
    committed_rows: BTreeMap<String, String>,
    backpressure_rows_seen: usize,
    flight_answer: Option<i64>,
    fail_closed_events: BTreeSet<String>,
    sometimes_hits: BTreeSet<String>,
    buggify: BuggifyReport,
    stats: StreamStatsSnapshot,
}

fn run_adapter_wire_seed(seed: u64) -> AdapterWireSeedOutcome {
    run_adapter_wire_seed_masked(seed, shrink::Mask::All)
}

fn run_adapter_wire_seed_masked(seed: u64, mask: shrink::Mask) -> AdapterWireSeedOutcome {
    let deterministic = DeterministicEffects::with_epoch(
        Seed(seed ^ 0xAD4F_0000),
        WallTime::from_secs(1_700_000_000).unwrap(),
        FaultPlan::empty(),
    )
    .unwrap();
    let effects = deterministic.effects();
    let buggify_cfg = BuggifyConfig::swarm_for_seed(seed ^ 0xAD4F_0000);

    deterministic.block_on(async move {
        let buggify_guard = BuggifyGuard::enter(seed ^ 0xAD4F_0000, buggify_cfg);
        let plan = WirePlan::new(&mask);
        shrink::observe("wire setup", 0, (plan.initial, plan.drain, plan.wide.contains(&true)));
        let [bad_preface, oversized, raw_reset, submit_reset, flight_query] = plan.protocol;
        let mut expected = BTreeMap::new();
        let mut rng = WireRng::new(seed, 0xAD4F_5749);
        let mut server = SimGrpcServer::start(&effects).await;
        let stats = Arc::new(StreamStats::default());
        let mut fail_closed_events = BTreeSet::new();
        let mut sometimes_hits = BTreeSet::new();
        let docs_table = rtdb_typed_model::model::TableName::new("app", "wire_docs").unwrap();
        let bp_table = rtdb_typed_model::model::TableName::new("app", "bp_items").unwrap();

        let define_table = |table: &rtdb_typed_model::model::TableName| {
            rtdb_typed_model::submit::Mutation::Define(rtdb_typed_model::model::TableDef {
                table: table.clone(),
                columns: vec![rtdb_typed_model::model::ColumnDef {
                    name: "tag".into(),
                    ty: rtdb_typed_model::model::ColumnType::Utf8,
                    nullable: false,
                    backfill: None,
                }],
                indexes: vec![],
                valid_mode: false.into(),
                expires: false,
                primary_key: vec!["_id".into()], place_by: None,
            })
        };

        // 1. 1-byte fragmented `DataClient::submit` (DDL + Put) + `DataClient::read` over a 64-byte duplex buffer.
        {
            let ch = server
                .connect_channel(
                    64,
                    seed,
                    WireFaultProfile::one_byte_fragmented(),
                    WireFaultProfile::one_byte_fragmented(),
                    Arc::clone(&stats),
                )
                .await;
            let mut client = rtdb_adapter_api::DataClient::new(ch);
            // The schema is a prerequisite even for a trace with no retained puts.
            let mut ops = vec![define_table(&docs_table), define_table(&bp_table)];
            for (i, key) in ["k01", "k02"].into_iter().enumerate() {
                if plan.initial[i] {
                    let tag = format!("frag{}-s{seed}", i + 1);
                    ops.push(adapter_put_op(&docs_table, key, &tag));
                    expected.insert(key.to_owned(), tag);
                }
            }
            adapter_submit_ok(&mut client, adapter_submit_body(1, ops)).await;
            if plan.initial[2] {
                let rows = adapter_read_all(&mut client, &docs_table, 10, false).await;
                assert_eq!(rows, expected, "seed {seed}: 1-byte fragmented adapter Read mismatch");
                sometimes_hits.insert("adapter_wire_1byte_fragment_served".to_owned());
            }
        }

        // 2. Backpressure stress: submit 48 wide rows across 4 RPCs and stream them over a 64-byte duplex buffer
        // while the client drains slowly across virtual time.
        let mut backpressure_rows_seen = 0;
        if plan.drain || plan.wide.contains(&true) {
            let ch = server
                .connect_channel(
                    64,
                    seed.wrapping_add(101),
                    WireFaultProfile::partial_chunks(9, 150),
                    WireFaultProfile::partial_chunks(7, 150),
                    Arc::clone(&stats),
                )
                .await;
            let mut client = rtdb_adapter_api::DataClient::new(ch);
            let pad = "w".repeat(120);
            for batch_idx in 0..4usize {
                let ops: Vec<_> = plan.wide_rows()
                    .filter(|&i| i / 12 == batch_idx)
                    .map(|i| adapter_put_op(&bp_table, &format!("bp-{i:03}"), &format!("bp-s{seed}-{i}-{pad}")))
                    .collect();
                if !ops.is_empty() {
                    adapter_submit_ok(&mut client, adapter_submit_body(10 + batch_idx as u64, ops)).await;
                }
            }
            if plan.drain {
                let rows = adapter_read_all(&mut client, &bp_table, 64, true).await;
                shrink::observe("drain", 0, &rows);
                assert_eq!(rows.len(), plan.wide_rows().count(), "seed {seed}: adapter backpressure Read row count mismatch");
                for i in plan.wide_rows() {
                    assert_eq!(rows[&format!("bp-{i:03}")], format!("bp-s{seed}-{i}-{pad}"));
                }
                backpressure_rows_seen = rows.len();
                sometimes_hits.insert("adapter_wire_backpressure_stall_served".to_owned());
            }
        }

        // 3. Flight SQL framing over fragmented `SimWire` sharing the same `GrpcPathRouter`!
        let flight_answer = if flight_query {
            use arrow_flight::sql::ProstMessageExt as _;
            use futures::TryStreamExt as _;
            use prost::Message as _;
            let ch = server
                .connect_channel(
                    128,
                    seed.wrapping_add(150),
                    WireFaultProfile::partial_chunks(5, 120),
                    WireFaultProfile::partial_chunks(5, 120),
                    Arc::clone(&stats),
                )
                .await;
            let mut flight = arrow_flight::flight_service_client::FlightServiceClient::new(ch);
            let mut hs_req = tonic::Request::new(futures::stream::iter([arrow_flight::HandshakeRequest::default()]));
            hs_req.metadata_mut().insert("authorization", "Basic cnRkYjo=".parse().unwrap());
            hs_req.metadata_mut().insert("x-rtdb-database", "rtdb".parse().unwrap());
            let hs_resp = flight.handshake(hs_req).await.unwrap();
            let auth_hdr = hs_resp.metadata().get("authorization").cloned();
            let cookie_hdr = hs_resp.metadata().get("set-cookie").cloned();
            let _: Vec<_> = hs_resp.into_inner().try_collect().await.unwrap();

            let mut info_req = tonic::Request::new(arrow_flight::FlightDescriptor::new_cmd(
                arrow_flight::sql::CommandStatementQuery {
                    query: format!("SELECT {} AS answer", 42 + (seed % 100) as i64),
                    transaction_id: None,
                }
                .as_any()
                .encode_to_vec(),
            ));
            info_req.metadata_mut().insert("x-rtdb-database", "rtdb".parse().unwrap());
            if let Some(ref auth) = auth_hdr {
                info_req.metadata_mut().insert("authorization", auth.clone());
            }
            if let Some(ref cookie) = cookie_hdr {
                info_req.metadata_mut().insert("cookie", cookie.clone());
            }
            let info = flight.get_flight_info(info_req).await.unwrap().into_inner();
            let mut get_req = tonic::Request::new(info.endpoint[0].ticket.clone().unwrap());
            get_req.metadata_mut().insert("x-rtdb-database", "rtdb".parse().unwrap());
            if let Some(ref auth) = auth_hdr {
                get_req.metadata_mut().insert("authorization", auth.clone());
            }
            if let Some(ref cookie) = cookie_hdr {
                get_req.metadata_mut().insert("cookie", cookie.clone());
            }
            let data_stream = flight.do_get(get_req).await.unwrap().into_inner();
            let batches: Vec<arrow_array::RecordBatch> =
                arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
                    futures::TryStreamExt::map_err(data_stream, Into::into),
                )
                .try_collect()
                .await
                .unwrap();
            let answer = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap()
                .value(0);
            assert_eq!(answer, 42 + (seed % 100) as i64);
            sometimes_hits.insert("flight_wire_fragmented_query_served".to_owned());
            Some(answer)
        } else {
            None
        };

        // 4. Fail-closed adversarial / malformed wire controls + mid-frame ConnectionReset.
        // 4a. Garbage HTTP/2 connection preface -> server closes cleanly without panic.
        if bad_preface {
            let (mut raw, _) = server.connect_raw_duplex(
                64,
                seed.wrapping_add(201),
                WireFaultProfile::partial_chunks(3, 100),
                WireFaultProfile::clean(),
                Arc::clone(&stats),
            );
            let _ = raw.write_all(b"NOT-A-VALID-HTTP2-PREFACE\r\n\r\n").await;
            let _ = raw.flush().await;
            let mut sink = [0u8; 64];
            let _ = tokio::time::timeout(Duration::from_millis(200), raw.read(&mut sink)).await;
            drop(raw);
            fail_closed_events.insert("bad_http2_preface".to_owned());
            sometimes_hits.insert("adapter_wire_bad_preface_rejected".to_owned());
        }

        // 4b. Oversized gRPC length-prefixed frame on `/rtdb.data.v1.Data/Submit` (> 64 MiB MAX_MESSAGE_BYTES) ->
        // server fails closed with non-zero grpc-status / stream error without allocating 64 MiB or panicking.
        if oversized {
            use http_body_util::BodyExt as _;
            let (raw_stream, _) = server.connect_raw_duplex(
                256,
                seed.wrapping_add(202),
                WireFaultProfile::partial_chunks(16, 80),
                WireFaultProfile::clean(),
                Arc::clone(&stats),
            );
            let io = hyper_util::rt::TokioIo::new(raw_stream);
            let (mut sender, conn) = hyper::client::conn::http2::handshake(
                hyper_util::rt::TokioExecutor::new(),
                io,
            )
            .await
            .unwrap();
            let conn_task = tokio::spawn(async move {
                let _ = conn.await;
            });
            // 5-byte gRPC frame header: compressed=0, declared length = 67,108,865 bytes (> 64 MiB limit).
            let mut framed = Vec::with_capacity(21);
            framed.push(0u8);
            framed.extend_from_slice(&((64u32 * 1024 * 1024) + 1).to_be_bytes());
            framed.extend_from_slice(&[0x08; 16]);
            let req = http::Request::builder()
                .method(http::Method::POST)
                .uri("http://grpc.test/rtdb.data.v1.Data/Submit")
                .header("content-type", "application/grpc")
                .header("te", "trailers")
                .header("authorization", "Basic cnRkYjo=")
                .body(http_body_util::Full::new(bytes::Bytes::from(framed)))
                .unwrap();
            let rejected = match sender.send_request(req).await {
                Err(_) => true,
                Ok(resp) => {
                    let hdr_status = resp
                        .headers()
                        .get("grpc-status")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    match resp.into_body().collect().await {
                        Err(_) => true,
                        Ok(collected) => {
                            let trl_status = collected
                                .trailers()
                                .and_then(|t| t.get("grpc-status"))
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_owned);
                            let grpc_status = trl_status.or(hdr_status);
                            grpc_status.as_deref() != Some("0")
                        }
                    }
                }
            };
            drop(sender);
            let _ = conn_task.await;
            assert!(
                rejected,
                "seed {seed}: oversized >64 MiB gRPC frame unexpectedly succeeded!"
            );
            fail_closed_events.insert("oversized_grpc_frame".to_owned());
            sometimes_hits.insert("adapter_wire_oversized_frame_rejected".to_owned());
        }

        // 4c. Mid-frame ConnectionReset during streaming Submit (must NOT commit sentinel row!)
        let cut_at = rng.range(18, 60);
        let submit_cut = rng.range(48, 120);
        if raw_reset {
            let (mut raw, _) = server.connect_raw_duplex(
                64,
                seed.wrapping_add(301),
                WireFaultProfile {
                    reset_after_read_bytes: Some(cut_at),
                    ..WireFaultProfile::partial_chunks(4, 120)
                },
                WireFaultProfile::clean(),
                Arc::clone(&stats),
            );
            // Send valid HTTP/2 client preface + truncated frame header then hit server read reset.
            let _ = raw.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00").await;
            let _ = raw.write_all(&[0u8; 64]).await;
            let mut sink = [0u8; 64];
            let _ = tokio::time::timeout(Duration::from_millis(200), raw.read(&mut sink)).await;
            drop(raw);
        }
        if submit_reset {
            // Reset an active tonic DataClient mid-Submit (client writes oversized payload that triggers SimWire Reset mid-flight).
            let ch = server
                .connect_channel(
                    64,
                    seed.wrapping_add(302),
                    WireFaultProfile {
                        reset_after_read_bytes: Some(submit_cut),
                        ..WireFaultProfile::partial_chunks(5, 100)
                    },
                    WireFaultProfile::clean(),
                    Arc::clone(&stats),
                )
                .await;
            let mut client = rtdb_adapter_api::DataClient::new(ch);
            let body = adapter_submit_body(
                302,
                vec![adapter_put_op(&docs_table, "aborted-reset", &"r".repeat(512))],
            );
            let mut req = tonic::Request::new(futures::stream::once(std::future::ready(body)));
            req.metadata_mut()
                .insert("authorization", "Basic cnRkYjo=".parse().unwrap());
            let submit_res = match client
                .submit(req)
                .await
            {
                Err(_) => false,
                Ok(resp) => resp.into_inner().message().await.is_ok(),
            };
            assert!(!submit_res, "seed {seed}: reset-injected Submit unexpectedly succeeded");
            sometimes_hits.insert("adapter_wire_mid_frame_reset_clean".to_owned());
        }

        // 5. Concurrent fragmented `DataClient` sessions racing disruptive resetting peers.
        let mut tasks = tokio::task::JoinSet::new();
        for (worker_id, ops) in plan.workers.into_iter().enumerate() {
            if !ops.contains(&true) {
                continue;
            }
            shrink::observe("worker", worker_id as u64, ());
            let duplex_cap = [64usize, 96, 128, 64][worker_id % 4];
            let server_prof = if worker_id == 0 {
                WireFaultProfile::one_byte_fragmented()
            } else {
                WireFaultProfile::partial_chunks(3 + worker_id * 3, 120)
            };
            let client_prof = WireFaultProfile::partial_chunks(4 + worker_id * 2, 100);
            let ch = server
                .connect_channel(
                    duplex_cap,
                    seed.wrapping_add(400 + worker_id as u64),
                    server_prof,
                    client_prof,
                    Arc::clone(&stats),
                )
                .await;
            let docs_table = docs_table.clone();
            tasks.spawn(async move {
                let mut client = rtdb_adapter_api::DataClient::new(ch);
                for (seq, keep) in ops.into_iter().enumerate() {
                    if !keep {
                        continue;
                    }
                    let seq = seq as u64;
                    let retry_key = 400 + (worker_id as u64) * 10 + seq;
                    shrink::observe_bytes("submit", worker_id as u64, &retry_key.to_le_bytes());
                    let id = format!("w{worker_id}-{seq}");
                    let tag = format!("conc-s{seed}-w{worker_id}-{seq}");
                    adapter_submit_ok(
                        &mut client,
                        adapter_submit_body(retry_key, vec![adapter_put_op(&docs_table, &id, &tag)]),
                    )
                    .await;
                    shrink::observe_bytes("submitted", worker_id as u64, &retry_key.to_le_bytes());
                }
            });
        }
        for bad_id in 0..2usize {
            let cut_at = rng.range(16, 48);
            if !plan.peers[bad_id] {
                continue;
            }
            shrink::observe_bytes("peer reset", bad_id as u64, &cut_at.to_le_bytes());
            let (mut raw, _) = server.connect_raw_duplex(
                64,
                seed.wrapping_add(500 + bad_id as u64),
                WireFaultProfile {
                    reset_after_read_bytes: Some(cut_at),
                    ..WireFaultProfile::partial_chunks(3, 120)
                },
                WireFaultProfile::clean(),
                Arc::clone(&stats),
            );
            tasks.spawn(async move {
                let _ = raw.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").await;
                let _ = raw.write_all(&[0xFF; 64]).await;
                let mut sink = [0u8; 32];
                let _ = tokio::time::timeout(Duration::from_millis(200), raw.read(&mut sink)).await;
            });
        }
        while let Some(res) = tasks.join_next().await {
            res.unwrap();
        }
        for (w, seq) in plan.writes() {
            expected.insert(format!("w{w}-{seq}"), format!("conc-s{seed}-w{w}-{seq}"));
        }
        if plan.workers.iter().filter(|ops| ops.contains(&true)).count() > 1 {
            sometimes_hits.insert("adapter_wire_concurrent_sessions".to_owned());
        }

        // 6. Final clean verification: all retained healthy rows durable, ZERO aborted/oversized rows!
        let committed_rows = {
            let ch = server
                .connect_channel(
                    1024,
                    seed.wrapping_add(999),
                    WireFaultProfile::clean(),
                    WireFaultProfile::clean(),
                    Arc::clone(&stats),
                )
                .await;
            let mut client = rtdb_adapter_api::DataClient::new(ch);
            adapter_read_all(&mut client, &docs_table, 64, false).await
        };

        assert!(
            !committed_rows.contains_key("oversized"),
            "seed {seed}: oversized Submit leaked into committed state!"
        );
        assert!(
            !committed_rows.contains_key("aborted-reset"),
            "seed {seed}: mid-frame reset Submit leaked into committed state!"
        );
        assert_eq!(committed_rows, expected, "seed {seed}: committed adapter wire_docs mismatch");

        server.stop().await;

        let snap = stats.snapshot();
        assert!(snap.one_byte_reads > 0, "seed {seed}: expected 1-byte reads on adapter wire");
        assert!(snap.one_byte_writes > 0, "seed {seed}: expected 1-byte writes on adapter wire");
        assert!(snap.pending_yields > 0, "seed {seed}: expected Poll::Pending yields on adapter wire");
        if raw_reset || submit_reset {
            assert!(snap.resets_injected > 0, "seed {seed}: expected mid-frame resets injected on adapter wire");
        }

        let buggify = buggify_guard.finish();
        if buggify.total_fires() > 0 {
            sometimes_hits.insert("buggify_fired".to_owned());
        }

        AdapterWireSeedOutcome {
            committed_rows,
            backpressure_rows_seen,
            flight_answer,
            fail_closed_events,
            sometimes_hits,
            buggify,
            stats: snap,
        }
    })
}

#[test]
fn adapter_wire_framing_and_backpressure_replays_bit_for_bit_identically() {
    let first = run_adapter_wire_seed(1);
    let second = run_adapter_wire_seed(1);
    assert_eq!(first, second, "RAW adapter and Flight SQL wire replay diverged for seed 1");
}

#[test]
fn adapter_wire_framing_and_backpressure_seeded_dst_sweep() {
    let seeds = shrink::seeds(|| configured_wire_seeds(10));
    let pinned = std::env::var_os("RTDB_SIM_WIRE_SEED").is_some();
    let workers = std::env::var("RTDB_SIM_WIRE_THREADS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(2usize)
        .clamp(1, seeds.len().max(1));
    let next = std::sync::atomic::AtomicUsize::new(0);
    let failed = std::sync::atomic::AtomicBool::new(false);
    let all_sometimes = std::sync::Mutex::new(BTreeMap::<String, usize>::new());
    let buggify_sweep = BuggifySweepStats::new();
    let started = std::time::Instant::now();

    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                let seeds_ref = &seeds;
                let next_ref = &next;
                let failed_ref = &failed;
                let sometimes_ref = &all_sometimes;
                let buggify_ref = &buggify_sweep;
                scope.spawn(move || loop {
                    if failed_ref.load(Ordering::Acquire) {
                        break;
                    }
                    let idx = next_ref.fetch_add(1, Ordering::Relaxed);
                    let Some(&seed) = seeds_ref.get(idx) else { break };
                    let replay_env = if pinned { format!("RTDB_SIM_WIRE_SEED={seed} ") } else { String::new() };
                    let outcome = shrink::run(seed, WIRE_STEPS, failed_ref, &replay_env, |mask| {
                        seed::sweep(seed, pinned, false, || run_adapter_wire_seed_masked(seed, mask))
                    });
                    buggify_ref.merge(&outcome.buggify);
                    let mut guard = sometimes_ref.lock().unwrap();
                    for gate in outcome.sometimes_hits {
                        *guard.entry(gate).or_insert(0) += 1;
                    }
                })
            })
            .collect();
        for handle in handles {
            if let Err(payload) = handle.join() {
                std::panic::resume_unwind(payload);
            }
        }
    });

    let elapsed = started.elapsed().as_secs_f64();
    let rate = seeds.len() as f64 / elapsed.max(1e-6);
    let all_sometimes = all_sometimes.into_inner().unwrap();
    eprintln!(
        "sim_wire(adapter+flight): swept {} seeds across {workers} workers in {elapsed:.2}s ({rate:.2} seeds/s), buggify_compiled={} fires={}, sometimes={all_sometimes:?}",
        seeds.len(),
        rtdb_buggify::is_compiled(),
        buggify_sweep.stats().total_fires(),
    );
    write_wire_receipt(
        "RTDB_SIM_ADAPTER_WIRE_RECEIPT_PATH",
        "sim_wire_adapter_flight",
        REQUIRED,
        &seeds,
        elapsed,
        rate,
        &all_sometimes,
        &buggify_sweep,
    );
    const REQUIRED: &[&str] = &[
        "adapter_wire_1byte_fragment_served",
        "adapter_wire_backpressure_stall_served",
        "flight_wire_fragmented_query_served",
        "adapter_wire_bad_preface_rejected",
        "adapter_wire_oversized_frame_rejected",
        "adapter_wire_mid_frame_reset_clean",
        "adapter_wire_concurrent_sessions",
    ];
    if std::env::var_os("RTDB_DST_MASK").is_some() || std::env::var_os("RTDB_DST_FLEET_SHARD").is_some() {
        return;
    }
    for &required in REQUIRED {
        assert!(
            all_sometimes.get(required).copied().unwrap_or(0) > 0,
            "sim_wire(adapter+flight) Sometimes coverage gate never hit: {required}"
        );
    }
    if seeds.len() >= 8 && rtdb_buggify::is_compiled() {
        assert!(
            all_sometimes.get("buggify_fired").copied().unwrap_or(0) > 0,
            "sim_wire(adapter+flight) BUGGIFY was compiled in but never fired across {} seeds!",
            seeds.len()
        );
    }
}

#[test]
fn wire_reads_with_all_inserts_removed_observe_no_rows() {
    let mask = shrink::Mask::Only(Arc::from([2, 51]));
    let pg = run_wire_seed_masked(1, mask.clone());
    assert!(pg.committed_rows.is_empty());
    assert_eq!(pg.backpressure_rows_seen, 0);
    let adapter = run_adapter_wire_seed_masked(1, mask);
    assert!(adapter.committed_rows.is_empty());
    assert_eq!(adapter.backpressure_rows_seen, 0);
}

#[test]
fn sparse_wire_masks_preserve_row_ids_and_worker_sequences() {
    let mask = shrink::Mask::Only(Arc::from([1, 2, 4, 50, 51, 57]));
    let pg = run_wire_seed_masked(7, mask.clone());
    assert_eq!(pg.committed_rows.keys().copied().collect::<Vec<_>>(), [2, 112]);
    assert_eq!(pg.pipelined_queries_served, 3);
    assert_eq!(pg.backpressure_rows_seen, 2);
    let adapter = run_adapter_wire_seed_masked(7, mask);
    assert_eq!(adapter.committed_rows.keys().map(String::as_str).collect::<Vec<_>>(), ["k02", "w1-2"]);
    assert_eq!(adapter.backpressure_rows_seen, 2);
    assert_eq!(adapter.flight_answer, None);
}

#[test]
fn sim_wire_pinned_regression_corpus() {
    // Pinned regression seeds covering both pgwire and adapter-server + Flight SQL wire DST.
    for seed in [1u64, 2, 7, 13, 42] {
        let pg = run_wire_seed(seed);
        assert_eq!(pg.backpressure_rows_seen, 48, "pinned pgwire seed {seed}");
        assert_eq!(pg.pipelined_queries_served, 14, "pinned pgwire seed {seed}");
        let adapter = run_adapter_wire_seed(seed);
        assert_eq!(adapter.backpressure_rows_seen, 48, "pinned adapter seed {seed}");
        assert_eq!(adapter.committed_rows.len(), 14, "pinned adapter seed {seed}");
    }
}
