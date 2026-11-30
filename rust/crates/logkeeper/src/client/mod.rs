//! The quorum client: a `Log` over a stream replicated on an ensemble of logkeepers.

mod audit;
mod connection;
mod ensemble;
mod read_index_evidence;
mod guarded_recovery;
pub(crate) mod recovery;
mod writer;

use async_trait::async_trait;
use bytes::Bytes;
use crate::decision::{DecisionCertificate, HandoffCertificate, StableDecision};
use ensemble::{Ack, Ensemble, MAXIMUM_BATCH_BYTES, MAXIMUM_BATCH_ENTRIES, check_retained};
use futures::stream::{FuturesUnordered, StreamExt};
use prost::Message;
use rtdb_storage::log::{AppendBuffer, AppendMode, AppendReceipt, GuardedAppend, Log, LogMetadata, LogOffset, LogRange, LogRecord, LogReplayTail, LogTail, ReplayHead};
use rtdb_storage::object_store::ReadReservation;
use rtdb_storage::{Error, Result};
use rtdb_types::{Anomaly, Timestamp, valid_journal_identity};
use std::collections::{BTreeSet, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use writer::{AppendTime, Tip, Writer};

pub use audit::{CertifiedRangeReader, JournalSyncObservation, RetainedAudit, audit_retained, certify_committed_prefix, certify_committed_range, certify_observed_entry, copy_certified_range, original_sync_observations, retain_original_entry_digest, timely_original_sync_upper, verify_certified_range};

/// Matches the read-side charge `LogRecord::retain` requires beyond the payload.
const RECORD_OVERHEAD_BYTES: usize = 256;

/// A direct Classic client route with an explicit or discovered journal identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JournalEndpoint {
    Member { address: String, journal: String },
    Address(String),
}

impl JournalEndpoint {
    pub fn address(&self) -> &str {
        match self { Self::Member { address, .. } | Self::Address(address) => address }
    }

    pub fn journal(&self) -> Option<&str> {
        match self { Self::Member { journal, .. } => Some(journal), Self::Address(_) => None }
    }
}

impl From<rtdb_types::JournalEndpoint> for JournalEndpoint {
    fn from(endpoint: rtdb_types::JournalEndpoint) -> Self {
        Self::Member { address: endpoint.address, journal: endpoint.journal }
    }
}

impl From<String> for JournalEndpoint {
    fn from(address: String) -> Self { Self::Address(address) }
}

impl From<&str> for JournalEndpoint {
    fn from(address: &str) -> Self { Self::Address(address.to_owned()) }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamConfig {
    pub servers: Vec<JournalEndpoint>,
    pub stream: String,
    pub write_quorum: usize,
    pub maximum_message_bytes: usize,
}

impl StreamConfig {
    pub fn bound(servers: Vec<rtdb_types::JournalEndpoint>, stream: String, write_quorum: usize, maximum_message_bytes: usize) -> Self {
        Self { servers: servers.into_iter().map(Into::into).collect(), stream, write_quorum, maximum_message_bytes }
    }
}

/// One ensemble's span of a stream: it holds the stream's lsns from `start_lsn` up to the next loglet's `start_lsn` in a chain.
/// A chain lists a stream's loglets oldest first; one stream name names the stream on every ensemble, and a server may belong to several of them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Loglet {
    pub servers: Vec<JournalEndpoint>,
    pub start_lsn: i64,
    pub write_quorum: usize,
}

/// Where a moved stream's new loglet starts holding its history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CopyFrom {
    /// The previous loglet's start, or its trim point when that is higher: the new ensemble holds everything the previous one held.
    Retained,
    /// This lsn, kept between the previous loglet's trim point and one past its recovered tail.
    Lsn(i64),
}

pub struct QuorumLog { shared: Arc<Shared> }

/// A fresh bound attested by a write quorum of the selected active loglet.
///
/// ```compile_fail
/// let _ = rtdb_logkeeper::ActiveLogletReadIndex {
///     stream: "another-stream".into(),
///     epoch: 1,
///     ensemble: Default::default(),
///     through: rtdb_storage::log::LogOffset(0),
/// };
/// ```
#[derive(Debug)]
pub struct ActiveLogletReadIndex {
    stream: String,
    epoch: u64,
    ensemble: Bytes,
    through: LogOffset,
    decision: Option<StableDecision>,
    handoff: Option<HandoffCertificate>,
    invocation: [u8; 16],
}

impl ActiveLogletReadIndex {
    pub fn stream(&self) -> &str { &self.stream }
    pub fn epoch(&self) -> u64 { self.epoch }
    pub fn ensemble(&self) -> &[u8] { &self.ensemble }
    pub fn through(&self) -> LogOffset { self.through }
    pub fn decision(&self) -> Option<&StableDecision> { self.decision.as_ref() }
    pub fn handoff(&self) -> Option<&HandoffCertificate> { self.handoff.as_ref() }
    pub fn invocation(&self) -> [u8; 16] { self.invocation }
}

struct Shared {
    ensemble: Arc<Ensemble>,
    /// The first lsn the current loglet holds; lower lsns are read from `earlier`.
    start: i64,
    earlier: Vec<Earlier>,
    role: Role,
    cancellation: CancellationToken,
}

/// A loglet before the current one, read for lsns in `[start, end)`, every one of them committed.
struct Earlier {
    ensemble: Ensemble,
    start: i64,
    end: i64,
    reader: Reader,
}

enum Role {
    Writer(Arc<Writer>),
    Reader(Reader),
}

struct Reader {
    /// The highest commit lsn any server has reported.
    latest: AtomicI64,
    preferred: AtomicUsize,
}

fn validate(config: &StreamConfig) -> rtdb_types::Result<()> {
    if config.servers.is_empty() || config.stream.is_empty() {
        return Err(Anomaly::incorrect("rtdb.logkeeper/invalid-stream-config", "a stream needs a name and at least one server"));
    }
    if config.servers.iter().map(JournalEndpoint::address).collect::<BTreeSet<_>>().len() != config.servers.len() {
        return Err(Anomaly::incorrect("rtdb.logkeeper/invalid-stream-config", "a server address can occupy only one slot per ensemble"));
    }
    let mut journals = BTreeSet::new();
    for journal in config.servers.iter().filter_map(JournalEndpoint::journal) {
        if !valid_journal_identity(journal) || !journals.insert(journal) {
            return Err(Anomaly::incorrect("rtdb.logkeeper/invalid-stream-config", "each member slot needs a distinct journal identity"));
        }
    }
    if !journals.is_empty() && journals.len() != config.servers.len() {
        return Err(Anomaly::incorrect("rtdb.logkeeper/invalid-stream-config", "a member ensemble needs an identity for every slot"));
    }
    if !journals.is_empty() && (config.write_quorum <= journals.len() / 2 || journals.len() > crate::decision::MAX_JOURNALS) {
        return Err(Anomaly::incorrect("rtdb.logkeeper/invalid-stream-config", "a member ensemble requires a bounded intersecting quorum"));
    }
    if config.write_quorum == 0 || config.write_quorum > config.servers.len() {
        return Err(Anomaly::incorrect("rtdb.logkeeper/invalid-stream-config", format!("write quorum {} must be between 1 and the {} servers", config.write_quorum, config.servers.len())));
    }
    Ok(())
}

/// Seals every server at `epoch`, recovers the stream's committed history onto a write quorum, and returns the stream's only writer at that epoch.
/// A later `open_writer` or `seal` at a higher epoch deposes it: its pending and later appends then fail with `Error::Deposed`.
pub async fn open_writer(config: StreamConfig, epoch: u64, cancellation: CancellationToken) -> rtdb_types::Result<Arc<QuorumLog>> {
    validate(&config)?;
    if epoch == 0 { return Err(Anomaly::incorrect("rtdb.logkeeper/invalid-epoch", "writer epochs start at 1")); }
    let ensemble = Arc::new(Ensemble::new(config));
    let writer = Writer::open(Arc::clone(&ensemble), epoch).await?;
    Ok(Arc::new(QuorumLog { shared: Arc::new(Shared { ensemble, start: 0, earlier: Vec::new(), role: Role::Writer(writer), cancellation }) }))
}

fn loglet_config(loglet: &Loglet, like: &StreamConfig) -> rtdb_types::Result<StreamConfig> {
    let config = StreamConfig { servers: loglet.servers.clone(), write_quorum: loglet.write_quorum, ..like.clone() };
    validate(&config)?;
    Ok(config)
}

fn validate_chain(chain: &[Loglet]) -> rtdb_types::Result<()> {
    if chain.is_empty() { return Err(Anomaly::incorrect("rtdb.logkeeper/invalid-chain", "a chain needs at least one loglet")); }
    if chain.windows(2).any(|pair| pair[0].start_lsn >= pair[1].start_lsn) || chain[0].start_lsn < 0 {
        return Err(Anomaly::incorrect("rtdb.logkeeper/invalid-chain", "a chain's loglets start at rising lsns from 0"));
    }
    Ok(())
}

/// The loglets of `chain` below `start`, each read up to its successor's start or `start`.
fn earlier(chain: &[Loglet], start: i64, like: &StreamConfig) -> rtdb_types::Result<Vec<Earlier>> {
    let kept: Vec<&Loglet> = chain.iter().take_while(|loglet| loglet.start_lsn < start).collect();
    kept.iter().enumerate().map(|(index, loglet)| {
        let end = kept.get(index + 1).map_or(start, |next| next.start_lsn);
        let reader = Reader { latest: AtomicI64::new(end - 1), preferred: AtomicUsize::new(0) };
        Ok(Earlier { ensemble: Ensemble::new(loglet_config(loglet, like)?), start: loglet.start_lsn, end, reader })
    }).collect()
}

/// Moves the stream to `new.servers` at `epoch`: seals the last loglet of `chain` at `epoch`, recovers its committed tail, copies it onto the new ensemble from where `from` says, and returns the stream's only writer at that epoch, which appends to the new ensemble alone.
/// `chain` lists the stream's earlier loglets oldest first; each uses its own write quorum under `new`'s stream name.
/// Lsns stay dense across the move, and [`QuorumLog::loglets`] gives the chain to record and hand to readers.
/// An `open_writer` or `seal` of the old ensemble at `epoch` or below is refused afterwards.
pub async fn open_writer_on(chain: Vec<Loglet>, new: StreamConfig, epoch: u64, from: CopyFrom, cancellation: CancellationToken) -> rtdb_types::Result<Arc<QuorumLog>> {
    open_writer_on_checkpoint(chain, new, epoch, from, None, cancellation).await
}

/// Opens a moved writer bound to the published checkpoint covering any discarded prefix.
pub async fn open_writer_on_checkpoint(chain: Vec<Loglet>, new: StreamConfig, epoch: u64, from: CopyFrom, checkpoint: Option<crate::HandoffCheckpoint>, cancellation: CancellationToken) -> rtdb_types::Result<Arc<QuorumLog>> {
    validate(&new)?;
    validate_chain(&chain)?;
    if epoch == 0 { return Err(Anomaly::incorrect("rtdb.logkeeper/invalid-epoch", "writer epochs start at 1")); }
    let previous_loglet = chain.last().expect("validated non-empty");
    let previous = Ensemble::new(loglet_config(previous_loglet, &new)?);
    let ensemble = Arc::new(Ensemble::new(new.clone()));
    let (writer, start) = Writer::open_moved(&previous, previous_loglet.start_lsn, Arc::clone(&ensemble), epoch, from, checkpoint).await?;
    let earlier = earlier(&chain, start, &new)?;
    Ok(Arc::new(QuorumLog { shared: Arc::new(Shared { ensemble, start, earlier, role: Role::Writer(writer), cancellation }) }))
}

/// Copy a fenced stream into a fresh physical stream without changing its
/// offsets. Success requires a destination quorum to commit the copied tail.
pub async fn copy_retained(source: StreamConfig, destination: StreamConfig, epoch: u64) -> rtdb_types::Result<()> {
    validate(&source)?;
    validate(&destination)?;
    if epoch == 0 || source.stream == destination.stream {
        return Err(Anomaly::incorrect("rtdb.logkeeper/copy-identity", "A copy requires a new stream and nonzero fence"));
    }
    Writer::copy_retained(&Ensemble::new(source), &Ensemble::new(destination), epoch).await?;
    Ok(())
}

/// Quorum-commits one page of a reserved target genesis. A replayed page is
/// accepted only if its stored overlap agrees byte for byte. Only the terminal
/// page asserts that the destination ends at this page's last offset.
pub async fn bootstrap_committed_page(
    config: &StreamConfig, epoch: u64, checkpoint: LogOffset, first: LogOffset,
    entries: &[crate::protocol::Entry], terminal: bool,
) -> rtdb_types::Result<()> {
    validate(config)?;
    let bytes = entries.iter().try_fold(0usize, |total, entry| total.checked_add(entry.encoded_len() + 16));
    if epoch == 0 || checkpoint.0 < -1 || first.0 <= checkpoint.0 || entries.len() > 4096
        || bytes.is_none_or(|bytes| bytes as u64 > MAXIMUM_BATCH_BYTES)
        || first.0.checked_add(entries.len() as i64).is_none() || (entries.is_empty() && !terminal)
        || entries.iter().enumerate().any(|(offset, entry)|
            entry.lsn != first.0 + offset as i64 || entry.epoch == 0
                || entry.epoch > epoch || entry.payload.len() > config.maximum_message_bytes)
    {
        return Err(Anomaly::incorrect("rtdb.logkeeper/bootstrap", "The replica genesis page does not follow its checkpoint"));
    }
    Writer::bootstrap_committed_page(
        &Ensemble::new(config.clone()), epoch, checkpoint.0, first.0, entries, terminal,
    ).await?;
    Ok(())
}

/// Reads committed entries from whichever reachable server has the highest commit lsn, failing over on error.
pub async fn open_reader(config: StreamConfig, cancellation: CancellationToken) -> rtdb_types::Result<Arc<QuorumLog>> {
    validate(&config)?;
    let current = Loglet { servers: config.servers.clone(), start_lsn: 0, write_quorum: config.write_quorum };
    open_reader_on(vec![current], config, cancellation).await
}

/// Reads a stream across its whole `chain`, oldest first: an lsn below a loglet's successor's start is read from that loglet.
/// `config` names the stream and its last loglet's servers, which must be the chain's last.
pub async fn open_reader_on(chain: Vec<Loglet>, config: StreamConfig, cancellation: CancellationToken) -> rtdb_types::Result<Arc<QuorumLog>> {
    validate(&config)?;
    validate_chain(&chain)?;
    let current = chain.last().expect("validated non-empty");
    if current.servers != config.servers || current.write_quorum != config.write_quorum {
        return Err(Anomaly::incorrect("rtdb.logkeeper/invalid-chain", "the reader and its last loglet must name the same ensemble"));
    }
    let (start, earlier) = (current.start_lsn, earlier(&chain, current.start_lsn, &config)?);
    let ensemble = Arc::new(Ensemble::new(config));
    let probes: Vec<_> = (0..ensemble.len()).map(|server| { let ensemble = &ensemble; async move { (server, ensemble.read(server, 0, 0, Duration::ZERO).await) } })
        .collect::<FuturesUnordered<_>>().collect().await;
    let mut best: Option<(usize, i64)> = None;
    let mut failures = Vec::new();
    for (server, probe) in probes {
        match probe {
            Ok(entries) if best.is_none_or(|(_, commit)| entries.commit_lsn > commit) => best = Some((server, entries.commit_lsn)),
            Ok(_) => (),
            Err(error) => failures.push(error.to_string()),
        }
    }
    let (preferred, latest) = best.ok_or_else(|| Anomaly::from(Error::Remote { key: ensemble.config.stream.clone(), message: format!("no server reachable: {}", failures.join("; ")) }))?;
    let reader = Reader { latest: AtomicI64::new(latest), preferred: AtomicUsize::new(preferred) };
    Ok(Arc::new(QuorumLog { shared: Arc::new(Shared { ensemble, start, earlier, role: Role::Reader(reader), cancellation }) }))
}

/// Fences the stream at `epoch` without becoming its writer; returns the highest lsn a write quorum of servers holds.
pub async fn seal(config: &StreamConfig, epoch: u64) -> rtdb_types::Result<LogOffset> {
    validate(config)?;
    if epoch == 0 { return Err(Anomaly::incorrect("rtdb.logkeeper/invalid-epoch", "epochs start at 1")); }
    let ensemble = Ensemble::new(config.clone());
    let replies = writer::seal_quorum(&ensemble, epoch).await?;
    Ok(LogOffset(replies.iter().map(|(_, sealed)| sealed.last_lsn).max().unwrap_or(-1)))
}

/// Fences the original stream and settles exactly the history its normal
/// recovery would select. The settled epoch has no activated append writer.
pub async fn seal_recover_committed(config: &StreamConfig, epoch: u64) -> rtdb_types::Result<LogOffset> {
    let (_, through) = seal_recover_bounds(config, epoch).await?;
    Ok(through)
}

/// Returns the settled trim floor and committed end of one recovered history.
pub async fn seal_recover_bounds(config: &StreamConfig, epoch: u64) -> rtdb_types::Result<(LogOffset, LogOffset)> {
    validate(config)?;
    if epoch == 0 { return Err(Anomaly::incorrect("rtdb.logkeeper/invalid-epoch", "epochs start at 1")); }
    let ensemble = Ensemble::new(config.clone());
    let (trim, through) = Writer::seal_recover_committed(&ensemble, epoch).await?;
    Ok((LogOffset(trim), LogOffset(through)))
}

/// Lets every server drop entries at or below `through`, which must be committed.
pub async fn trim(config: &StreamConfig, through: LogOffset) -> rtdb_types::Result<()> {
    trim_on(config, through, TrimPolicy::Quorum).await
}

/// Requires a fresh durable trim acknowledgement from each configured journal, including on retry.
pub async fn trim_all(config: &StreamConfig, through: LogOffset) -> rtdb_types::Result<()> {
    trim_on(config, through, TrimPolicy::DurableAll).await
}

#[derive(Clone, Copy)]
enum TrimPolicy { Quorum, DurableAll }

async fn trim_on(config: &StreamConfig, through: LogOffset, policy: TrimPolicy) -> rtdb_types::Result<()> {
    validate(config)?;
    let ensemble = Ensemble::new(config.clone());
    let required = match policy {
        TrimPolicy::Quorum => config.write_quorum,
        TrimPolicy::DurableAll => ensemble.len(),
    };
    let ensemble = &ensemble;
    let requests = (0..ensemble.len()).map(|server| async move {
        match policy {
            TrimPolicy::Quorum => ensemble.trim(server, through.0).await,
            TrimPolicy::DurableAll => ensemble.trim_durable(server, through.0).await,
        }
    });
    let mut replies: FuturesUnordered<_> = requests.collect();
    let mut trimmed = 0;
    while let Some(reply) = replies.next().await {
        if matches!(reply, Ok(Ack::Accepted(_))) { trimmed += 1; }
    }
    if trimmed < required {
        return Err(Error::Remote { key: config.stream.clone(), message: format!("trimmed {trimmed} servers, {required} are required") }.into());
    }
    Ok(())
}

/// Fences and permanently drops the stream on every configured server.
/// A retry at the same epoch completes the drop if a server missed the first attempt.
pub async fn drop_stream(config: &StreamConfig, epoch: u64) -> rtdb_types::Result<()> {
    validate(config)?;
    if epoch == 0 { return Err(Anomaly::incorrect("rtdb.logkeeper/invalid-epoch", "epochs start at 1")); }
    let ensemble = Ensemble::new(config.clone());
    let mut pending: FuturesUnordered<_> = (0..ensemble.len()).map(|server| {
        let ensemble = &ensemble;
        async move { (server, ensemble.drop_stream(server, epoch).await) }
    }).collect();
    let mut failures = Vec::new();
    while let Some((server, reply)) = pending.next().await {
        let failure = match reply {
            Ok(Ack::Accepted(_)) => continue,
            Ok(Ack::Refused(refused)) => format!("promised epoch {}", refused.promised),
            Err(error) => error.to_string(),
        };
        failures.push(format!("{}: {failure}", config.servers[server].address()));
    }
    if failures.is_empty() { return Ok(()); }
    Err(Error::Remote { key: config.stream.clone(), message: format!("stream drop is incomplete: {}", failures.join("; ")) }.into())
}

/// Retires a whole stream on every named journal. Each acknowledgment
/// follows the durable fence and deletion of the superseded segments.
pub async fn retire(config: &StreamConfig, epoch: u64) -> rtdb_types::Result<()> {
    validate(config)?;
    if epoch == 0 { return Err(Anomaly::incorrect("rtdb.logkeeper/invalid-epoch", "epochs start at 1")); }
    let ensemble = Ensemble::new(config.clone());
    let replies: Vec<_> = (0..ensemble.len()).map(|server| ensemble.retire(server, epoch)).collect::<FuturesUnordered<_>>().collect().await;
    let retired = replies.iter().filter(|reply| matches!(reply, Ok(Ack::Accepted(_)))).count();
    if retired != config.servers.len() {
        return Err(Error::Remote { key: config.stream.clone(), message: format!("retired {retired} of {} journals", config.servers.len()) }.into());
    }
    Ok(())
}

impl QuorumLog {
    fn enqueue_at(&self, payload: writer::AppendInput<'_>, time: AppendTime<'_>) -> Result<AppendReceipt> {
        let maximum = self.shared.ensemble.config.maximum_message_bytes;
        if payload.len() > maximum { return Err(Error::MessageTooLarge { size: payload.len(), maximum }); }
        self.shared.check_open()?;
        match &self.shared.role {
            Role::Writer(writer) => writer.enqueue(payload, time),
            Role::Reader(_) => Err(Error::ReadOnlyLog(PathBuf::from(&self.shared.ensemble.config.stream))),
        }
    }
    /// Finds a quorum-installed decision in the active loglet.
    /// A local decision recovered by the probe must be installed on a quorum before exposure.
    pub async fn read_index(&self, epoch: u64) -> Result<ActiveLogletReadIndex> {
        let ensemble = &self.shared.ensemble;
        let quorum = ensemble.config.write_quorum;
        let unavailable = |message: &str| Error::Remote { key: ensemble.config.stream.clone(), message: message.into() };
        if quorum <= ensemble.len() / 2 {
            return Err(unavailable("read indexes require intersecting write quorums"));
        }
        let nonce = *uuid::Uuid::new_v4().as_bytes();
        let round = async {
            let mut probes: FuturesUnordered<_> = (0..ensemble.len())
                .map(|server| async move { (server, ensemble.read_index(server, epoch, nonce).await) })
                .collect();
            let mut observed = Vec::with_capacity(quorum);
            while observed.len() < quorum {
                if observed.len() + probes.len() < quorum {
                    return Err(unavailable("a quorum did not confirm the active loglet"));
                }
                match probes.next().await.expect("need more probe replies") {
                    (server, Ok(decided)) => observed.push((server, decided)),
                    (_, Err(error @ Error::Deposed { .. })) => return Err(error),
                    _ => (),
                }
            }

            let confirmed = |through, decision, handoff| ActiveLogletReadIndex {
                stream: ensemble.stream(), epoch, ensemble: ensemble.identity().clone(),
                through: LogOffset(through), decision, handoff, invocation: nonce,
            };
            if let Some(scope) = ensemble.decision_scope(epoch) {
                let mut handoff: Option<HandoffCertificate> = None;
                let mut selected: Option<&DecisionCertificate> = None;
                for (_, reply) in &observed {
                    if let Some(proof) = &reply.handoff {
                        if !proof.authentic() || proof.handoff.destination != scope
                            || handoff.as_ref().is_some_and(|prior| prior.handoff != proof.handoff)
                        {
                            return Err(unavailable("the read quorum returned incompatible activation evidence"));
                        }
                        handoff = Some(proof.clone());
                    }
                    let Some(candidate) = &reply.certificate else { continue; };
                    if candidate.statement.scope != scope || !candidate.authentic() {
                        return Err(unavailable("the read quorum returned an invalid decision certificate"));
                    }
                    if let Some(current) = selected {
                        let old = current.statement.prefix.through;
                        let new = candidate.statement.prefix.through;
                        if old == new && current.statement != candidate.statement {
                            return Err(unavailable("the read quorum returned conflicting decisions"));
                        }
                        if old >= new { continue; }
                    }
                    selected = Some(candidate);
                }
                let Some(certificate) = selected else {
                    let inherited = observed.iter().map(|(_, reply)| reply.visible).max().expect("nonempty quorum");
                    if handoff.as_ref().is_some_and(|proof| proof.handoff.through != inherited) {
                        return Err(unavailable("the inherited cut differs from the attested activation"));
                    }
                    return Ok(confirmed(inherited, None, handoff));
                };
                let through = certificate.statement.prefix.through;
                let proof = observed.iter().filter_map(|(_, reply)| reply.stability.as_ref())
                    .find(|proof| proof.certificate.statement == certificate.statement && proof.authentic());
                let proof = match proof {
                    Some(proof) => proof.clone(),
                    None => ensemble.stabilize(certificate.clone()).await?.0,
                };
                if !observed.iter().any(|(_, reply)| reply.visible >= through) {
                    ensemble.ensure_replay(proof.clone()).await?;
                }
                proof.observe(ensemble.identity());
                return Ok(confirmed(through, Some(proof), handoff));
            }

            let selected = observed.iter().map(|(_, reply)| reply.decided).max().expect("nonempty quorum");
            let confirmed = || confirmed(selected, None, None);
            if observed.iter().any(|(_, reply)| reply.visible >= selected) {
                return Ok(confirmed());
            }

            let mut installed = Vec::with_capacity(quorum);
            let mut repair = FuturesUnordered::new();
            let install = |server| async move { (server, ensemble.commit(server, epoch, selected).await) };
            for (server, reply) in observed {
                if reply.decided >= selected { installed.push(server); }
                else { repair.push(install(server)); }
            }
            while installed.len() < quorum {
                if installed.len() + probes.len() + repair.len() < quorum {
                    return Err(unavailable("a quorum did not install the selected decision"));
                }
                tokio::select! {
                    Some((server, reply)) = probes.next(), if !probes.is_empty() => match reply {
                        Ok(reply) if reply.visible >= selected => return Ok(confirmed()),
                        Ok(reply) if reply.decided >= selected => installed.push(server),
                        Ok(_) => repair.push(install(server)),
                        Err(error @ Error::Deposed { .. }) => return Err(error),
                        Err(_) => (),
                    },
                    Some((server, reply)) = repair.next(), if !repair.is_empty() => match reply {
                        Ok(Ack::Accepted(ack)) if ack.commit_lsn >= selected => installed.push(server),
                        Ok(Ack::Refused(refusal)) if refusal.promised > epoch =>
                            return Err(Error::Deposed { epoch, promised: refusal.promised }),
                        _ => (),
                    },
                }
            }

            let mut exposure: FuturesUnordered<_> = installed.into_iter()
                .map(|server| ensemble.publish(server, epoch, selected)).collect();
            while let Some(reply) = exposure.next().await {
                match reply {
                    Ok(Ack::Accepted(ack)) if ack.commit_lsn >= selected => return Ok(confirmed()),
                    Ok(Ack::Refused(refusal)) if refusal.promised > epoch =>
                        return Err(Error::Deposed { epoch, promised: refusal.promised }),
                    _ => (),
                }
            }
            Err(unavailable("the selected decision could not be made visible for replay"))
        };
        tokio::select! {
            biased;
            _ = self.shared.cancellation.cancelled() => Err(Error::Closed("quorum log closed".into())),
            index = round => index,
        }
    }

    /// The stream's chain as this log reads it, oldest first, ending with the loglet it reads or appends to now.
    pub fn activation_handoff(&self) -> Option<&HandoffCertificate> {
        match &self.shared.role {
            Role::Writer(writer) => writer.handoff(),
            Role::Reader(_) => None,
        }
    }

    pub fn loglets(&self) -> Vec<Loglet> {
        let shared = &self.shared;
        shared.earlier.iter().map(|loglet| Loglet { servers: loglet.ensemble.config.servers.clone(), start_lsn: loglet.start, write_quorum: loglet.ensemble.config.write_quorum })
            .chain([Loglet { servers: shared.ensemble.config.servers.clone(), start_lsn: shared.start, write_quorum: shared.ensemble.config.write_quorum }])
            .collect()
    }

    /// For the stream's writer: succeeds once a write quorum has confirmed the writer's promised and synced epoch in a round that started after this call.
    /// A read served afterwards from what the writer had committed is linearizable, since no successor can have committed before the call began; this involves no clock.
    /// Concurrent callers share one round, so a burst costs at most two; a server reporting a higher promise deposes the writer, failing this and its appends with `Error::Deposed`.
    pub async fn confirm_leadership(&self) -> rtdb_types::Result<()> {
        self.shared.check_open()?;
        let Role::Writer(writer) = &self.shared.role else { return Err(Error::ReadOnlyLog(PathBuf::from(&self.shared.ensemble.config.stream)).into()) };
        tokio::select! {
            _ = self.shared.cancellation.cancelled() => Err(Error::Closed("shutdown".into()).into()),
            confirmed = writer.confirm_leadership() => confirmed.map_err(Into::into),
        }
    }
}

fn record(entry: crate::protocol::Entry) -> LogRecord {
    let timed_original = committed_timed_original(&entry);
    let mut record = LogRecord::new(LogMetadata { offset: LogOffset(entry.lsn), timestamp: Timestamp(entry.timestamp) }, entry.payload);
    record.timed_original = timed_original;
    record
}

fn committed_timed_original(entry: &crate::protocol::Entry) -> Option<rtdb_types::TimedJournalCutoff> {
    if !entry.valid_guard() { return None; }
    let certificate = entry.timed_origin.as_ref()?.clock_certificate_sha256.as_ref().try_into().ok()?;
    rtdb_types::TimedJournalCutoff::new(Timestamp(entry.guarded_before?), certificate).ok()
}

fn unavailable(stream: &str, message: impl Into<String>) -> Error { Error::Remote { key: stream.to_owned(), message: message.into() } }

impl Shared {
    fn check_open(&self) -> Result<()> {
        if self.cancellation.is_cancelled() { return Err(Error::Closed("shutdown".into())); }
        Ok(())
    }

    fn latest(&self) -> Result<i64> {
        self.check_open()?;
        match &self.role {
            Role::Writer(writer) => writer.latest().map(|offset| offset.0),
            Role::Reader(reader) => Ok(reader.latest.load(Ordering::Acquire)),
        }
    }

    async fn await_tip(&self, writer: &Writer, after: i64, wait: Duration) -> Result<i64> {
        let mut tip = writer.tip();
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let current = match &*tip.borrow_and_update() {
                Tip::Open(commit) => *commit,
                Tip::Deposed { promised } => return Err(Error::Deposed { epoch: writer.epoch(), promised: *promised }),
            };
            if current > after || wait.is_zero() { return Ok(current); }
            tokio::select! {
                _ = self.cancellation.cancelled() => return Err(Error::Closed("shutdown".into())),
                changed = tokio::time::timeout_at(deadline, tip.changed()) => match changed {
                    Ok(Ok(())) => (),
                    Ok(Err(_)) => return Err(Error::Closed("writer dropped".into())),
                    Err(_) => return Ok(current),
                },
            }
        }
    }

    /// Committed records from `from` and below `to`, waiting up to `wait` for the first; empty means `from` is past the committed tip.
    async fn read(&self, from: i64, to: i64, max_entries: u32, wait: Duration) -> Result<Vec<LogRecord>> {
        self.check_open()?;
        if from < self.start {
            let Some(loglet) = self.earlier.iter().rev().find(|loglet| loglet.start <= from) else {
                return Err(Error::UnavailableLogRange { requested: from, first_retained: self.earlier.first().map_or(self.start, |loglet| loglet.start) });
            };
            let records = self.read_committed(&loglet.ensemble, &loglet.reader, from, to.min(loglet.end), max_entries, Duration::ZERO).await?;
            if records.is_empty() && from < to { return Err(unavailable(&self.ensemble.config.stream, format!("no server of the loglet starting at {} holds committed lsn {from}", loglet.start))); }
            return Ok(records);
        }
        match &self.role {
            Role::Writer(writer) => {
                let tip = self.await_tip(writer, from - 1, wait).await?;
                let to = to.min(tip + 1);
                if to <= from { return Ok(Vec::new()); }
                if let Some(records) = writer.buffered(from, to, max_entries as usize, MAXIMUM_BATCH_BYTES as usize) { return Ok(records); }
                let mut failure = None;
                for server in writer.live() {
                    match self.ensemble.fetch(server, from, to, max_entries).await {
                        Ok(fetched) => {
                            check_retained(from, &fetched)?;
                            if fetched.entries.first().is_some_and(|entry| entry.lsn == from) { return Ok(fetched.entries.into_iter().map(record).collect()); }
                        }
                        Err(error) => failure = Some(error),
                    }
                }
                Err(failure.unwrap_or_else(|| unavailable(&self.ensemble.config.stream, format!("no live server holds committed lsn {from}"))))
            }
            Role::Reader(reader) => self.read_committed(&self.ensemble, reader, from, to, max_entries, wait).await,
        }
    }

    /// Committed records of `ensemble` from `from` and below `to`, from the preferred server or, failing that, the others in turn.
    async fn read_committed(&self, ensemble: &Ensemble, reader: &Reader, from: i64, to: i64, max_entries: u32, wait: Duration) -> Result<Vec<LogRecord>> {
        let servers = ensemble.len();
        let start = reader.preferred.load(Ordering::Relaxed);
        let mut failure = None;
        let mut reached = false;
        for attempt in 0..servers {
            let server = (start + attempt) % servers;
            let wait = if attempt == 0 { wait } else { Duration::ZERO };
            let read = tokio::select! {
                _ = self.cancellation.cancelled() => return Err(Error::Closed("shutdown".into())),
                read = ensemble.read(server, from, max_entries, wait) => read,
            };
            let entries = match read { Ok(entries) => entries, Err(error) => { failure = Some(error); continue } };
            reached = true;
            check_retained(from, &entries)?;
            let latest = reader.latest.fetch_max(entries.commit_lsn, Ordering::AcqRel).max(entries.commit_lsn);
            if entries.entries.is_empty() && entries.commit_lsn < latest && from <= latest { continue; }
            reader.preferred.store(server, Ordering::Relaxed);
            return Ok(entries.entries.into_iter().take_while(|entry| entry.lsn < to).map(record).collect());
        }
        if reached { Ok(Vec::new()) } else { Err(failure.unwrap_or_else(|| unavailable(&ensemble.config.stream, "no server reachable"))) }
    }

    /// The trim point across the chain: the current loglet's, unless it leaves lsns below its start to an earlier loglet, whose own trim point then counts.
    async fn chain_trim(&self, current_trim: i64) -> Result<i64> {
        if current_trim >= self.start || self.earlier.is_empty() { return Ok(current_trim); }
        for loglet in &self.earlier {
            let mut failure = None;
            let mut trim = None;
            for server in 0..loglet.ensemble.len() {
                match loglet.ensemble.read(server, loglet.end, 0, Duration::ZERO).await {
                    Ok(entries) => { trim = Some(entries.trim_lsn); break; }
                    Err(error) => failure = Some(error),
                }
            }
            let trim = trim.ok_or_else(|| failure.unwrap_or_else(|| unavailable(&loglet.ensemble.config.stream, "no server reachable")))?;
            if trim < loglet.end - 1 { return Ok(trim.max(loglet.start - 1)); }
        }
        Ok(self.start - 1)
    }

    /// The committed tip and the trim point, asked of a server.
    async fn bounds(&self) -> Result<(i64, i64)> {
        self.check_open()?;
        let tip = self.latest()?;
        let servers = match &self.role {
            Role::Writer(writer) => writer.live(),
            Role::Reader(reader) => { let start = reader.preferred.load(Ordering::Relaxed); (0..self.ensemble.len()).map(|attempt| (start + attempt) % self.ensemble.len()).collect() }
        };
        let mut failure = None;
        for server in servers {
            let probe = match &self.role {
                Role::Writer(_) => self.ensemble.fetch(server, tip + 1, tip + 1, 0).await,
                Role::Reader(_) => self.ensemble.read(server, tip + 1, 0, Duration::ZERO).await,
            };
            match probe {
                Ok(entries) => {
                    let tip = match &self.role {
                        Role::Writer(_) => tip,
                        Role::Reader(reader) => reader.latest.fetch_max(entries.commit_lsn, Ordering::AcqRel).max(entries.commit_lsn),
                    };
                    return Ok((tip, self.chain_trim(entries.trim_lsn).await?));
                }
                Err(error) => failure = Some(error),
            }
        }
        Err(failure.unwrap_or_else(|| unavailable(&self.ensemble.config.stream, "no server reachable")))
    }

    fn allocation_bound(&self) -> usize { self.ensemble.config.maximum_message_bytes.saturating_add(RECORD_OVERHEAD_BYTES) }
}

#[async_trait]
impl Log for QuorumLog {
    fn maximum_append_bytes(&self) -> Option<usize> {
        matches!(&self.shared.role, Role::Writer(_)).then_some(self.shared.ensemble.config.maximum_message_bytes)
    }
    fn maximum_guarded_append_bytes(&self) -> Option<usize> {
        self.maximum_append_bytes().filter(|_| self.shared.ensemble.supports_guarded())
    }
    fn maximum_timed_original_append_bytes(&self) -> Option<usize> {
        self.maximum_guarded_append_bytes()
    }

    async fn enqueue(&self, payload: Bytes, timestamp: Timestamp) -> Result<AppendReceipt> {
        self.enqueue_at(writer::AppendInput::External(payload), AppendTime::Ordinary(timestamp))
    }

    async fn enqueue_guarded(&self, payload: Bytes, guard: GuardedAppend<'_>) -> Result<AppendReceipt> {
        self.enqueue_at(writer::AppendInput::External(payload), AppendTime::Guarded(guard))
    }

    async fn enqueue_buffer(&self, buffer: &mut AppendBuffer, mode: AppendMode<'_>) -> Result<AppendReceipt> {
        let time = match mode {
            AppendMode::Ordinary(time) | AppendMode::Maintenance(time) => AppendTime::Ordinary(time),
            AppendMode::Guarded(guard) => AppendTime::Guarded(guard),
        };
        self.enqueue_at(writer::AppendInput::Buffer(buffer), time)
    }

    fn latest(&self) -> Result<LogOffset> { self.shared.latest().map(LogOffset) }

    async fn retained_floor(&self) -> Result<Option<LogOffset>> {
        let (_, trim) = self.shared.bounds().await?;
        let first = trim.checked_add(1).ok_or_else(|| Error::Closed("log positions exhausted".into()))?;
        Ok(Some(LogOffset(first)))
    }

    async fn recovery_tail(&self, after: LogOffset) -> Result<Option<Box<dyn LogTail>>> {
        self.tail(after).await.map(Some)
    }

    async fn tail(&self, after: LogOffset) -> Result<Box<dyn LogTail>> {
        let next = after.0.checked_add(1).ok_or_else(|| Error::Closed("log positions exhausted".into()))?;
        let (tip, trim) = self.shared.bounds().await?;
        if next <= trim || next > tip + 1 { return Err(Error::UnavailableLogRange { requested: next, first_retained: trim + 1 }); }
        Ok(Box::new(QuorumTail { shared: Arc::clone(&self.shared), after: after.0, buffered: VecDeque::new() }))
    }

    async fn range(&self, from: LogOffset, to: LogOffset) -> Result<Box<dyn LogRange>> {
        if to < from { return Err(Error::Task("log range end precedes its start".into())); }
        let (tip, trim) = self.shared.bounds().await?;
        if from.0 <= trim { return Err(Error::UnavailableLogRange { requested: from.0, first_retained: trim + 1 }); }
        Ok(Box::new(QuorumRange { shared: Arc::clone(&self.shared), next: from.0, end: to.0.min(tip + 1), buffered: VecDeque::new() }))
    }

    async fn read_range(&self, from: LogOffset, to: LogOffset) -> Result<Vec<LogRecord>> {
        if to < from { return Err(Error::Task("log range end precedes its start".into())); }
        let (tip, trim) = self.shared.bounds().await?;
        if from.0 <= trim || from.0 > tip + 1 { return Err(Error::UnavailableLogRange { requested: from.0, first_retained: trim + 1 }); }
        let end = to.0.min(tip + 1);
        let mut records = Vec::new();
        let mut next = from.0;
        while next < end {
            let batch = self.shared.read(next, end, MAXIMUM_BATCH_ENTRIES, Duration::ZERO).await?;
            let Some(last) = batch.last() else { return Err(Error::UnavailableLogRange { requested: next, first_retained: trim + 1 }) };
            next = last.metadata.offset.0 + 1;
            records.extend(batch);
        }
        Ok(records)
    }
}

struct QuorumRange { shared: Arc<Shared>, next: i64, end: i64, buffered: VecDeque<LogRecord> }

#[async_trait]
impl LogRange for QuorumRange {
    fn allocation_bound(&self) -> usize { self.shared.allocation_bound() }

    async fn next(&mut self, reservation: ReadReservation) -> Result<Option<LogRecord>> {
        if reservation.length() < self.allocation_bound() { return Err(Error::Task("log read reservation is too small".into())); }
        if self.next >= self.end { return Ok(None); }
        if self.buffered.is_empty() {
            self.buffered.extend(self.shared.read(self.next, self.end, MAXIMUM_BATCH_ENTRIES, Duration::ZERO).await?);
        }
        let record = self.buffered.pop_front().ok_or(Error::UnavailableLogRange { requested: self.next, first_retained: self.end })?;
        self.next = record.metadata.offset.0 + 1;
        record.retain(reservation).map(Some)
    }
}

/// Delivers records it has already fetched before fetching more, so `poll` and replay may be mixed.
struct QuorumTail { shared: Arc<Shared>, after: i64, buffered: VecDeque<LogRecord> }

impl QuorumTail {
    async fn fill(&mut self, timeout: Duration) -> Result<()> {
        if self.buffered.is_empty() {
            self.buffered.extend(self.shared.read(self.after + 1, i64::MAX, MAXIMUM_BATCH_ENTRIES, timeout).await?);
        }
        Ok(())
    }
}

fn replay_head(record: &LogRecord) -> ReplayHead {
    ReplayHead { metadata: record.metadata, payload_len: record.payload.len(), allocation_bound: record.payload.len().saturating_add(RECORD_OVERHEAD_BYTES) }
}

#[async_trait]
impl LogTail for QuorumTail {
    async fn poll(&mut self, timeout: Duration) -> Result<Vec<LogRecord>> {
        self.fill(timeout).await?;
        let records: Vec<LogRecord> = self.buffered.drain(..).collect();
        if let Some(last) = records.last() { self.after = last.metadata.offset.0; }
        Ok(records)
    }

    fn replay(&mut self) -> Option<&mut dyn LogReplayTail> { Some(self) }
}

#[async_trait]
impl LogReplayTail for QuorumTail {
    async fn poll_head(&mut self, timeout: Duration) -> Result<Option<ReplayHead>> {
        self.fill(timeout).await?;
        Ok(self.buffered.front().map(replay_head))
    }

    async fn read_head(&mut self, head: ReplayHead, reservation: ReadReservation) -> Result<LogRecord> {
        self.shared.check_open()?;
        let record = self.buffered.front().ok_or_else(|| Error::Task("log replay head was not prepared".into()))?;
        if replay_head(record) != head { return Err(Error::Task("log replay head does not match the next record".into())); }
        if reservation.length() < head.allocation_bound { return Err(Error::Task("log read reservation is too small".into())); }
        let record = self.buffered.pop_front().expect("checked above").retain(reservation)?;
        self.after = record.metadata.offset.0;
        Ok(record)
    }
}
