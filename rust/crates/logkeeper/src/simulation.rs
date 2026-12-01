use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_storage::log::{Log, LogOffset};
use rtdb_types::Timestamp;
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::protocol::RequestBody;
use crate::server::SimulatedMember;
use crate::{
    JournalEndpoint, LocalListener, PreparedJournal, QuorumLog, ServerOptions, StreamConfig,
    open_reader, open_writer,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Fault {
    CommitRequest,
    CommitReply,
    ActivationRequest,
    ActivationReply,
}

impl Fault {
    const ALL: [Self; 4] = [
        Self::CommitRequest,
        Self::CommitReply,
        Self::ActivationRequest,
        Self::ActivationReply,
    ];

    fn refuses_at(self) -> &'static str {
        match self {
            Self::CommitRequest | Self::CommitReply => "confirmed commit on",
            Self::ActivationRequest | Self::ActivationReply => "activated",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Replica {
    First,
    Second,
    Third,
}

impl Replica {
    const ALL: [Self; 3] = [Self::First, Self::Second, Self::Third];

    fn index(self) -> usize {
        self as usize
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scenario {
    pub seed: u64,
    pub fault: Fault,
    pub available_replica: Replica,
    pub torn_journal: Option<Replica>,
    pub lagging_replica: Option<Replica>,
}

impl Scenario {
    pub fn from_seed(seed: u64) -> Self {
        let value = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        let value = value ^ (value >> 31);
        Self {
            seed,
            fault: Fault::ALL[(value & 3) as usize],
            available_replica: Replica::ALL[((value >> 2) % 3) as usize],
            torn_journal: if value & 8 == 0 {
                None
            } else {
                Some(Replica::ALL[((value >> 4) % 3) as usize])
            },
            lagging_replica: if value & 64 == 0 {
                None
            } else {
                Some(Replica::ALL[((value >> 7) % 3) as usize])
            },
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Observation {
    OpenedOriginal,
    OriginalWriteDurable,
    ReopenedTornJournal(Replica),
    SuccessorRefused(Fault),
    ReplicaPartitioned(Replica),
    OpenedSuccessor,
    OldWriterFenced,
    SuccessorWriteDurable,
    LagObserved(Replica),
    ReplicaCaughtUp(Replica),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SimulationFailure {
    pub check: String,
    pub message: String,
}

impl std::fmt::Display for SimulationFailure {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(out, "{}: {}", self.check, self.message)
    }
}

impl std::error::Error for SimulationFailure {}

pub(crate) struct Faults {
    drop_original_commit: AtomicBool,
    gate: Mutex<Option<Fault>>,
    blocked: AtomicUsize,
    tear: AtomicBool,
    partitioned: AtomicBool,
}

impl Faults {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            drop_original_commit: false.into(),
            gate: Mutex::new(None),
            blocked: 0.into(),
            tear: false.into(),
            partitioned: false.into(),
        })
    }

    fn set_gate(&self, gate: Option<Fault>) {
        *self.gate.lock() = gate;
    }

    fn matches_gate(&self, request: &RequestBody, commit: Fault, activation: Fault) -> bool {
        let expected = match request {
            RequestBody::Commit(body) if body.epoch >= 2 => commit,
            RequestBody::ActivateLoglet(body) if body.epoch >= 2 => activation,
            _ => return false,
        };
        *self.gate.lock() == Some(expected)
    }

    pub(crate) fn drops_request(&self, request: &RequestBody) -> bool {
        if self.partitioned.load(Ordering::Relaxed) && !matches!(request, RequestBody::Identify(_))
        {
            return true;
        }
        if matches!(request, RequestBody::Commit(body) if body.epoch == 1) {
            return self.drop_original_commit.load(Ordering::Relaxed);
        }
        let blocked = self.matches_gate(request, Fault::CommitRequest, Fault::ActivationRequest);
        if blocked {
            self.blocked.fetch_add(1, Ordering::Relaxed);
        }
        blocked
    }

    pub(crate) fn drops_reply(&self, request: &RequestBody) -> bool {
        self.matches_gate(request, Fault::CommitReply, Fault::ActivationReply)
    }

    pub(crate) fn reply_dropped(&self) {
        self.blocked.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn tear_append(&self) -> bool {
        self.tear.swap(false, Ordering::Relaxed)
    }
}

struct JournalRun {
    stop: CancellationToken,
    task: JoinHandle<rtdb_types::Result<()>>,
}

impl JournalRun {
    async fn stop(self) -> rtdb_types::Result<()> {
        self.stop.cancel();
        self.task.await.map_err(|error| {
            rtdb_types::Anomaly::fault("rtdb.logkeeper/simulation-task", error.to_string())
        })?
    }
}

struct JournalReplica {
    data: PathBuf,
    endpoint: JournalEndpoint,
    faults: Arc<Faults>,
}

impl JournalReplica {
    fn new(root: &Path, run_id: usize, replica: Replica) -> Self {
        let index = replica.index();
        Self {
            data: root.join(index.to_string()),
            endpoint: JournalEndpoint::Member {
                address: format!("local://simulation-{run_id}-{index}"),
                journal: format!("00000000-0000-0000-0000-{:012x}", index + 1),
            },
            faults: Faults::new(),
        }
    }

    fn start(&self, reopen: bool) -> Result<JournalRun, SimulationFailure> {
        let identity = self
            .endpoint
            .journal()
            .expect("simulations use named journal members")
            .to_owned();
        let member = if reopen {
            SimulatedMember::Reopen(identity)
        } else {
            SimulatedMember::Open(identity)
        };
        let options = ServerOptions {
            data_dir: self.data.clone(),
            fsync: true,
            cache_bytes: 0,
        };
        let prepared = checked(
            "open_journal",
            PreparedJournal::simulated(options, member, self.faults.clone()),
        )?;
        let listener = checked("bind_journal", LocalListener::bind(self.endpoint.address()))?;
        let stop = CancellationToken::new();
        let task = tokio::spawn(prepared.serve_local(listener, stop.clone()));
        Ok(JournalRun { stop, task })
    }
}

fn failure(check: &str, message: impl Into<String>) -> SimulationFailure {
    SimulationFailure {
        check: check.to_owned(),
        message: message.into(),
    }
}

fn checked<T>(
    check: &str,
    result: Result<T, impl std::fmt::Display>,
) -> Result<T, SimulationFailure> {
    result.map_err(|error| failure(check, error.to_string()))
}

async fn append(
    log: &QuorumLog,
    bytes: Bytes,
    timestamp: i64,
    phase: &str,
) -> Result<LogOffset, SimulationFailure> {
    let receipt = checked(phase, log.enqueue(bytes, Timestamp(timestamp)).await)?;
    Ok(checked(phase, receipt.durable().await)?.offset)
}

fn configure(servers: Vec<JournalEndpoint>, write_quorum: usize) -> StreamConfig {
    StreamConfig {
        servers,
        stream: "simulation".to_owned(),
        write_quorum,
        maximum_message_bytes: 4096,
    }
}

async fn run(
    scenario: &Scenario,
    directory: &Path,
    trace: &mut Vec<Observation>,
    id: usize,
) -> Result<(), SimulationFailure> {
    let replicas = Replica::ALL.map(|index| JournalReplica::new(directory, id, index));
    let mut tasks = Vec::new();
    for replica in &replicas {
        tasks.push(Some(replica.start(false)?));
    }
    let servers: Vec<_> = replicas
        .iter()
        .map(|replica| replica.endpoint.clone())
        .collect();
    let config = configure(servers, 2);
    let stop = CancellationToken::new();
    let old = checked(
        "open_original",
        open_writer(config.clone(), 1, stop.clone()).await,
    )?;
    trace.push(Observation::OpenedOriginal);

    for replica in &replicas {
        replica
            .faults
            .drop_original_commit
            .store(true, Ordering::Relaxed);
    }
    if let Some(torn) = scenario.torn_journal {
        replicas[torn.index()]
            .faults
            .tear
            .store(true, Ordering::Relaxed);
    }
    let first = Bytes::copy_from_slice(&scenario.seed.to_le_bytes());
    if append(&old, first.clone(), 1, "append_original").await? != LogOffset(0) {
        return Err(failure(
            "original_lsn",
            "the first write did not occupy position zero",
        ));
    }
    trace.push(Observation::OriginalWriteDurable);

    if let Some(torn) = scenario.torn_journal {
        let index = torn.index();
        let task = tasks[index].take().expect("the journal is running");
        let result = checked("join_torn_journal", task.task.await)?;
        if !result.is_err_and(|error| error.to_string().contains("simulated power loss")) {
            return Err(failure(
                "torn_journal",
                "the selected journal did not fail during its append",
            ));
        }
        tasks[index] = Some(replicas[index].start(true)?);
        trace.push(Observation::ReopenedTornJournal(torn));
    }

    for replica in Replica::ALL
        .into_iter()
        .filter(|&replica| replica != scenario.available_replica)
    {
        replicas[replica.index()]
            .faults
            .set_gate(Some(scenario.fault));
    }
    let reopened = open_writer(config.clone(), 2, stop.clone()).await;
    let expected = scenario.fault.refuses_at();
    if !reopened.is_err_and(|error| {
        error
            .message
            .is_some_and(|message| message.contains(expected))
    }) {
        return Err(failure(
            "recovery_quorum",
            format!("expected a refusal for missing {expected}"),
        ));
    }
    if replicas
        .iter()
        .filter(|replica| replica.faults.blocked.load(Ordering::Relaxed) > 0)
        .count()
        != 2
    {
        return Err(failure(
            "unreached_fault",
            "the recovery did not reach both scheduled request drops",
        ));
    }
    trace.push(Observation::SuccessorRefused(scenario.fault));

    for replica in &replicas {
        replica.faults.set_gate(None);
    }
    if let Some(lagging) = scenario.lagging_replica {
        replicas[lagging.index()]
            .faults
            .partitioned
            .store(true, Ordering::Relaxed);
        trace.push(Observation::ReplicaPartitioned(lagging));
    }
    let successor = checked(
        "recovery_progress",
        tokio::time::timeout(
            Duration::from_secs(30),
            open_writer(config, 3, stop.clone()),
        )
        .await,
    )?;
    let successor = checked("open_successor", successor)?;
    trace.push(Observation::OpenedSuccessor);
    let stale = match old
        .enqueue(Bytes::from_static(b"stale"), Timestamp(2))
        .await
    {
        Ok(receipt) => receipt.durable().await,
        Err(error) => Err(error),
    };
    if !matches!(stale, Err(rtdb_storage::Error::Deposed { epoch: 1, promised }) if promised > 1) {
        return Err(failure(
            "epoch_fence",
            "the earlier writer did not observe the higher epoch fence",
        ));
    }
    trace.push(Observation::OldWriterFenced);
    let second = Bytes::copy_from_slice(&(!scenario.seed).to_le_bytes());
    if append(&successor, second.clone(), 2, "append_successor").await? != LogOffset(1) {
        return Err(failure(
            "recovered_lsn",
            "the successor did not append directly after the durable write",
        ));
    }
    trace.push(Observation::SuccessorWriteDurable);

    let mut expected = vec![
        (LogOffset(0), Timestamp(1), first),
        (LogOffset(1), Timestamp(2), second),
    ];
    if let Some(lagging) = scenario.lagging_replica {
        let replica = &replicas[lagging.index()];
        replica.faults.partitioned.store(false, Ordering::Relaxed);
        let config = configure(vec![replica.endpoint.clone()], 1);
        let reader = checked(
            "open_lagging_reader",
            open_reader(config, stop.clone()).await,
        )?;
        let records = checked(
            "read_lagging_replica",
            reader.read_range(LogOffset(0), LogOffset(2)).await,
        )?;
        if records.len() >= expected.len() {
            return Err(failure(
                "unreached_partition",
                "the partitioned replica did not miss the successor's write",
            ));
        }
        trace.push(Observation::LagObserved(lagging));

        // A dropped request may still be awaiting its timeout before repair can be retried.
        tokio::time::sleep(crate::client::CALL_TIMEOUT + Duration::from_secs(1)).await;
        let third = Bytes::copy_from_slice(&scenario.seed.rotate_left(17).to_le_bytes());
        let offset = append(&successor, third.clone(), 3, "append_repair_trigger").await?;
        if offset != LogOffset(2) {
            return Err(failure(
                "repair_lsn",
                "the repair trigger did not occupy position two",
            ));
        }
        expected.push((offset, Timestamp(3), third));
    }

    for replica in Replica::ALL {
        let config = configure(vec![replicas[replica.index()].endpoint.clone()], 1);
        let reader = checked(
            "open_replica_reader",
            open_reader(config, stop.clone()).await,
        )?;
        checked(
            "replica_progress",
            tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    if let Ok(records) = reader
                        .read_range(LogOffset(0), LogOffset(expected.len() as i64 + 1))
                        .await
                        && records.len() >= expected.len()
                    {
                        if records
                            .iter()
                            .map(|record| {
                                (
                                    record.metadata.offset,
                                    record.metadata.timestamp,
                                    &record.payload,
                                )
                            })
                            .eq(expected
                                .iter()
                                .map(|(offset, time, payload)| (*offset, *time, payload)))
                        {
                            break Ok(());
                        }
                        break Err(failure(
                            "committed_history",
                            format!("replica {replica:?} returned different rows"),
                        ));
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await,
        )??;
        trace.push(Observation::ReplicaCaughtUp(replica));
    }

    stop.cancel();
    for task in tasks.into_iter().flatten() {
        checked("stop_journal", task.stop().await)?;
    }
    Ok(())
}

pub fn simulate(
    scenario: &Scenario,
    trace: &mut Vec<Observation>,
) -> Result<(), SimulationFailure> {
    static NEXT_RUN: AtomicUsize = AtomicUsize::new(0);
    let id = NEXT_RUN.fetch_add(1, Ordering::Relaxed);
    let directory = checked("create_journals", tempfile::tempdir())?;
    let runtime = checked(
        "start_runtime",
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build(),
    )?;
    let outcome = runtime.block_on(async {
        checked(
            "scenario_deadline",
            tokio::time::timeout(
                Duration::from_secs(90),
                run(scenario, directory.path(), trace, id),
            )
            .await,
        )?
    });
    drop(runtime);
    #[cfg(test)]
    assert!(!crate::client::has_live_connection(&format!(
        "local://simulation-{id}-"
    )));
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_gates_and_torn_journal_replay_are_repeatable() {
        for seed in 0..12 {
            let scenario = Scenario::from_seed(seed);
            let mut first = Vec::new();
            let mut second = Vec::new();
            simulate(&scenario, &mut first).unwrap_or_else(|error| panic!("{scenario:?}: {error}"));
            simulate(&scenario, &mut second)
                .unwrap_or_else(|error| panic!("{scenario:?}: {error}"));
            assert_eq!(first, second, "{scenario:?}");
            assert!(first.contains(&Observation::SuccessorRefused(scenario.fault)));
            assert!(first.contains(&Observation::OldWriterFenced));
            assert_eq!(
                first.last(),
                Some(&Observation::ReplicaCaughtUp(Replica::Third))
            );
        }
    }
}
