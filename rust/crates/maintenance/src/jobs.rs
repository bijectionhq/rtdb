//! The job protocol between a database's writer and a domain's workers.
//!
//! The writer plans a job against a root it published and sends it to a worker. The worker builds the job against
//! that root, read-only, writes its outputs under fresh object names, and answers with the job's `Publish`. The writer
//! decides that record and appends it through its own write pipeline; a worker never writes a log.
//!
//! - A job names its database id, the root it was planned at and its identity at that root, never its inputs:
//!   the worker plans the job again from the root, so a request cannot make it read what the root does not name.
//! - Building is idempotent. A job the root no longer offers is `NotOffered`, and the writer's decision on a stale
//!   result (`AlreadyApplied`, `InputNotLive`) is an outcome, not an error.
//! - A worker lost mid-job leaves outputs that no root reaches, and collection removes them.
//!
//! Each frame is a big-endian `u32` length and that many bytes of JSON. A connection carries any number of
//! request/reply pairs, one at a time.

use async_trait::async_trait;
use rtdb_format::{PublishRecord, schema::Schema};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

use crate::CompactionJob;
use rtdb_fold_persisted::derived::{ArtefactDefinition, ArtefactJob};
use rtdb_fold_core::erasure::{LedgerMark, LineageErasures};

/// The longest frame either side reads. A `Publish` names a few output descriptors.
pub const MAX_FRAME_BYTES: u32 = 16 << 20;

/// The published root a job was planned at.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobRoot {
    /// The log position the root covers: its object name.
    pub through: u64,
    pub digest: [u8; 32],
    /// The writer's compaction horizon when it planned the job, which the job drops superseded versions under.
    pub horizon: Timestamp,
    /// The writer's epoch, which tags every object the job uploads.
    pub epoch: u64,
    /// The version the root covers where it differs from `through`, as only a split stream's root can (SHARD-v1 §8):
    /// see [`JobRoot::frontier`]. A request without it, every request of a database of one stream, reads as `None`.
    #[serde(default)]
    pub frontier: Option<u64>,
}

impl JobRoot {
    /// The horizon a job planned at this root drops under; `None` while nothing is below the history floor.
    pub fn compaction_horizon(&self) -> Option<Timestamp> { (self.horizon > Timestamp::MIN).then_some(self.horizon) }

    /// The version the root covers, which the job's reads are exact at.
    pub fn frontier(&self) -> u64 { self.frontier.unwrap_or(self.through) }

    /// The job root of a root covering the version `frontier` at the log position `through`.
    pub fn covering(frontier: u64, through: u64, digest: [u8; 32], horizon: Timestamp, epoch: u64) -> Self {
        Self { through, digest, horizon, epoch, frontier: (frontier != through).then_some(frontier) }
    }
}

/// A job, by its identity at its root.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobKind {
    /// The compaction of `table` whose output trie is `output`.
    Compaction { table: TableRef, output: String },
    /// The derived artefact `id` (an `ArtefactId`, as it displays) at `version`, of kind `kind`, over the tries `tries` of `table`.
    Artefact { table: TableRef, kind: String, id: String, version: i64, tries: Vec<String> },
    /// One publication of the pass a kind's builder makes over the whole database beside its per-trie jobs, such as
    /// search's sealing of its logical runs.
    Pass { kind: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobRequest {
    pub database_id: [u8; 16],
    pub root: JobRoot,
    pub job: JobKind,
    /// The erase ledgers of the database's lineage chain as the writer read them when it planned the job: the worker
    /// drops every version their erases name, and the writer refuses the result once any of them holds a newer entry.
    pub ledger: LedgerMark,
}

impl JobRequest {
    /// The request for `job`, planned at `root` of the database `database id`.
    pub fn compaction(database_id: [u8; 16], root: JobRoot, ledger: LedgerMark, job: &CompactionJob) -> Self {
        Self { database_id, root, ledger, job: JobKind::Compaction { table: job.table.clone(), output: job.output.to_string() } }
    }

    pub fn artefact(database_id: [u8; 16], root: JobRoot, ledger: LedgerMark, job: &ArtefactJob) -> Self {
        let ArtefactDefinition { table, kind, id, version, .. } = &job.definition;
        Self { database_id, root, ledger, job: JobKind::Artefact {
            table: table.clone(), kind: kind.clone(), id: id.to_string(), version: *version,
            tries: job.tries().iter().map(ToString::to_string).collect(),
        } }
    }

    /// What a dispatcher ranks workers by: one table's jobs, or one kind's pass, go to the same worker while it lives.
    pub fn affinity(&self) -> Vec<u8> {
        let mut key = self.database_id.to_vec();
        match &self.job {
            JobKind::Compaction { table, .. } | JobKind::Artefact { table, .. } => {
                key.extend_from_slice(table.schema.as_bytes());
                key.push(0);
                key.extend_from_slice(table.table.as_bytes());
            }
            JobKind::Pass { kind } => {
                key.push(1);
                key.extend_from_slice(kind.as_bytes());
            }
        }
        key
    }
}

impl JobKind {
    /// Whether `job` is the artefact this names.
    pub fn names_artefact(&self, job: &ArtefactJob) -> bool {
        matches!(self, Self::Artefact { table, kind, id, version, tries }
            if *table == job.definition.table && *kind == job.definition.kind && *id == job.definition.id.to_string()
                && *version == job.definition.version
                && job.tries().iter().map(ToString::to_string).eq(tries.iter().cloned()))
    }
}

/// A worker's answer to one request.
#[derive(Debug)]
pub enum JobReply {
    /// The job's `Publish`, its outputs already stored, for the writer to decide.
    Built(PublishRecord),
    /// The root no longer offers the job, or no longer exists: the writer plans again at its current root.
    NotOffered,
}

#[derive(Serialize, Deserialize)]
enum WireReply {
    Built(Vec<u8>),
    NotOffered,
    Failed(Anomaly),
}

/// What a worker builds, against the root a request names.
#[async_trait]
pub trait JobBuilder: Send + Sync {
    /// Builds `request`; `None` when its root does not offer the job.
    async fn build(&self, request: &JobRequest, cancellation: &CancellationToken) -> Result<Option<PublishRecord>>;
}

/// The compaction `output` of `table` among the jobs `catalog` offers under `horizon`.
pub async fn offered_compaction(
    catalog: &rtdb_fold_persisted::catalog::BoundedCatalog, mask: Option<std::sync::Arc<LineageErasures>>, table: &TableRef, output: &str,
    horizon: Option<Timestamp>,
) -> Result<Option<CompactionJob>> {
    Ok(crate::available_jobs_erasing(catalog, mask, horizon).await?.into_iter()
        .find(|job| &job.table == table && job.output.to_string() == output))
}

/// Serves one worker connection until its peer closes it or `cancellation`.
pub async fn serve_connection<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S, builder: &dyn JobBuilder, cancellation: &CancellationToken,
) -> Result<()> {
    loop {
        let request = tokio::select! {
            () = cancellation.cancelled() => return Ok(()),
            frame = read_frame(stream) => match frame? {
                Some(bytes) => serde_json::from_slice::<JobRequest>(&bytes).map_err(malformed)?,
                None => return Ok(()),
            },
        };
        let reply = match builder.build(&request, cancellation).await {
            Ok(Some(record)) => WireReply::Built(
                rtdb_fold_persisted::sections::CatalogPublish(record.planned_under(&request.ledger.0)?).encode()?,
            ),
            Ok(None) => WireReply::NotOffered,
            Err(error) => WireReply::Failed(error),
        };
        write_frame(stream, &serde_json::to_vec(&reply).map_err(malformed)?).await?;
    }
}

/// Sends `request` on a worker connection and reads its reply.
pub async fn request_job<S: AsyncRead + AsyncWrite + Unpin>(stream: &mut S, request: &JobRequest) -> Result<JobReply> {
    write_frame(stream, &serde_json::to_vec(request).map_err(malformed)?).await?;
    let bytes = read_frame(stream).await?.ok_or_else(|| lost("The worker closed the connection before replying"))?;
    match serde_json::from_slice::<WireReply>(&bytes).map_err(malformed)? {
        WireReply::Built(bytes) => {
            let record = rtdb_fold_persisted::sections::CatalogPublish::try_decode(&bytes)
                .map_err(|_| malformed("A job reply holds a record other than a Publish"))?.0;
            Ok(JobReply::Built(record))
        }
        WireReply::NotOffered => Ok(JobReply::NotOffered),
        WireReply::Failed(error) => Err(error),
    }
}

async fn read_frame<S: AsyncRead + Unpin>(stream: &mut S) -> Result<Option<Vec<u8>>> {
    let mut length = [0; 4];
    match stream.read_exact(&mut length).await {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(error) => return Err(lost(error)),
    }
    let length = u32::from_be_bytes(length);
    if length > MAX_FRAME_BYTES { return Err(malformed(format!("A job frame of {length} bytes exceeds {MAX_FRAME_BYTES}"))); }
    let mut bytes = vec![0; length as usize];
    stream.read_exact(&mut bytes).await.map_err(lost)?;
    Ok(Some(bytes))
}

async fn write_frame<S: AsyncWrite + Unpin>(stream: &mut S, bytes: &[u8]) -> Result<()> {
    let length = u32::try_from(bytes.len()).ok().filter(|length| *length <= MAX_FRAME_BYTES)
        .ok_or_else(|| malformed("A job frame exceeds the frame limit"))?;
    stream.write_all(&length.to_be_bytes()).await.map_err(lost)?;
    stream.write_all(bytes).await.map_err(lost)?;
    stream.flush().await.map_err(lost)
}

fn malformed(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect("rtdb.jobs/malformed", message.to_string())
}

fn lost(message: impl std::fmt::Display) -> Anomaly {
    Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.jobs/connection-lost", message.to_string())
}

#[cfg(test)]
mod integration_tests;

#[cfg(test)]
mod tests {
use std::sync::Mutex;

    use super::*;

    struct Scripted(Mutex<Vec<Result<Option<PublishRecord>>>>, Mutex<Vec<JobRequest>>);
    #[async_trait]
    impl JobBuilder for Scripted {
        async fn build(&self, request: &JobRequest, _: &CancellationToken) -> Result<Option<PublishRecord>> {
            self.1.lock().unwrap().push(request.clone());
            self.0.lock().unwrap().remove(0)
        }
    }

    #[test]
    fn a_job_root_of_one_stream_names_no_frontier_and_a_split_stream_s_carries_it() {
        let aligned = JobRoot::covering(9, 9, [2; 32], Timestamp::MIN, 1);
        assert_eq!((aligned.frontier, aligned.frontier()), (None, 9));
        let mut legacy = serde_json::to_value(aligned).unwrap();
        legacy.as_object_mut().unwrap().remove("frontier");
        assert_eq!(serde_json::from_value::<JobRoot>(legacy).unwrap(), aligned, "a request without a frontier reads as one stream's");
        let split = JobRoot::covering(40, 9, [2; 32], Timestamp::MIN, 1);
        assert_eq!((split.through, split.frontier()), (9, 40));
        assert_eq!(serde_json::from_slice::<JobRoot>(&serde_json::to_vec(&split).unwrap()).unwrap(), split);
    }

    fn request(output: &str) -> JobRequest {
        JobRequest {
            database_id: [1; 16], root: JobRoot::covering(9, 9, [2; 32], Timestamp::MIN, 1),
            ledger: LedgerMark::empty(), job: JobKind::Compaction { table: TableRef::new("public", "docs"), output: output.into() },
        }
    }

    #[tokio::test]
    async fn a_connection_carries_each_request_to_the_builder_and_each_outcome_back() {
        let record = rtdb_format::derived_publication(1, rtdb_value::coord::Version(9), Vec::new()).unwrap();
        let builder = Scripted(
            Mutex::new(vec![Ok(Some(record.clone())), Ok(None), Err(Anomaly::incorrect("rtdb/test", "refused"))]),
            Mutex::default(),
        );
        let (mut db_writer, mut worker) = tokio::io::duplex(1 << 16);
        let cancellation = CancellationToken::new();
        let served = async {
            serve_connection(&mut worker, &builder, &cancellation).await.unwrap();
        };
        let asked = async {
            let JobReply::Built(built) = request_job(&mut db_writer, &request("a")).await.unwrap() else { panic!("built") };
            assert_eq!(built, record);
            assert!(matches!(request_job(&mut db_writer, &request("b")).await.unwrap(), JobReply::NotOffered));
            assert_eq!(request_job(&mut db_writer, &request("c")).await.unwrap_err().code, "rtdb/test");
            drop(db_writer);
        };
        tokio::join!(served, asked);
        let seen = builder.1.lock().unwrap().iter().map(|request| request.job.clone()).collect::<Vec<_>>();
        assert_eq!(seen, ["a", "b", "c"].map(|output| request(output).job));
    }

    #[tokio::test]
    async fn an_oversized_frame_is_refused_before_it_is_read() {
        let (mut db_writer, mut worker) = tokio::io::duplex(64);
        db_writer.write_all(&(MAX_FRAME_BYTES + 1).to_be_bytes()).await.unwrap();
        let builder = Scripted(Mutex::default(), Mutex::default());
        let refused = serve_connection(&mut worker, &builder, &CancellationToken::new()).await.unwrap_err();
        assert_eq!(refused.code, "rtdb.jobs/malformed");
    }
}
