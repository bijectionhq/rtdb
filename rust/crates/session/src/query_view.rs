use std::{collections::BTreeSet, sync::Arc};

use async_trait::async_trait;
use rtdb_value::coord::TimedCut as Cut;
use rtdb_fold_persisted::custody_release::CustodyGroupId;
use rtdb_cell::database_handle::read_capture::{CapturedHead, DatabaseRead, EngineParts};
use rtdb_cell::database_handle::read_files::DatabaseFiles;
use rtdb_cell::database_handle::sharded_read::ShardCuts;
use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::{meta::ShardPlacement, read::Read};
use rtdb_query::{DatabaseSnapshot, QueryContext};
use rtdb_fold_persisted::read::partition_share::PartitionShare;
use {rtdb_value::{instant_text::Instant, error::Result, id::TableRef, timestamp::Timestamp, coord::Cut as Basis}, rtdb_keys::claims::Claim};

use crate::{feeds::CustodyContributors, custody::CustodyScan, HeldQueryRead, ScopedLabels};

/// The head a session capture reads against and the cut it selected there: each of its statements makes its own tables
/// resident against the head.
pub struct QueryHead {
    pub head: CapturedHead,
    pub cut: Cut,
    pub custody_groups: BTreeSet<CustodyGroupId>,
    /// Set where the head holds custody groups: a context reading `head` installs it to open the sealed rows.
    pub custody_scan: Option<CustodyScan>,
    pub key_generation: Option<u64>,
    /// Set on a capture of a database written across shards (SHARD-v1 §4): every shard's cut at the read's version,
    /// `head` being the primary part's and `cut` the read's own. `None` at one shard, which reads `head` alone.
    pub shards: Option<Arc<ShardCuts>>,
}

impl QueryHead {
    /// The read at the capture's cut with no table resident: `head`'s at one shard, every shard's part across shards.
    pub async fn unloaded(&self) -> Result<DatabaseRead> {
        match &self.shards {
            Some(cuts) => cuts.read(&[]).await,
            None => self.head.read(self.cut, &[]).await,
        }
    }
}

pub struct QueryView {
    /// The read law's filtered read: no serving path builds a view any other way.
    pub snapshot: DatabaseRead,
    pub cut: Cut,
    pub claim: Option<Claim>,
    pub custody_groups: BTreeSet<CustodyGroupId>,
    pub custody_contributors: Option<CustodyContributors>,
    pub scoped_source_basis: Option<Basis>,
    /// Set on a label-scoped read: the query context drops what the scope cannot read as it scans.
    pub label_filter: Option<ScopedLabels>,
    /// Set where the cut may hold custody-sealed rows: the query context opens them as it scans.
    pub custody_scan: Option<CustodyScan>,
    pub key_generation: Option<u64>,
}

#[async_trait]
impl HeldQueryRead for QueryHead {
    fn cut(&self) -> Cut { self.cut }

    async fn resident(&self, tables: &[TableRef]) -> Result<DatabaseRead> {
        self.head.resident(self.cut, tables).await
    }

    async fn shard_partitions(&self, tables: &[TableRef]) -> Result<Option<rtdb_query::StatementPartitions>> {
        let Some(cuts) = &self.shards else { return Ok(None) };
        Ok(Some(rtdb_query::StatementPartitions::from(engine_reads(cuts.resident(tables).await?))))
    }
}

/// The engine's partitions of `read` in [`engine_snapshot`]'s order: one at one shard, one per share across shards, so a
/// statement's residency replaces each partition of a snapshot that read built and keeps its share.
pub(crate) fn engine_reads(read: DatabaseRead) -> Vec<Read> {
    match read.into_engine_parts() {
        EngineParts::Whole(read) => vec![read],
        EngineParts::Shards { placement, reads } =>
            shared_parts(&placement, reads).into_iter().map(|(read, _)| read).collect(),
    }
}


/// The files a captured query can read, including a replacement store mounted for one exact read.
#[derive(Clone)]
pub struct QueryFiles(DatabaseFiles);

impl From<DatabaseFiles> for QueryFiles {
    fn from(storage: DatabaseFiles) -> Self {
        Self(storage)
    }
}

impl QueryFiles {
    pub(crate) fn storage(&self) -> &DatabaseFiles {
        &self.0
    }

    pub fn snapshot(&self, read: DatabaseRead) -> DatabaseSnapshot {
        engine_snapshot(read, &self.0)
    }

    pub fn replace_snapshot(
        context: Arc<QueryContext>, read: DatabaseRead, files: Option<Self>, system_time: Timestamp, current_time: Instant,
    ) -> Result<Arc<QueryContext>> {
        let storage = files.map(|files| Arc::clone(files.0.engine_files()));
        match read.into_engine_parts() {
            EngineParts::Whole(read) => context.with_wire_snapshot_store(read, storage, system_time, current_time),
            EngineParts::Shards { placement, reads } =>
                context.with_wire_snapshot_parts(shared_parts(&placement, reads), storage, system_time, current_time),
        }
    }
}

/// The engine's snapshot of `read`: today's one partition at one shard, and across shards (SHARD-v1 §4) each shard's
/// part serving the rows that shard owns, so no row is read twice where a split left one file in two catalogs.
pub fn engine_snapshot(read: DatabaseRead, storage: &DatabaseFiles) -> DatabaseSnapshot {
    let files = Arc::clone(storage.engine_files());
    match read.into_engine_parts() {
        EngineParts::Whole(read) => DatabaseSnapshot::from_read(read, files, rtdb_query::open_source),
        EngineParts::Shards { placement, reads } =>
            DatabaseSnapshot::sharded(shared_parts(&placement, reads), files, rtdb_query::open_source),
    }
}

/// Each shard's read with the rows it serves by `placement`: one partition per share, home's being a range per gap
/// between the other shards' ranges beside its own home tables.
fn shared_parts(placement: &ShardPlacement, reads: Vec<(ShardId, Read)>) -> Vec<(Read, PartitionShare)> {
    reads.into_iter().flat_map(|(shard, read)| {
        PartitionShare::shares_of(shard, placement).into_iter().map(move |share| (read.clone(), share))
    }).collect()
}
