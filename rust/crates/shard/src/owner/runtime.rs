//! The shard runtime of a database whose node is configured with more than one shard (SHARD-v1 §0, §3, SHARD-v2 §2):
//! [`WriterCore::shard_runtime`] hands the seated writer's log to [`Home`], which appends home's own stream to it from
//! then on; every other shard writes its own database. A database of one shard (`WriterOptions::shards` = 1, the
//! default) builds none and runs today's writer.

use std::{num::NonZeroU32, sync::Arc};

use rtdb_fold_persisted::catalog::UnpublishedBudget;
use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::transact::TransactState;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::{Anomaly, Result}, coord::Version, timestamp::Timestamp};

use rtdb_writer::{Role, WriterCore};
use crate::multi::own::own_db::OwnDbCore as _;
use crate::{ClaimOpener, FamilyClosure, Home, HomeLog, HomeResume, SHARD_UNSUPPORTED, SegmentHomeLog, ShardPort, ShardWriter, ShardWriterParts, TokenClaims};

/// Home over the database's seated log, home's own shard writer, and what every other shard's writer is built from.
pub struct ShardRuntime {
    pub home: Arc<Home>,
    pub log: Arc<SegmentHomeLog>,
    /// Shard 0's writer: home's own places, its rows and every operation only home runs.
    pub home_writer: ShardWriter,
    factory: ShardFactory,
}

/// What the writers of the shards other than home are built from: home's port, the buffer pool and the clock they
/// share, and the configured number of shards.
pub(crate) struct ShardFactory {
    home: Arc<Home>,
    shards: NonZeroU32,
    buffers: Arc<BufferPool>,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    /// Opens every shard writer's claims with the database's token authority.
    claims: Arc<dyn ClaimOpener>,
    /// Every shard writer's read of the database's fork family closure.
    family: Arc<FamilyClosure>,
    /// `domainStorage.legalErasureBound`, which every shard writer's decisions stamp an erase's deadline with.
    legal_erasure_bound: std::time::Duration,
}

impl ShardRuntime {
    /// The number of shards the database is configured with, home included.
    pub fn shards(&self) -> NonZeroU32 { self.factory.shards }

    /// What the writer of `shard` under `epoch` is built from, over `durable` (its state at its newest root) and its own
    /// `unpublished` budget. A shard number at or above the configured count is refused.
    pub fn writer_parts(
        &self, shard: ShardId, epoch: u64, durable: TransactState, unpublished: Arc<UnpublishedBudget>, globals_through: Version,
    ) -> Result<ShardWriterParts> {
        self.factory.writer_parts(shard, epoch, durable, unpublished, globals_through)
    }

    /// The runtime taken apart: home, its log, home's writer, and what the other shards' writers are built from.
    pub(crate) fn into_parts(self) -> (Arc<Home>, Arc<SegmentHomeLog>, ShardWriter, ShardFactory) {
        (self.home, self.log, self.home_writer, self.factory)
    }
}

impl ShardFactory {
    /// The number of shards the database is configured with, home included.
    pub(crate) fn shards(&self) -> NonZeroU32 { self.shards }

    pub(crate) fn buffers(&self) -> &Arc<BufferPool> { &self.buffers }

    /// The database's fork family closure, which every shard writer decides under and every read of an owner is admitted under.
    pub(crate) fn family(&self) -> &Arc<FamilyClosure> { &self.family }

    /// See [`ShardRuntime::writer_parts`].
    pub(crate) fn writer_parts(
        &self, shard: ShardId, epoch: u64, durable: TransactState, unpublished: Arc<UnpublishedBudget>, globals_through: Version,
    ) -> Result<ShardWriterParts> {
        if shard == ShardId::HOME || shard.0 >= self.shards.get() {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, format!(
                "Shard {} is not one of the {} shards the database is configured with, other than home", shard.0, self.shards,
            )));
        }
        let durable = durable.with_legal_erasure_bound(self.legal_erasure_bound);
        Ok(ShardWriterParts {
            shard, epoch, home_epoch: self.home.home_epoch(), durable, unpublished,
            buffers: Arc::clone(&self.buffers),
            port: Arc::clone(&self.home) as Arc<dyn ShardPort>,
            claims: Arc::clone(&self.claims),
            clock: Arc::clone(&self.clock),
            globals_through,
            family: Arc::clone(&self.family),
        })
    }
}

/// Hands a seated writer's log to the shard runtime.
#[async_trait::async_trait]
pub trait RuntimeCore: Send + Sync {
    /// Hands this seated writer's log to the shard runtime (SHARD-v1 §0, SHARD-v2 §2): home appends its own stream to it
    /// from its acknowledged head on, its own shard writer takes over its state, and this database's own pipeline
    /// appends nothing more. Called while no group is in flight. A database configured with one shard is refused
    /// [`SHARD_UNSUPPORTED`]: at N = 1 the writer stays today's.
    ///
    /// A log replayed with home's versions already (the wake of a database that ran shards) resumes the sequencer above
    /// the greatest version replay found on Home and Control. The Home stream resumes from its own head.
    async fn shard_runtime(&mut self) -> Result<ShardRuntime>;
}

#[async_trait::async_trait]
impl RuntimeCore for WriterCore {
    async fn shard_runtime(&mut self) -> Result<ShardRuntime> {
        let shards = self.options().shards;
        if shards.get() == 1 {
            return Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "A database of one shard runs today's writer and no shard runtime"));
        }
        let Role::Writer(epoch) = self.role() else { return Err(rtdb_log::no_writer()) };
        let (head, stream) = (self.state().head, self.state().stream);
        let home_stream = if self.state().sharded() {
            // The Home index excludes Control positions.
            self.state().home.last().map(|(_, version)| version)
        } else {
            None
        };
        let last = match self.state().stream_top() {
            Some(last) => last,
            None => stream.version(head)?,
        };
        let durable = self.durable_transactions().clone().with_legal_erasure_bound(self.options().legal_erasure_bound);
        let head_state = durable.head();
        let meta = head_state.meta.as_ref();
        let meta = if meta.shard_placement().mark_fold_state().placed_from() == 0 {
            let oids = head_state.snapshot().table_catalog().placements_by_oid()
                .into_iter().map(|(oid, _)| oid).collect();
            meta.with_shard_placement(meta.shard_placement().with_placed_tables(oids, last.0))
        } else {
            meta.clone()
        };
        // Home's own state holds the newest time of its stream; a shard opened later reports its own
        // (`Home::raise_time`), so home resumes above the log's maximum `(v, t)` (SHARD-v1 §5).
        // SHARD-v2 §5.1 K9: the grant's mark starts from the newest entry of the database's own ledger the writer last read; a
        // ledger it never read leaves it unknown, and every shard reads its ledger again at its append until home learns it.
        let erased_through = self.erasure_reader().read_mark()
            .map(|mark| Version(mark.newest(*self.options().database.as_bytes()).unwrap_or(0)));
        let resume = HomeResume {
            stream: home_stream, control_tail: self.state().control_tail(), erased_through,
            home_epoch: meta.shard_placement().mark_fold_state().tenures().last().map_or(0, |row| row.home_epoch),
            ..HomeResume::after(last, Some(durable.head().cut().system_time))
        };
        let archive = rtdb_writer::cut_evidence::ArchiveSource {
            store: Arc::clone(self.unit_store()), domain: self.options().domain.clone(), units: self.options().units.clone(),
        };
        let protection = self.stream_protection(&crate::write::agreement::PlacedAgreement);
        let home_log = self.segment_log().clone().with_record_protection(protection);
        let mut segment = SegmentHomeLog::new(home_log, Arc::clone(self.unit_store()), epoch, head)?
            .with_hold_gate(self.seated_hold_gate())
            .with_archive(archive.feed(self.options().database, epoch));
        if let Some(seat) = self.segment_log().seat() {
            segment = segment.with_census_fence_reader(&seat.log, self.options().census_fence_reader.clone());
        }
        if let Some(deadlines) = self.shard_deadlines() {
            segment = segment.with_deadlines(deadlines);
        }
        let log = Arc::new(segment);
        // Home's epoch is the writer epoch it was seated under: a reseated writer's is the next.
        let home = Home::resuming(Arc::clone(&log) as Arc<dyn HomeLog>, stream, epoch, meta, resume)?;
        let claims: Arc<dyn ClaimOpener> = Arc::new(TokenClaims {
            database_id: self.options().database,
            keys: self.token_keys(),
        });
        // Production shard grants derive system time strictly from keeper-witnessed bounds (`Home::grant_for`),
        // never from a local wall clock.
        let clock: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(|| Timestamp::MIN);
        let family = FamilyClosure::over(
            Arc::clone(self.erasure_reader()), Arc::clone(&self.options().domain_objects), self.options().database, self.options().erase_ledger_bytes,
        );
        let home_writer = ShardWriter::new(ShardWriterParts {
            shard: ShardId::HOME, epoch: epoch.0, home_epoch: epoch, durable,
            unpublished: Arc::clone(self.unpublished_budget()),
            buffers: self.buffers(),
            port: Arc::clone(&home) as Arc<dyn ShardPort>,
            claims: Arc::clone(&claims),
            clock: Arc::clone(&clock),
            globals_through: last,
            family: Arc::clone(&family),
        })?;
        home_writer.reader().install_retention(Version(0), log.installed_epoch()).await;
        // From here home is the one appender of the log.
        self.bind_stream_agreement(&crate::write::agreement::PlacedAgreement);
        self.start_sharded_reads();
        let factory = ShardFactory {
            home: Arc::clone(&home), shards, buffers: self.buffers(), clock, claims, family,
            legal_erasure_bound: self.options().legal_erasure_bound,
        };
        Ok(ShardRuntime { home, log, home_writer, factory })
    }
}
