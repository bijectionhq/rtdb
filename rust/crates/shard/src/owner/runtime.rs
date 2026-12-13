//! The shard runtime of a database whose node is configured with more than one shard (SHARD-v1 §0, §3, SHARD-v2 §2):
//! [`WriterCore::shard_runtime`] hands the seated writer's log to [`Home`], which appends home's own stream to it from
//! then on; every other shard writes its own database. A database of one shard (`WriterOptions::shards` = 1, the
//! default) builds none and runs today's writer.

use crate::HeadPlacement as _;
use std::{num::NonZeroU32, sync::Arc};

use rtdb_fold_persisted::catalog::UnpublishedBudget;
use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::transact::TransactState;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::{Anomaly, Result}, coord::Version, timestamp::Timestamp};

use rtdb_writer::{WriterCore, runtime::{SeatedPrefix, SeatedStream}};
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

    async fn shard_runtime_with_deadlines(&mut self, deadlines: Option<crate::DeadlineSink>) -> Result<ShardRuntime>;
}

#[async_trait::async_trait]
impl RuntimeCore for WriterCore {
    async fn shard_runtime(&mut self) -> Result<ShardRuntime> {
        let deadlines = crate::DeadlineSink::seated(self);
        self.shard_runtime_with_deadlines(deadlines).await
    }

    async fn shard_runtime_with_deadlines(&mut self, deadlines: Option<crate::DeadlineSink>) -> Result<ShardRuntime> {
        let shards = self.options().shards;
        if shards.get() == 1 {
            return Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "A database of one shard runs today's writer and no shard runtime"));
        }
        let stream = self.seated_stream(&crate::write::agreement::PlacedAgreement)?;
        let state = self.state();
        let resume = PlacedResume {
            home_version: state.sharded().then(|| state.home.last().map(|(_, version)| version)).flatten(),
            control_tail: state.control_tail(),
        };
        let runtime = crate::ShardRuntimeFactory::seated_home(stream, shards, resume, deadlines).await?;
        // Home now owns appends. The base seat continues reading the sealed stream.
        self.bind_stream_agreement(&crate::write::agreement::PlacedAgreement);
        self.start_sharded_reads();
        Ok(runtime)
    }
}

impl crate::DeadlineSink {
    pub(crate) fn seated(core: &WriterCore) -> Option<Self> {
        let options = core.options();
        let objects = options.row_deadline_store.clone()?;
        // Home's database is the one the pool knows the deadlines of every shard under (SHARD-v2 R4).
        Some(Self::new(
            objects, Arc::clone(&options.memory), options.due_reporter.clone(), rtdb_store::register::Db(core.segment_log().database),
            core.durable_transactions().head().snapshot().lineage_keys().clone(),
        ))
    }
}

struct PlacedResume {
    home_version: Option<Version>,
    control_tail: Option<(Version, u32)>,
}

impl crate::ShardRuntimeFactory {
    async fn seated_home(
        base: SeatedStream, shards: NonZeroU32, placed: PlacedResume, deadlines: Option<crate::DeadlineSink>,
    ) -> Result<ShardRuntime> {
        let SeatedPrefix { through, coordinates, last_version, durable } = base.prefix;
        let durable = durable.with_legal_erasure_bound(base.legal_erasure_bound);
        let database = base.log.database;
        let epoch = base.epoch;
        let head_state = durable.head();
        let meta = head_state.meta.as_ref();
        let meta = if meta.shard_placement().mark_fold_state().placed_from() == 0 {
            let oids = head_state.snapshot().table_catalog().placements_by_oid()
                .into_iter().map(|(oid, _)| oid).collect();
            meta.with_shard_placement(meta.shard_placement().with_placed_tables(oids, last_version.0))
        } else {
            meta.clone()
        };
        // Home resumes above both physical streams. The grant's masking mark starts from the ledger already read by the base seat.
        let erased_through = base.erasure_reader.read_mark()
            .map(|mark| Version(mark.newest(*database.as_bytes()).unwrap_or(0)));
        let resume = HomeResume {
            stream: placed.home_version, control_tail: placed.control_tail, erased_through,
            home_epoch: meta.shard_placement().mark_fold_state().tenures().last().map_or(0, |row| row.home_epoch),
            ..HomeResume::after(last_version, Some(durable.head().cut().system_time))
        };
        let seat = base.log.seat().cloned();
        let mut segment = SegmentHomeLog::new(base.log, base.archive.store.clone(), epoch, through)?
            .with_hold_gate(base.hold_gate)
            .with_archive(base.archive.feed(database, epoch));
        if let Some(seat) = seat {
            segment = segment.with_census_fence_reader(&seat.log, base.census_fence_reader);
        }
        if let Some(deadlines) = deadlines {
            segment = segment.with_deadlines(deadlines);
        }
        let log = Arc::new(segment);
        let home = Home::resuming(Arc::clone(&log) as Arc<dyn HomeLog>, coordinates, epoch, meta, resume)?;
        let claims: Arc<dyn ClaimOpener> = Arc::new(TokenClaims { database_id: database, keys: base.tokens });
        // Production shard grants derive system time strictly from keeper-witnessed bounds (`Home::grant_for`).
        let clock: Arc<dyn Fn() -> Timestamp + Send + Sync> = Arc::new(|| Timestamp::MIN);
        let family = FamilyClosure::over(base.erasure_reader, base.domain_objects, database, base.erase_ledger_bytes);
        let home_writer = ShardWriter::new(ShardWriterParts {
            shard: ShardId::HOME, epoch: epoch.0, home_epoch: epoch, durable,
            unpublished: base.unpublished,
            buffers: base.buffers.clone(),
            port: Arc::clone(&home) as Arc<dyn ShardPort>,
            claims: Arc::clone(&claims),
            clock: Arc::clone(&clock),
            globals_through: last_version,
            family: Arc::clone(&family),
        })?;
        home_writer.reader().install_retention(Version(0), log.installed_epoch()).await;
        let factory = ShardFactory {
            home: Arc::clone(&home), shards, buffers: base.buffers, clock, claims, family,
            legal_erasure_bound: base.legal_erasure_bound,
        };
        Ok(ShardRuntime { home, log, home_writer, factory })
    }
}
