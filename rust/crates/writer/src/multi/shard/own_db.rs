//! Stage 2's shard databases on Logkeeper (SHARD-v1 §9 "Moving a shard to stage 2", split step 1, §8 merge step 4):
//! [`LogShardDatabases`] is the [`ShardDatabases`] a database that opted into stage 2 runs, through Logkeeper's existing
//! API only.
//!
//! - **Create:** the shard's database is a sibling of home's in the same pool (`DatabaseLog::sibling`), born `Cold` on
//!   the empty root (`RootBasis::Empty`, `DatabaseLog::create`), never a fork, so no fork depth is spent. Its birth
//!   root object is written first, as a node writes a database's before `Log::create`: a takeover walks down to it.
//!   Its first writer is seated by a `Hot` seal.
//! - **Take over:** a `Hot` seal over the current head, which fences every earlier seat's segment: an append in flight
//!   through an earlier seat lands before the new segment's base, or never, so what the new seat reads back is final.
//!   The new seat reads the fenced segments below it ([`Won::failover`]).
//! - **Dispose:** `Ending::Terminal` with an empty memo, a drop (TERM-v1), at the end the head reports.
//! - **Read:** a follower's read-only seat on the head's segment, which appends nothing.
//!
//! Every frame is sealed under home's record protection: a keyring unit is named by the database, the stream, the
//! version and the ordinal (§3 step 4, §11 F3), and the database is the logical one, home's. A shard's frame therefore
//! opens wherever it lies, in its own log or copied into another's `Adopted`.

use std::sync::Arc;

use logkeeper_contract::{EndCause, Head, Lsn, Next, Refusal, Sealed, WriteError};
use rtdb_fold_persisted::placed_roots::{ColdImage, put_birth_root, recovery::{Won, walk}};
use rtdb_log::{DatabaseLog, SeatWriter, WitnessedTime, log_anomaly, write_anomaly};
use rtdb_log::segment_log::{Epoch, Seat, SegmentLog, commitment::RecordProtection};
use rtdb_unit_store::ObjectStore;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};
use uuid::Uuid;

use super::home_log::{HomeLog, SegmentHomeLog};
use super::own_log::ShardDatabases;

/// The code of a shard database that has ended other than by its disposal.
const DATABASE_ENDED: &str = "rtdb/database-ended";

/// How many times a disposal reads the head again after it moved or reported another end.
const DISPOSE_ATTEMPTS: usize = 4;

/// The shards' own databases on Logkeeper, siblings of home's database in its pool.
pub struct LogShardDatabases {
    /// Home's database log: each shard database is its sibling.
    home: DatabaseLog,
    /// Where each shard database's birth root object goes, and where a takeover's walk finds it.
    store: Arc<dyn ObjectStore>,
    /// Home's record protection, which every shard database's frames are sealed under.
    protection: Arc<dyn RecordProtection>,
    /// The recorded time a control frame's header carries.
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    /// The runtime clock a seat's segment lifetime and witnesses are measured on.
    runtime_now: Arc<dyn Fn() -> std::time::Instant + Send + Sync>,
}

impl LogShardDatabases {
    pub fn new(
        home: DatabaseLog, store: Arc<dyn ObjectStore>, protection: Arc<dyn RecordProtection>,
        clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, runtime_now: Arc<dyn Fn() -> std::time::Instant + Send + Sync>,
    ) -> Self {
        Self { home, store, protection, clock, runtime_now }
    }

    /// `database`'s log, a sibling of home's.
    pub fn log_of(&self, database: Uuid) -> DatabaseLog { self.home.sibling(database) }

    /// `database`'s log over `seat`, as home's log appends: each frame sealed under home's protection at the
    /// coordinates the port places it at, the next append starting after `head`.
    fn home_log(&self, database: Uuid, seat: Seat, head: Lsn) -> Result<Arc<dyn HomeLog>> {
        let epoch = seat.epoch;
        let db_log = SegmentLog::new(database).with_record_protection(Arc::clone(&self.protection)).seated(seat);
        Ok(Arc::new(SegmentHomeLog::new(db_log, epoch, Arc::clone(&self.clock), head)?))
    }

    fn witnessed(&self) -> Arc<WitnessedTime> {
        let now = Arc::clone(&self.runtime_now);
        Arc::new(WitnessedTime::new(move || now()))
    }

    /// Seats the writer `won` holds: its epoch is the head version its own seal installed, and its first append lands at
    /// its segment's base, right after every record of the segments it fenced.
    fn seated(&self, database: Uuid, won: Won) -> Result<Arc<dyn HomeLog>> {
        let Won { log, writer, version, tail, .. } = won;
        let head = Lsn(writer.segment().genesis.base.0.saturating_sub(1));
        let now = Arc::clone(&self.runtime_now);
        let seat = Seat {
            log, writer: Arc::new(SeatWriter::new(writer, tail, move || now())), epoch: Epoch(version.0),
            witnessed: self.witnessed(),
        };
        self.home_log(database, seat, head)
    }

    /// A `Hot` seal over `log`'s head at `expected`, and the writer it installs, with the fenced segments below it.
    async fn seal_hot(&self, log: DatabaseLog, expected: logkeeper_contract::HeadVersion) -> Result<Won> {
        let sealed = log.seal(expected, Next::Hot { checkpoint: None }).await.map_err(write_anomaly)?;
        let Sealed::Hot { head, writer } = sealed else { return Err(rtdb_log::no_writer()) };
        Won::failover(log, writer, self.store.as_ref(), head).await
    }
}

fn ended() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, DATABASE_ENDED, "The shard's database has ended")
}

#[async_trait::async_trait]
impl ShardDatabases for LogShardDatabases {
    async fn create(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        let cold = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW)?;
        // Before the head: a takeover finds the birth root only in this object.
        put_birth_root(self.store.as_ref(), database, &cold).await?;
        let log = self.log_of(database);
        let born = log.create(cold.root.clone()).await.map_err(write_anomaly)?;
        let won = self.seal_hot(log, born.version).await?;
        self.seated(database, won)
    }

    async fn take_over(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        let log = self.log_of(database);
        let current = log.head().await.map_err(log_anomaly)?;
        if matches!(current.value, Head::End { .. }) {
            return Err(ended());
        }
        let won = self.seal_hot(log, current.version).await?;
        self.seated(database, won)
    }

    async fn dispose(&self, database: Uuid) -> Result<()> {
        let log = self.log_of(database);
        let mut expected_end = Lsn(0);
        for _ in 0..DISPOSE_ATTEMPTS {
            let current = log.head().await.map_err(log_anomaly)?;
            match &current.value {
                // Disposed of already: a drop is idempotent.
                Head::End { cause: EndCause::Terminal { memo, .. }, .. } if memo.is_empty() => return Ok(()),
                Head::End { .. } => return Err(ended()),
                Head::Hot { .. } | Head::Cold(..) => {}
            }
            match log.seal(current.version, rtdb_log::terminal::drop_seal(expected_end)).await {
                Ok(_) => return Ok(()),
                // The end the seal recovered: the drop is exact there.
                Err(WriteError::Definite(Refusal::EndMismatch { actual })) => expected_end = actual,
                Err(WriteError::Definite(Refusal::HeadMoved { .. })) => {}
                Err(error) => return Err(write_anomaly(error)),
            }
        }
        Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/head-moved", "The shard database's head kept moving while it was disposed of"))
    }

    /// A read-only seat on the segment the head names, above the fenced segments down to its newest root object: it
    /// reads the stream back and appends nothing (`SeatWriter::reading`).
    async fn reader(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        let log = self.log_of(database);
        let current = log.head().await.map_err(log_anomaly)?;
        let segment = match &current.value {
            Head::Hot { .. } => current.value.segment().ok_or_else(rtdb_log::no_writer)?,
            Head::End { .. } => return Err(ended()),
            Head::Cold(..) => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/log-unavailable",
                "The shard's database has no writer's segment to read")),
        };
        let (_, tail) = walk(&log, self.store.as_ref(), &segment).await?;
        let head = Lsn(segment.genesis.base.0.saturating_sub(1));
        let now = Arc::clone(&self.runtime_now);
        let seat = Seat {
            log, writer: Arc::new(SeatWriter::reading(segment, tail, move || now())), epoch: Epoch(current.version.0),
            witnessed: self.witnessed(),
        };
        self.home_log(database, seat, head)
    }
}

impl super::super::MultiDatabase {
    /// The shards' own databases of this seated writer's database on Logkeeper (SHARD-v1 §9 stage 2): siblings of its
    /// database, sealed under its record protection. What a database that opts into stage 2 moves its shards into
    /// ([`super::Sharded::opt_into_stage_2`]); nothing builds it at N = 1 or in stage 1.
    pub fn shard_databases(&self) -> Result<Arc<LogShardDatabases>> {
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let protection = self.db_log.protection().ok_or_else(rtdb_log::no_writer)?;
        let runtime = self.options.runtime_clock;
        Ok(Arc::new(LogShardDatabases::new(
            seat.log.clone(), Arc::clone(&self.store), protection, Arc::clone(&self.clock), Arc::new(move || runtime.runtime_now()),
        )))
    }
}
