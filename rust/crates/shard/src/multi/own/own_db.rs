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
//! - **Trim** (§8 "Trim, stage 2"): the shard's root, once home's root of roots lists it, is written as a root object of
//!   the shard's database on the checkpoint its writer's seat takes at the root's `through`, and every fenced segment
//!   that checkpoint covers is dropped (`SegmentLog::drop_covered_with`) through the drop-intent journal, as a database drops
//!   the segments below its root.
//!
//! Every frame is sealed under home's record protection: a keyring unit is named by the database, the stream, the
//! version and the ordinal (§3 step 4, §11 F3), and the database is the logical one, home's. A shard's frame therefore
//! opens wherever it lies, in its own log or copied into another's `Adopted`.

use rtdb_unit_store::{reclaim_ledger::CollectionRecords, unit_store::UnitStore};
use std::{collections::BTreeMap, sync::{Arc, Mutex}};

use logkeeper_contract::{
    EndCause, FetchedRoot, Head, Lsn, Next, Refusal, RootBasis, RootFetch, Sealed, SegmentId, WriteError, root_digest,
};
use rtdb_fold_persisted::catalog::publish::RootPublish;
use rtdb_fold_persisted::catalog::ShardRoot;
use rtdb_fold_persisted::placed_roots::{ColdImage, ColdRoot, RootRef, publication, put_birth_root, recovery::{Won, walk}};
use rtdb_log::{DatabaseLog, seat::Seat, WitnessedTime, log_anomaly, write_anomaly};
use rtdb_log::segment_log::{DropCoveredError, FreshHead, SeatedLog, SegmentLog, commitment::RecordProtection, log_error, segment_log_error};
use rtdb_store::register::Db;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp, coord::WriterEpoch};
use rtdb_writer::OwnerPoolResolver;
use uuid::Uuid;

use crate::owner::home::log::{HomeLog, SegmentHomeLog};
use super::own_log::{OwnStorage, ShardDatabases};

/// Where `core`'s database family keeps its seal archives: its store, storage domain and units (R79 §3.2). Its owner databases'
/// archives lie beside home's, sealed under the family's units as home's packs are.
fn archive_source(core: &rtdb_writer::WriterCore) -> rtdb_writer::cut_evidence::ArchiveSource {
    let options = core.options();
    rtdb_writer::cut_evidence::ArchiveSource {
        store: Arc::clone(core.unit_store()), domain: options.domain.clone(), units: options.units.clone(),
    }
}

/// How many times a disposal reads the head again after it moved or reported another end.
const DISPOSE_ATTEMPTS: usize = 4;

/// The shards' own databases on Logkeeper, siblings of home's database in its pool.
pub struct LogShardDatabases {
    /// Home's database log: each shard database born here is its sibling.
    home: DatabaseLog,
    /// Where each owner database lies now: home's pool, or the earlier pool a move left it in (rt-movedues 6993ff71c6).
    owners: Arc<dyn OwnerPoolResolver>,
    /// Where each shard database's birth root object goes, and where a takeover's walk finds it.
    store: Arc<UnitStore>,
    /// Home's record protection, which every shard database's frames are sealed under.
    protection: Arc<dyn RecordProtection>,
    /// The runtime clock a seat's segment lifetime is measured on.
    runtime_now: Arc<dyn Fn() -> std::time::Instant + Send + Sync>,
    /// Where the row deadlines a shard database's frames edit settle (SHARD-v2 R12).
    deadlines: Option<crate::DeadlineSink>,
    /// The database's unpublished-bytes bound U, which each shard database's Logkeeper quota backstops (SHARD-v2 R59).
    unpublished: u64,
    /// The newest writer's seat on each shard database, which a trim drops that database's segments through.
    seats: Mutex<BTreeMap<Uuid, SegmentLog>>,
    /// Where the shard databases' seal archives lie (R79 §3.2): every owner seat feeds its own database's.
    archive: rtdb_writer::cut_evidence::ArchiveSource,
    /// Whether each seat is an owner's that registers its segments with home before appending there (R79 §3.2, CR9). A lost
    /// home's successor seats its owners transiently, with no home to register with ([`Self::over_reader`]): D′ is born
    /// never placed (R79 §6), and the owners it composes are retired, so their frames are never a placed reply's evidence.
    registering: bool,
}

impl LogShardDatabases {
    /// [`OwnStorage::Gone`] where `database`'s disposal settled, else it certifies nothing yet.
    async fn gone_if_settled(&self, log: &DatabaseLog, database: Uuid) -> Result<OwnStorage> {
        if self.disposal_settled(log, database).await? {
            Ok(OwnStorage::Gone)
        } else {
            Err(Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE,
                "The shard's database ended or is unreadable and its disposal has not settled"))
        }
    }

    /// Whether RTDB's own durable records say `database`'s disposal finished: no disposal tombstone (the collection pass
    /// removes it last), no root object, no final retirement, and every admitted segment drop settled in both regions with
    /// the key leases it issued past their witnessed deadline (the records `resume_segment_drops` completes).
    async fn disposal_settled(&self, log: &DatabaseLog, database: Uuid) -> Result<bool> {
        let records = CollectionRecords::new(self.store.as_ref());
        let Some(settled) = records.disposal_settled(database).await? else { return Ok(false) };
        let now = rtdb_log::KeeperTime::new(log).bounded().await?;
        Ok(settled.lease_deadline.judge(now) == rtdb_log::Verdict::Past)
    }

    /// `owners` resolves the pool each shard database lies in: the database's hosted resolver
    /// (`WriterCore::owner_pool_resolver`, `DatabaseOpener::owner_pool_resolver`), or home's own pool for a standalone database.
    /// `archive` is where every owner seat's database keeps its seal archive (R79 §3.2).
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        home: DatabaseLog, owners: Arc<dyn OwnerPoolResolver>, store: Arc<UnitStore>, protection: Arc<dyn RecordProtection>,
        runtime_now: Arc<dyn Fn() -> std::time::Instant + Send + Sync>, unpublished: u64,
        archive: rtdb_writer::cut_evidence::ArchiveSource,
    ) -> Self {
        Self {
            home, owners, store, protection, runtime_now, deadlines: None, unpublished, seats: Mutex::new(BTreeMap::new()), registering: true,
            archive,
        }
    }

    /// These databases, each settling the row deadlines its frames edit into `deadlines` (SHARD-v2 R12).
    pub fn with_deadlines(self, deadlines: Option<crate::DeadlineSink>) -> Self { Self { deadlines, ..self } }

    /// The shards' own databases of `home`, a lost home of a database of shards, over `core`, a reader of it that holds no seat
    /// (SHARD-v2 R60 §2 H2): the successor's transient seats take each surviving owner's database over through them. Every frame is
    /// sealed under the lost database's record protection, which the reader's log carries; no row deadline is settled from them,
    /// since the owners they seat are retired with the lost database (H5).
    pub fn over_reader(core: &rtdb_writer::WriterCore, home: DatabaseLog) -> Result<Self> {
        let protection = core.segment_log().protection().ok_or_else(rtdb_log::no_writer)?;
        let monotonic = core.monotonic();
        let owners = core.owner_pool_resolver().cloned().unwrap_or_else(|| Arc::new(home.pool()));
        Ok(Self {
            registering: false,
            ..Self::new(
                home, owners, Arc::clone(core.unit_store()), protection, Arc::new(move || monotonic.now().into_std()),
                core.options().limits.unpublished_bytes, archive_source(core),
            )
        })
    }

    /// A read-only seat on `home`'s own log, the lost database's, which reads its frames above its newest root object back
    /// (SHARD-v2 R60 §2 H3): the placement records past its durable checkpoint, and the decisions it coordinated there.
    pub async fn home_reader(&self) -> Result<Arc<dyn HomeLog>> {
        self.reader_of(self.home.database(), self.home.clone()).await
    }

    /// A read-only seat on the segment `log`'s head names, `database`'s, above the fenced segments down to its newest root object:
    /// it reads the stream back and appends nothing (`Seat::reading`).
    async fn reader_of(&self, database: Uuid, log: DatabaseLog) -> Result<Arc<dyn HomeLog>> {
        let current = log.head().await.map_err(log_anomaly)?;
        let segment = match &current.value {
            Head::Hot { .. } => current.value.segment().ok_or_else(rtdb_log::no_writer)?,
            Head::End { .. } => return Err(ended()),
            Head::Cold(..) => return Err(Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE,
                "The shard's database has no writer's segment to read")),
        };
        let (_, tail) = walk(&log, self.store.as_ref(), &segment).await?;
        let head = Lsn(segment.genesis.base.0.saturating_sub(1));
        let now = Arc::clone(&self.runtime_now);
        let seat = SeatedLog {
            log, writer: Arc::new(Seat::reading(segment, tail, move || now())), epoch: WriterEpoch(current.version.0),
            witnessed: self.witnessed(),
        };
        self.home_log(database, seat, head, false)
    }

    /// `database`'s log in the pool it lies in now: a sibling of home's where it was born under this home, the earlier
    /// pool's where a move of the database's home left it (a retired owner awaiting disposal).
    pub async fn log_of(&self, database: Uuid) -> Result<DatabaseLog> {
        Ok(self.owners.owner_pool(Db(self.home.database()), database).await?.database(database))
    }

    /// The capacity estimator the seat on `database` feeds: the node's, shared with home's and every other shard's seat.
    pub fn append_capacity_of(&self, database: Uuid) -> Option<Arc<rtdb_log::append_capacity::AppendCapacity>> {
        let seats = self.seats.lock().unwrap_or_else(|error| error.into_inner());
        seats.get(&database)?.seat()?.writer.append_capacity().cloned()
    }

    /// `database`'s log over `seat`, as home's log appends: each frame sealed under home's protection at the
    /// coordinates the port places it at, the next append starting after `head`.
    fn home_log(&self, database: Uuid, seat: SeatedLog, head: Lsn, writes: bool) -> Result<Arc<dyn HomeLog>> {
        Ok(self.segment_home_log(database, seat, head, writes)?.1)
    }

    /// [`Self::home_log`], with the seated log it appends through.
    /// `writes` says the seat is an owner writer's, whose appends feed its database's seal archive (R79 §3.2): a reader's seat
    /// appends nothing, and a lost home's transient seats retire with it.
    fn segment_home_log(&self, database: Uuid, seat: SeatedLog, head: Lsn, writes: bool) -> Result<(SegmentLog, Arc<dyn HomeLog>)> {
        let epoch = seat.epoch;
        let db_log = SegmentLog::new(database).with_record_protection(Arc::clone(&self.protection)).seated(seat);
        let mut segment = SegmentHomeLog::new(db_log.clone(), epoch, head)?;
        if writes && self.registering {
            segment = segment.with_archive(self.archive.feed(database, epoch));
        }
        if let Some(deadlines) = &self.deadlines {
            segment = segment.with_deadlines(deadlines.clone());
        }
        let log: Arc<dyn HomeLog> = Arc::new(segment);
        Ok((db_log, log))
    }

    fn witnessed(&self) -> Arc<WitnessedTime> {
        Arc::new(WitnessedTime::new())
    }

    /// Seats the writer `won` holds: its epoch is the head version its own seal installed, and its first append lands at
    /// its segment's base, right after every record of the segments it fenced.
    /// A shard database's Logkeeper quota is the cell's, as home's is: it backstops the database's U (SHARD-v2 R59), or the
    /// seat is refused.
    fn seated(&self, database: Uuid, won: Won) -> Result<Arc<dyn HomeLog>> {
        rtdb_log::backstop(won.log.limits.quota_bytes, self.unpublished)?;
        let Won { log, writer, version, tail, .. } = won;
        let head = Lsn(writer.segment().genesis.base.0.saturating_sub(1));
        let now = Arc::clone(&self.runtime_now);
        // The shard's appends feed the node's one capacity estimator, as home's seat does (the pool's pipeline depth).
        let append_capacity = log.append_capacity().cloned();
        let seat = SeatedLog {
            writer: Arc::new(Seat::new(writer, tail, move || now()).with_append_capacity(append_capacity)
                // R79 §3.2 (S2, CR9): an owner's seat appends nothing to a segment before home registered it, after the head
                // CAS this seal won; a roll in place registers its fresh segment before the seat appends there.
                .with_owner(self.registering)
                // The shard's physical appends are demand on the logical database placement ranks (SHARD-v2 R46).
                .attributed_to(Some(self.home.database()))),
            log, epoch: WriterEpoch(version.0), witnessed: self.witnessed(),
        };
        let (db_log, log) = self.segment_home_log(database, seat, head, true)?;
        self.seats.lock().unwrap_or_else(|error| error.into_inner()).insert(database, db_log);
        Ok(log)
    }

    /// A `Hot` seal over `log`'s head at `expected`, and the writer it installs, with the fenced segments below it.
    async fn seal_hot(&self, log: DatabaseLog, expected: logkeeper_contract::HeadVersion) -> Result<Won> {
        let sealed = log.seal(expected, Next::Hot { checkpoint: None }).await.map_err(write_anomaly)?;
        let Sealed::Hot { head, writer } = sealed else { return Err(rtdb_log::no_writer()) };
        Won::failover(log, writer, self.store.as_ref(), head).await
    }
}

fn ended() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::DATABASE_ENDED, "The shard's database has ended")
}

#[async_trait::async_trait]
impl ShardDatabases for LogShardDatabases {
    async fn create(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        let cold = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW)?;
        // Before the head: a takeover finds the birth root only in this object.
        put_birth_root(self.store.as_ref(), database, &cold).await?;
        let log = self.log_of(database).await?;
        let born = log.create(cold.root.clone()).await.map_err(write_anomaly)?;
        let won = self.seal_hot(log, born.version).await?;
        self.seated(database, won)
    }

    async fn take_over(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        let log = self.log_of(database).await?;
        let current = log.head().await.map_err(log_anomaly)?;
        if matches!(current.value, Head::End { .. }) {
            return Err(ended());
        }
        let won = self.seal_hot(log, current.version).await?;
        self.seated(database, won)
    }

    async fn dispose(&self, database: Uuid) -> Result<()> {
        let log = self.log_of(database).await?;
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
                Ok(_) => {
                    self.seats.lock().unwrap_or_else(|error| error.into_inner()).remove(&database);
                    return Ok(());
                }
                // The end the seal recovered: the drop is exact there.
                Err(WriteError::Definite(Refusal::EndMismatch { actual })) => expected_end = actual,
                Err(WriteError::Definite(Refusal::HeadMoved { .. })) => {}
                Err(error) => return Err(write_anomaly(error)),
            }
        }
        Err(Anomaly::from_code(crate::errors::DISPOSE_HEAD_MOVED, "The shard database's head kept moving while it was disposed of"))
    }

    /// The position of `database`'s own log below which its head certifies every copy collected
    /// ([`rtdb_log::restorable_floor::RetainedHistory`]). A database is [`OwnStorage::Gone`] only on RTDB's own durable
    /// evidence that its disposal settled ([`Self::disposal_settled`]): a head that answers `NotFound` proves nothing, since
    /// Logkeeper answers it whenever no member described the database, and a tombstone in one region can precede the other.
    /// A database that ended or answers `NotFound` without that evidence certifies nothing yet.
    async fn storage(&self, database: Uuid) -> Result<OwnStorage> {
        let log = self.log_of(database).await?;
        match log.head().await {
            Err(Refusal::NotFound) => self.gone_if_settled(&log, database).await,
            Err(error) => Err(log_anomaly(error)),
            Ok(head) if matches!(head.value, Head::End { .. }) => self.gone_if_settled(&log, database).await,
            Ok(head) => rtdb_log::restorable_floor::RetainedHistory::from_head(&head)
                .map(|history| OwnStorage::Collected(history.collected_before)).map_err(log_anomaly),
        }
    }

    async fn database_log(&self, database: Uuid) -> Result<Option<DatabaseLog>> { self.log_of(database).await.map(Some) }

    /// The reference lives in the lineage registers of the domain store collection reads (SHARD-v2 R60 P1 §6): a shard's own
    /// database refers through home's, whose root of roots lists its catalog, and home's refers alone.
    async fn reference(&self, referrer: Option<Uuid>, custodian: Uuid) -> Result<()> {
        use rtdb_unit_store::crypt::lineage::{CollectionReference, reference};
        let home = self.home.database();
        let referred = match referrer {
            Some(referrer) => CollectionReference { referrer, listing_catalog: Some(home) },
            None => CollectionReference { referrer: home, listing_catalog: None },
        };
        reference(self.store.as_ref(), custodian, referred).await
    }

    async fn declare_lost(&self, lost: Uuid, successor: Uuid, evidence: logkeeper_contract::LossEvidence) -> Result<()> {
        let log = self.log_of(lost).await?;
        let current = log.head().await.map_err(log_anomaly)?;
        match &current.value {
            Head::End { cause: EndCause::Lost { successor: Some(named) }, .. } if rtdb_log::log_address::successor(named).1 == successor => {
                return Ok(());
            }
            Head::End { .. } => return Err(ended()),
            Head::Cold(..) => return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                "A shard database no writer holds lost nothing; only a seated owner's database is declared lost")),
            Head::Hot { .. } => {}
        }
        // The successor first, as an N = 1 loss's: the `End` names a database that exists. Born empty like every owner database,
        // since its shard opens from the root home lists, which is the durable state the loss continues (R60 L4).
        let successor_log = self.log_of(successor).await?;
        let cold = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW)?;
        put_birth_root(self.store.as_ref(), successor, &cold).await?;
        match successor_log.create(cold.root.clone()).await {
            Ok(_) | Err(WriteError::Definite(Refusal::Exists)) => {}
            Err(error) => return Err(write_anomaly(error)),
        }
        let durable = rtdb_fold_persisted::placed_roots::durable_point(self.store.as_ref(), lost).await?
            .and_then(|(point, _)| point.checkpoint().cloned());
        let next = Next::End(logkeeper_contract::Ending::Lost {
            evidence,
            durable,
            successor: Some(rtdb_log::log_address::successor_ref(successor_log.db.pool.clone(), successor)),
        });
        match log.seal(current.version, next).await {
            Ok(_) => {
                self.seats.lock().unwrap_or_else(|error| error.into_inner()).remove(&lost);
                Ok(())
            }
            Err(WriteError::Definite(Refusal::HeadMoved { current })) if matches!(&current.value,
                Head::End { cause: EndCause::Lost { successor: Some(named) }, .. } if rtdb_log::log_address::successor(named).1 == successor) => Ok(()),
            Err(error) => Err(write_anomaly(error)),
        }
    }

    /// Ends `database` if its merge left it open ([`Self::dispose`], idempotent), then runs the disposal every ended database
    /// takes (`WriterReclaim::dispose_ended`): the checked end drives each segment through the drop-intent journal, cleanup
    /// and the receipt. A database whose log is already erased is settled by RTDB's own records ([`Self::disposal_settled`]).
    /// Nothing here is held in memory, so a crash between any two steps is finished by the next call.
    async fn drive_disposal(&self, database: Uuid, reclaim: &dyn rtdb_writer::reclaim::WriterReclaim) -> Result<bool> {
        let log = self.log_of(database).await?;
        match self.dispose(database).await {
            Ok(()) => {}
            Err(error) if crate::is_database_gone(&error) => return self.disposal_settled(&log, database).await,
            Err(error) => return Err(error),
        }
        let head = match log.head().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return self.disposal_settled(&log, database).await,
            Err(error) => return Err(log_anomaly(error)),
        };
        let ended = rtdb_log::ended::LogEnded::checked(
            database, rtdb_log::ended::EndWitness::Drop(&head.value),
        )?;
        Ok(reclaim.dispose_ended(&log.pool(), ended).await? == rtdb_writer::reclaim::DisposalProgress::Gone)
    }

    /// A read-only seat on the segment the head names, above the fenced segments down to its newest root object: it
    /// reads the stream back and appends nothing (`Seat::reading`).
    async fn reader(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        let log = self.log_of(database).await?;
        self.reader_of(database, log).await
    }

    /// Writes `root` as a root object of `database` on the checkpoint the newest writer's seat takes at its `through`,
    /// and drops every fenced segment of `database` that checkpoint covers (`SegmentLog::drop_covered_with`) through the drop-intent journal, oldest first.
    /// The object's bytes name the shard's catalog root, its frontier and its `through`; nothing opens the shard from
    /// it, since the shard opens from the root home's root of roots lists. A `through` the seat cannot checkpoint, a
    /// position that is no committed batch end of its segment or of a segment it sealed, is refused and drops nothing.
    /// A dropped segment's records are not archived: a shard database keeps no history of its own below its root.
    async fn trim(&self, database: Uuid, root: &ShardRoot) -> Result<()> {
        let db_log = self.seats.lock().unwrap_or_else(|error| error.into_inner()).get(&database).cloned()
            .ok_or_else(rtdb_log::no_writer)?;
        let seat = db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let through = Lsn(root.through.0);
        let last_masking = match db_log.fresh_head().await.and_then(FreshHead::committed).map_err(segment_log_error)? {
            FreshHead::Held { last_masking, .. } => last_masking.min(through),
            FreshHead::Fenced | FreshHead::Uncommitted => return Err(rtdb_log::no_writer()),
        };
        // The restorable floor in force on this shard's own database, which the root it publishes records.
        let history_floor = rtdb_writer::flush::history_floor_in_force(&seat.log).await?;
        let covered = RootRef {
            root_publish: RootPublish {
                frontier: root.frontier, through: root.through, root: root.root.digest, codec: rtdb_writer::flush::CATALOG_CODEC,
                chain: [0; 32], fold: [0; 32], t_through: Timestamp::MIN, reader_lease_floor: Timestamp::MIN, writer_history_floor: history_floor,
            },
            through, last_masking, depth: 0,
        };
        let digest = root_digest(&ColdRoot::Root(covered.clone()).encode()?);
        let checkpoint = seat.writer.checkpoint(through, digest, last_masking).await
            .map_err(|error| segment_log_error(log_error(error)))?;
        publication::put_root(self.store.as_ref(), database, seat.epoch.0, &covered, checkpoint.clone()).await?;
        let image = ColdImage::of(&ColdRoot::Root(covered), RootBasis::Checkpoint(Box::new(checkpoint.clone())))?;
        let fetch = Covering(FetchedRoot {
            bytes: image.root.clone(), db: checkpoint.db.clone(), through: image.through, chain: image.chain(), basis: image.basis.clone(),
        });
        // Every drop goes through the drop-intent journal, as home's does (c3058b2cd9): the admitted extent is recorded
        // before the segment goes and its keys settle after, so the settled extents tile the log a disposal receipt needs
        // (SHARD-v2 R1). A drop a crash left pending resumes first, asking the keepers to drop its bytes under this checkpoint.
        let dropped = CollectionRecords::new(self.store.as_ref()).resume_segment_drops(&seat.log, Some(&checkpoint)).await?;
        let dropped: Vec<_> = dropped.into_iter().map(|id| SegmentId(id.as_u128())).collect();
        seat.writer.forget(&dropped);
        let (store, log, covering) = (self.store.as_ref(), &seat.log, &checkpoint);
        db_log.drop_covered_with(&checkpoint, &fetch, through, |segment, end| async move {
            rtdb_writer::cut_evidence::drop_journalled_segment(store, log, &segment, end, covering).await
        }).await.map_err(|error| match error {
            DropCoveredError::Evidence(error) => error,
            DropCoveredError::Log(error) => segment_log_error(error),
        })
    }
}

/// The root a shard database's trim just wrote, the one root its drop's checkpoint names.
struct Covering(FetchedRoot);

impl RootFetch for Covering {
    fn fetch_root(&self, db: &logkeeper_contract::DbRef, digest: &[u8; 32]) -> Option<FetchedRoot> {
        (self.0.db == *db && root_digest(&self.0.bytes) == *digest).then(|| self.0.clone())
    }
}

/// The shards' own databases of a seated writer's database.
#[async_trait::async_trait]
pub trait OwnDbCore: Send + Sync {
    /// The shards' own databases of this seated writer's database on Logkeeper (SHARD-v1 §9 stage 2): siblings of its
    /// database, sealed under its record protection. What a database that opts into stage 2 moves its shards into
    /// ([`crate::Sharded`]); nothing builds it at N = 1.
    fn shard_databases(&self) -> Result<Arc<LogShardDatabases>>;
    /// Where the row deadlines a shard's frames edit settle: the pool's deadline-index store, the writer's memory and the
    /// pool's timer sink (SHARD-v2 R12). `None` where the pool has no row-deadline store.
    fn shard_deadlines(&self) -> Option<crate::DeadlineSink>;
}

#[async_trait::async_trait]
impl OwnDbCore for rtdb_writer::WriterCore {
    fn shard_databases(&self) -> Result<Arc<LogShardDatabases>> {
        let seat = self.segment_log().seat().ok_or_else(rtdb_log::no_writer)?;
        let protection = self.segment_log().protection().ok_or_else(rtdb_log::no_writer)?;
        let monotonic = self.monotonic();
        // A standalone database (no hosted resolver) keeps every owner in its one pool.
        let owners = self.owner_pool_resolver().cloned().unwrap_or_else(|| Arc::new(seat.log.pool()));
        Ok(Arc::new(LogShardDatabases::new(
            seat.log.clone(), owners, Arc::clone(self.unit_store()), protection, Arc::new(move || monotonic.now().into_std()),
            self.options().limits.unpublished_bytes, archive_source(self),
        ).with_deadlines(self.shard_deadlines())))
    }

    fn shard_deadlines(&self) -> Option<crate::DeadlineSink> {
        let objects = self.options().row_deadline_store.clone()?;
        // Home's database is the one the pool knows the deadlines of every shard under (SHARD-v2 R4).
        Some(crate::DeadlineSink::new(
            objects, Arc::clone(&self.options().memory), self.options().due_reporter.clone(), rtdb_store::register::Db(self.segment_log().database),
            self.durable_transactions().head().snapshot().lineage_keys().clone(),
        ))
    }
}

impl crate::HeldParts for LogShardDatabases {
    fn held(&self, database: Uuid) -> Option<rtdb_unit_store::held_answers::HeldAnswers> {
        Some(rtdb_unit_store::held_answers::HeldAnswers::new(Arc::clone(&self.store), database))
    }
}
