//! Single-process RTDB. No background task, network, clock or implicit retention policy.
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

use logkeeper_durable::{Disk, SyncPolicy, Written};
use rtdb_history::history_pin::{FeedPinRequest, PinAccount, PinTerms, RaisedFloor};
use rtdb_typed::{
    changes::ChangeCursor, generation_floor::GenerationLease, query::Query, read::{ReadRefusal, WorkClock},
    submit::{Evidence, Head, Refusal, Submit},
};
use rtdb_value::{
    coord::{TimedCut, Version}, error::Anomaly, hash::Digest,
    labels::{DecisionVisibility, ReaderScope}, lapse::WitnessedLower, timestamp::Timestamp,
};

use super::{Directory, DurableSession, ExpiryPage, LocalSubmission, Opening, Projection, Restored, SweepFailure, Swept, checkpoint::save_full, invalid, wal::Medium};
use crate::memory::{CursorPin, MemoryDatabase, MemoryRead, ReadOptions, SubmitOrder};

#[path = "local_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod local_step;
#[path = "local_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod local_w29_step;
use local_w29_step::PageEnd;

const FORMAT: &[u8; 8] = b"RTDBWAL3";

impl Medium for File {
    type Error = io::Error;

    fn append(&mut self, bytes: &[u8]) -> io::Result<()> { self.write_all(bytes) }
    fn barrier(&mut self) -> io::Result<()> { self.sync_all() }
}

/// Frees the name of a staged file that an earlier crash may have left.
fn clear_staging(staging: &Path) -> io::Result<()> {
    let removed = fs::remove_file(staging);
    let missing = removed.as_ref().is_err_and(|error| error.kind() == io::ErrorKind::NotFound);
    if local_step::staging_is_free(removed.is_ok(), missing) { Ok(()) } else { removed }
}

struct Locked {
    root: PathBuf,
    _lock: File,
}

fn private_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(local_step::file_mode());
    }
    options.open(path)
}

pub(super) mod family;

fn create_root(dir: &Path) -> io::Result<PathBuf> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(local_step::directory_mode());
    }
    builder.create(dir)?;
    let root = dir.canonicalize()?;
    logkeeper_durable::sync_directory(root.parent().ok_or(io::ErrorKind::InvalidInput)?, SyncPolicy::Full)?;
    Ok(root)
}

fn replace_in(root: &Path, name: &str, write: impl FnOnce(&mut File) -> io::Result<()>) -> io::Result<File> {
    let staging = root.join(format!("{name}.tmp"));
    clear_staging(&staging)?;
    let file = private_file(&staging)?;
    let mut written = Written::<Disk>::opened(Disk(SyncPolicy::Full), staging, root.join(name), file);
    write(written.file())?;
    Ok(written.sync()?.publish()?.settle()?.into_file())
}

impl Locked {
    fn create(dir: &Path) -> io::Result<Self> {
        Self::acquire(&create_root(dir)?, true)
    }

    fn acquire(dir: &Path, create: bool) -> io::Result<Self> {
        let root = dir.canonicalize()?;
        let path = root.join("lock");
        let lock = if create { private_file(&path)? } else { OpenOptions::new().read(true).write(true).open(path)? };
        lock.try_lock().map_err(io::Error::from)?;
        Ok(Self { root, _lock: lock })
    }
}

impl Directory for Locked {
    type File = File;

    fn sync_directory(&self) -> io::Result<()> { logkeeper_durable::sync_directory(&self.root, SyncPolicy::Full) }

    fn position(&self, file: &mut File, offset: u64) -> io::Result<()> {
        file.seek(SeekFrom::Start(offset)).map(drop)
    }

    fn replace(&self, name: &str, write: impl FnOnce(&mut File) -> io::Result<()>) -> io::Result<File> {
        replace_in(&self.root, name, write)
    }
}

enum Storage {
    Memory(MemoryDatabase),
    // Close the session before releasing the directory lock.
    Durable { journal: DurableSession<File>, directory: Locked },
}

/// Admission by a ready, locked durable writer. The read can be historical.
/// This does not certify the returned rows or imply replication.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DurableRead(crate::memory::AdmittedRead);

impl DurableRead {
    pub fn cut(self) -> TimedCut { self.0.cut() }
}

/// Neither local form can substitute for a verified replicated certificate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LocalRead {
    Memory(crate::memory::AdmittedRead),
    Durable(DurableRead),
}

impl LocalRead {
    pub fn cut(self) -> TimedCut {
        match self {
            Self::Memory(read) => read.cut(),
            Self::Durable(read) => read.cut(),
        }
    }
}

/// An isolated writer. Each durable turn journals only its incremental effects.
/// Explicit checkpoints keep all retained history and retire the covered WAL.
/// A failed barrier leaves the outcome uncertain and requires a fresh open.
pub struct LocalDatabase {
    storage: Storage,
}

impl LocalDatabase {
    pub fn memory(id: [u8; 16], key: [u8; 32]) -> Self {
        Self { storage: Storage::Memory(MemoryDatabase::create(id, key)) }
    }

    /// Create a new directory under an existing parent. Never initialize on open.
    pub fn create(dir: impl AsRef<Path>, id: [u8; 16], key: [u8; 32]) -> io::Result<Self> {
        let directory = Locked::create(dir.as_ref())?;
        let database = MemoryDatabase::create(id, key);
        let file = private_file(&directory.root.join("wal"))?;
        file.sync_all()?;
        directory.sync_directory()?;
        save_full(&directory, FORMAT, &database, 0)?;
        let journal = DurableSession::created(file, database);
        Ok(Self { storage: Storage::Durable { journal, directory } })
    }

    /// Read the caller's Store clock only if recovery must date file removal.
    pub fn open(dir: impl AsRef<Path>, id: [u8; 16], key: [u8; 32], now: impl FnOnce() -> Timestamp) -> io::Result<Self> {
        let directory = Locked::acquire(dir.as_ref(), false)?;
        for name in ["checkpoint.bin.tmp", "wal.tmp"] {
            clear_staging(&directory.root.join(name))?;
        }
        let bytes = fs::read(directory.root.join("checkpoint.bin"))?;
        let restored = Restored::read(FORMAT, &bytes, Opening::Independent { id, key })?;
        let file = OpenOptions::new().read(true).write(true).open(directory.root.join("wal"))?;
        let length = file.metadata()?.len();
        let journal = restored.recover(&directory, file, length, &mut (), now)?;
        Ok(Self { storage: Storage::Durable { journal, directory } })
    }

    fn database(&self) -> &MemoryDatabase {
        match &self.storage {
            Storage::Memory(db) => db,
            Storage::Durable { journal, .. } => journal.database(),
        }
    }

    fn ready(&self) -> io::Result<()> {
        let stopped = match &self.storage {
            Storage::Memory(_) => None,
            Storage::Durable { journal, .. } => Some(journal.stopped()),
        };
        if !local_step::may_answer(stopped) {
            return Err(io::Error::other("uncertain write, reopen local database"));
        }
        Ok(())
    }

    /// Includes both durable names when this handle owns a directory.
    pub fn erase_status(&self, id: &[u8; 16]) -> io::Result<Result<rtdb_typed::purge::ErasureState, Anomaly>> {
        self.ready()?;
        Ok(match &self.storage {
            Storage::Memory(db) => db.erase_status(id),
            Storage::Durable { journal, .. } => journal.erase_status(id),
        })
    }

    /// A snapshot reports only its own memory. Use [`Self::erase_status`] for file removal.
    /// Detached snapshots permit all native read APIs without exposing the live writer.
    /// Answers recorded on this copy belong to it alone. Use [`Self::read`] for
    /// observations that a later submission on this writer can present.
    pub fn snapshot(&self) -> io::Result<MemoryDatabase> {
        self.ready()?;
        Ok(self.database().fork_snapshot())
    }

    fn register<T>(&mut self, apply: impl FnOnce(&mut MemoryDatabase) -> Result<T, Anomaly>) -> io::Result<Result<T, Anomaly>> {
        self.ready()?;
        match &mut self.storage {
            Storage::Memory(db) => Ok(apply(db)),
            Storage::Durable { journal, .. } => journal.register(&[], apply).map(|(reply, _)| reply),
        }
    }

    /// Recheck a read under the live writer, including its private cut token.
    pub fn admit_read(&self, read: &MemoryRead) -> io::Result<Result<LocalRead, Anomaly>> {
        self.ready()?;
        Ok(self.database().admit_read(read).map(|admitted| match &self.storage {
            Storage::Memory(_) => LocalRead::Memory(admitted),
            Storage::Durable { .. } => LocalRead::Durable(DurableRead(admitted)),
        }))
    }

    /// Read at a retained cut and keep any recorded answers for later guards.
    /// A durable writer syncs their bodies before returning their handles.
    pub async fn read(
        &mut self, queries: &[Query], at: Option<u64>, scope: &ReaderScope, budget: usize,
        now: Timestamp, clock: Option<WorkClock<'_>>,
    ) -> io::Result<Result<MemoryRead, ReadRefusal>> {
        self.read_with_options(queries, at, scope, budget, ReadOptions::default(), now, clock).await
    }

    /// Inline and unasked observations need no WAL decision. Recorded answers
    /// (including fused components) share their read's cut and retention rules.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_with_options(
        &mut self, queries: &[Query], at: Option<u64>, scope: &ReaderScope, budget: usize,
        options: ReadOptions, now: Timestamp, clock: Option<WorkClock<'_>>,
    ) -> io::Result<Result<MemoryRead, ReadRefusal>> {
        self.ready()?;
        match &mut self.storage {
            Storage::Memory(db) => Ok(db.read_with_options(queries, at, scope, budget, options, now, clock).await),
            Storage::Durable { journal, .. } => journal.read_with_options(queries, at, scope, budget, options, now, clock).await,
        }
    }

    /// The outer error is storage. The inner outcome is exactly the native judge's,
    /// including refusals which may have installed a retry receipt.
    /// Call `witness_time` before using bounded keys with a physical clock.
    /// Until the first witness, the supplied stamp is also the logical clock.
    pub fn submit(&mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, time: Timestamp)
        -> io::Result<Result<Evidence, Refusal>>
    {
        Ok(self.order(request, principal, visibility, time, None)?.unticketed())
    }

    /// Submit with custody evidence issued for this database. The lease and the
    /// mutation are judged in the same transition, including recorded refusals.
    pub fn submit_with_lease(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility,
        time: Timestamp, lease: &GenerationLease,
    ) -> io::Result<SubmitOrder> {
        self.order(request, principal, visibility, time, Some(lease))
    }

    fn order(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility,
        time: Timestamp, lease: Option<&GenerationLease>,
    ) -> io::Result<SubmitOrder> {
        self.ready()?;
        let at = self.database().submission_time(time, None);
        let prepared = match self.database().prepare_order(request, principal, at, false) {
            Ok(prepared) => prepared,
            Err(reason) => return Ok(SubmitOrder::Refused(reason)),
        };
        let input = LocalSubmission {
            authority: crate::memory::family::register::Mutation::Standalone,
            predecessor: self.database().cut(), prepared: &prepared, principal, visibility, stamp: time, witness: None, cover: None, lease, epochs: None,
        };
        self.publish(input)
    }

    fn publish(&mut self, input: LocalSubmission<'_>) -> io::Result<SubmitOrder> {
        let prepared = input.prepared;
        let answer = match &mut self.storage {
            Storage::Durable { journal, .. } => {
                let retention = crate::memory::RetentionPolicy::Keep;
                journal.submit(input, |_| {
                    Ok(Projection { retention, metadata: Vec::new(), value: () })
                })?.map_err(|_| invalid("unrequested epoch refusal"))?.answer
            }
            Storage::Memory(db) => input.order(db).map_err(|_| invalid("unrequested epoch refusal"))?.0,
        };
        answer.submitted(prepared.ordinals()).ok_or_else(|| invalid("missing submitted slot"))
    }

    /// One expiry page, ordered with the same authority as a hosted sweep.
    /// The caller supplies a safe lower bound and a fresh random nonce per call.
    /// If the next expiry is already due, schedule another turn.
    pub fn sweep_expired(
        &mut self, witnessed: Timestamp, nonce: [u8; 24],
    ) -> io::Result<Result<Swept, SweepFailure>> {
        self.ready()?;
        let plan = match self.database().expiry_page(witnessed, || nonce) {
            Ok(plan) => plan,
            Err(error) => return Ok(Err(SweepFailure::Database(error))),
        };
        let swept = match plan {
            Some(page) => {
                self.witness_time(witnessed)?;
                self.sweep_page(page)?
            }
            None => Ok(None),
        };
        Ok(swept.map(|cut| Swept { cut, next: self.database().next_expiry() }))
    }

    /// The cut that one page made, if it changed anything.
    fn sweep_page(&mut self, page: ExpiryPage) -> io::Result<Result<Option<Head>, SweepFailure>> {
        let order = match page.publish(|input| self.publish(input)) {
            Ok(result) => result?,
            Err(error) => return Ok(Err(SweepFailure::Database(error))),
        };
        let end = match order.unticketed() {
            Ok(Evidence::Applied { head, .. }) => PageEnd::Applied(head),
            Ok(Evidence::Validated { .. }) => PageEnd::Validated,
            Ok(Evidence::Unrecorded(reason) | Evidence::Refused(reason)) | Err(reason) => PageEnd::Refused(reason),
        };
        Ok(local_w29_step::swept_cut(end).map_err(SweepFailure::Refused))
    }

    pub fn pin_feed(&mut self, request: FeedPinRequest, principal: &[u8], terms: PinTerms, time: Timestamp)
        -> io::Result<Result<TimedCut, Anomaly>>
    {
        self.register(|db| db.pin_feed(request, principal, terms, time))
    }

    pub fn release_feed_pin(&mut self, client: u64, principal: &[u8], time: Timestamp)
        -> io::Result<Result<(), Anomaly>>
    {
        self.register(|db| db.release_feed_pin(client, principal, time))
    }

    /// Fold an externally witnessed lower bound. Commit timestamps never expire a hold.
    pub fn witness_time(&mut self, lower: Timestamp) -> io::Result<()> {
        self.ready()?;
        match &mut self.storage {
            Storage::Durable { journal, .. } => {
                journal.witness(WitnessedLower::from_persisted_widened(lower))?;
                journal.flush()
            }
            Storage::Memory(db) => {
                db.witness_time(lower);
                db.reclaim_expired_receipts();
                Ok(())
            }
        }
    }

    /// Fold the witness and fire every due deadline in one journal decision.
    /// Firing can change a slot without advancing the head position.
    pub fn fire_due_deadlines(&mut self, witnessed: Timestamp) -> io::Result<Result<(), Anomaly>> {
        self.ready()?;
        match &mut self.storage {
            Storage::Memory(db) => {
                let reply = db.fire_due_deadlines(witnessed);
                db.reclaim_expired_receipts();
                Ok(reply)
            }
            Storage::Durable { journal, .. } => {
                journal.witness(WitnessedLower::from_persisted_widened(witnessed))?;
                let reply = journal.fire()?;
                journal.finish_reply(reply)
            }
        }
    }

    /// Apply a window against the retained witness. Replay installs the
    /// resolved target and clamp even if the opening clock or policy changes.
    pub fn reclaim_window(&mut self, policy: crate::memory::RetentionPolicy) -> io::Result<Result<RaisedFloor<TimedCut>, Anomaly>> {
        self.ready()?;
        self.reclaim(self.database().retention_target(policy))
    }

    pub fn reclaim(&mut self, requested: Version) -> io::Result<Result<RaisedFloor<TimedCut>, Anomaly>> {
        self.ready()?;
        match &mut self.storage {
            Storage::Durable { journal, .. } => journal.collect(requested),
            Storage::Memory(db) => Ok(db.reclaim(requested)),
        }
    }

    pub fn enroll_cursor(&mut self, cursor: ChangeCursor, client: u64, principal: &[u8], time: Timestamp, account: Option<PinAccount>)
        -> io::Result<Result<CursorPin, Anomaly>>
    {
        self.register(|db| db.enroll_cursor(cursor, client, principal, time, account))
    }

    pub fn advance_cursor_pin(&mut self, pin: &mut CursorPin, cursor: ChangeCursor, time: Timestamp)
        -> io::Result<Result<(), Anomaly>>
    {
        let mut next = pin.stage_advance();
        let result = self.register(|db| db.advance_cursor_pin(&mut next, cursor, time))?;
        if result.is_ok() { *pin = next; }
        Ok(result)
    }

    pub fn release_cursor_pin(&mut self, pin: CursorPin, time: Timestamp) -> io::Result<Result<(), Anomaly>> {
        self.register(|db| db.release_cursor_pin(pin, time))
    }

    /// Settle the checkpoint name before discarding any WAL byte. A crash
    /// between the two publications leaves a valid, covered prefix.
    /// Sample the caller's Store clock after replacing both durable names.
    pub fn checkpoint(&mut self, now: impl FnOnce() -> Timestamp) -> io::Result<()> {
        self.ready()?;
        match &mut self.storage {
            Storage::Memory(_) => Err(io::ErrorKind::Unsupported.into()),
            Storage::Durable { journal, directory } => journal.checkpoint(directory, FORMAT, now),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::read::AnswerWitness;
    use rtdb_typed::{model::{ColumnDef, ColumnType, TableDef, TableName}, submit::Mutation};
    use rtdb_value::{coord::{DatabaseId, LogId}, retry_identity::RetryIdentity};

    const ID: [u8; 16] = [1; 16];
    const KEY: [u8; 32] = [9; 32];

    fn session(db: &mut LocalDatabase) -> &mut DurableSession<File> {
        let Storage::Durable { journal, .. } = &mut db.storage else { panic!("expected a directory") };
        journal
    }

    fn retry_key(tag: u8) -> RetryIdentity {
        let mut payload = [1; 16];
        payload[1] = tag;
        RetryIdentity::perpetual(payload).unwrap()
    }

    fn request() -> Submit {
        Submit {
            database_id: LogId::of(DatabaseId(ID)).bytes(), retry_key: retry_key(1),
            guards: vec![], alternative: None, within: None, fence_lineage: None, blinding: None,
            ops: vec![Mutation::Define(TableDef {
                table: TableName::new("app", "items").unwrap(),
                columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
                indexes: vec![], valid_mode: false.into(), expires: false, place_by: None, domain: None,
            })],
        }
    }

    fn submit(db: &mut LocalDatabase) -> Evidence {
        db.submit(&request(), [4; 32], &DecisionVisibility::unrestricted(), Timestamp(1)).unwrap().unwrap()
    }

    #[test]
    fn replies_belong_to_one_group_even_across_reopen_and_stationary_turns() -> io::Result<()> {
        type Reply = Result<Result<u64, bool>, ()>;
        let success: Reply = Ok(Ok(7));
        let recorded: Reply = Ok(Err(true));
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut local = LocalDatabase::create(&path, ID, KEY)?;
        let writer = session(&mut local);
        let before = writer.database().cut();
        assert!(writer.begin_group());
        let turn = writer.begin_reply()?;
        assert!(writer.witness(WitnessedLower::from_persisted_widened(Timestamp(17)))?);
        assert!(writer.defer(turn, success).is_err());
        writer.flush()?;
        assert_eq!(writer.sequence(), 1);
        assert_eq!(writer.database().cut(), before);
        assert!(writer.finish_reply(success).is_err());
        let stale = writer.begin_reply()?;
        let turn = writer.begin_reply()?;
        assert!(writer.defer(stale, success).is_err());
        let lost = writer.defer(turn, success)?;
        let turn = writer.begin_reply()?;
        let refusal = writer.defer(turn, recorded)?;
        let turn = writer.begin_reply()?;
        let prior = writer.defer(turn, success)?;
        let turn = writer.begin_reply()?;
        let foreign = writer.defer(turn, success)?;
        drop(lost);
        let first = writer.end_group()?;
        assert_eq!(first.release(refusal)?, recorded);
        assert!(writer.begin_group());
        let turn = writer.begin_reply()?;
        let same = writer.defer(turn, success)?;
        let second = writer.end_group()?;
        assert!(second.release(prior).is_err());
        assert_eq!(second.release(same)?, success);
        drop(local);

        let mut local = LocalDatabase::open(&path, ID, KEY, || Timestamp(100))?;
        let writer = session(&mut local);
        assert_eq!(writer.sequence(), 1);
        assert_eq!(writer.database().cut(), before);
        assert!(writer.begin_group());
        assert!(writer.end_group()?.release(foreign).is_err());
        assert!(writer.begin_group());
        let turn = writer.begin_reply()?;
        assert!(writer.witness(WitnessedLower::from_persisted_widened(Timestamp(19)))?);
        writer.flush()?;
        let pending = writer.defer(turn, recorded)?;
        writer.simulate_sync(0, true);
        assert!(writer.end_group().is_err());
        assert!(writer.stopped());
        assert!(!writer.begin_group());
        assert!(writer.begin_reply().is_err());
        assert!(writer.end_group().is_err());
        assert!(first.release(pending).is_err());
        drop(local);
        fs::remove_dir_all(path)
    }

    #[test]
    fn equal_database_and_cut_do_not_authorize_another_sessions_reply() -> io::Result<()> {
        let left_path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let right_path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut left = LocalDatabase::create(&left_path, ID, KEY)?;
        let mut right = LocalDatabase::create(&right_path, ID, KEY)?;
        assert_eq!(left.database().cut(), right.database().cut());
        assert!(session(&mut left).begin_group());
        assert!(session(&mut right).begin_group());
        let foreign = session(&mut left).begin_reply()?;
        let current = session(&mut right).begin_reply()?;
        assert!(session(&mut right).defer(foreign, ()).is_err());
        let pending = session(&mut right).defer(current, ())?;
        let completed = session(&mut left).end_group()?;
        assert!(completed.release(pending).is_err());
        drop(session(&mut right).end_group()?);
        drop((left, right));
        fs::remove_dir_all(left_path)?;
        fs::remove_dir_all(right_path)
    }

    #[test]
    fn only_a_detached_copy_can_add_a_child_to_a_journaled_database() -> io::Result<()> {
        use crate::memory::ForkShare;

        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut local = LocalDatabase::create(&path, ID, KEY)?;
        let branch = |db: &MemoryDatabase| db.fork([2; 16], db.cut().basis.position(), [7; 32], ForkShare::Branch(None));
        assert!(branch(local.database()).is_err());
        let _ = submit(&mut local);
        assert!(branch(local.database()).is_err());
        let snapshot = local.snapshot()?;
        let _child = branch(&snapshot).map_err(io::Error::other)?;
        local.checkpoint(|| Timestamp(3))?;
        drop(local);
        let reopened = LocalDatabase::open(&path, ID, KEY, || Timestamp(4))?;
        assert!(branch(reopened.database()).is_err());
        assert_eq!(reopened.database().cut(), snapshot.cut());
        drop(reopened);
        fs::remove_dir_all(path)
    }

    #[test]
    fn receipt_origin_rejects_another_database_or_forged_time() {
        let mut local = LocalDatabase::memory(ID, KEY);
        let Evidence::Applied { mut head, .. } = submit(&mut local) else { panic!("expected application") };
        assert_eq!(local.database().recorded_cut(head), Some(local.database().cut()));
        assert!(MemoryDatabase::create([2; 16], KEY).recorded_cut(head).is_none());
        let own = head.cut.log;
        head.cut.log = LogId::of(DatabaseId([2; 16]));
        assert!(local.database().recorded_cut(head).is_none());
        head.cut.log = own;
        head.time = Some(Timestamp(2));
        assert!(local.database().recorded_cut(head).is_none());
        head.time = None;
        assert!(local.database().recorded_cut(head).is_none());
    }

    #[test]
    fn one_expiry_turn_survives_wal_and_checkpoint_and_skips_a_renewal() -> io::Result<()> {
        use rtdb_typed::{model::Value, submit::{Instant, PutRow, Term, SWEEP_PAGE_SIZE}};
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(&path, ID, KEY)?;
        let mut schema = request();
        let [Mutation::Define(table)] = schema.ops.as_mut_slice() else { unreachable!() };
        table.expires = true;
        let name = table.table.clone();
        let put = |id, until| Mutation::Put {
            table: name.clone(),
            row: PutRow {
                bound_debits: Default::default(), id: vec![id], place: b"one".to_vec(),
                units: Default::default(), valid_from: None, valid_to: None, expires: Some(Instant::At(until)),
                columns: [("text".into(), Term::Value(Value::Utf8("due".into())))].into(),
            },
        };
        let scope = DecisionVisibility::unrestricted();
        for (i, body) in [
            schema,
            // One renewal leaves one more due row than a single page can hold.
            Submit { retry_key: retry_key(2), ops: (0..=SWEEP_PAGE_SIZE as u8 + 1).map(|id| put(id, 10)).collect(), ..request() },
            Submit { retry_key: retry_key(3), ops: vec![put(0, 20)], ..request() },
        ].iter().enumerate() {
            assert!(matches!(db.submit(body, [4; 32], &scope, Timestamp(i as i64 + 1))?, Ok(Evidence::Applied { .. })));
        }
        let idle = db.sweep_expired(Timestamp(9), [0; 24])?.unwrap();
        assert!(idle.cut.is_none());
        assert_eq!(idle.next, Some(Timestamp(10)));
        let first = db.sweep_expired(Timestamp(10), [4; 24])?.unwrap();
        assert!(first.cut.is_some());
        assert_eq!(first.next, Some(Timestamp(10)));
        drop(db);
        let mut db = LocalDatabase::open(&path, ID, KEY, || Timestamp(100))?;
        assert_eq!(db.sweep_expired(Timestamp(10), [5; 24])?.unwrap().next, Some(Timestamp(20)));
        db.checkpoint(|| Timestamp(100))?;
        drop(db);
        let mut db = LocalDatabase::open(&path, ID, KEY, || Timestamp(100))?;
        assert_eq!(db.snapshot()?.next_expiry(), Some(Timestamp(20)));
        assert!(db.sweep_expired(Timestamp(19), [6; 24])?.unwrap().cut.is_none());
        assert_eq!(db.sweep_expired(Timestamp(20), [7; 24])?.unwrap().next, None);
        drop(db);
        fs::remove_dir_all(path)
    }

    #[test]
    fn mixed_retry_compares_the_terminal_suffix_after_reopen() -> io::Result<()> {
        use rtdb_typed::submit::{EraseUnits, HistoryWindow, WindowSide};
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(&path, ID, KEY)?;
        let mut input = request();
        input.within = Some(HistoryWindow::Before(Timestamp(10)));
        input.ops.insert(0, Mutation::Erase(EraseUnits {
            units: [b"unit/subject".to_vec()].into(), permit: [1; 32], hold: None, requested_at: None,
        }));
        let issue = |db: &mut LocalDatabase, body: &Submit| {
            db.submit(body, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(10))
        };
        let decided = Ok(Evidence::Refused(Refusal::OutsideWindow(WindowSide::Late)));
        assert_eq!(issue(&mut db, &input)?, decided);
        let cut = db.snapshot()?.cut();
        drop(db);
        let mut reopened = LocalDatabase::open(&path, ID, KEY, || Timestamp(100))?;
        input.ops.swap(0, 1);
        assert_eq!(issue(&mut reopened, &input)?, decided);
        reopened.checkpoint(|| Timestamp(100))?;
        drop(reopened);
        let mut reopened = LocalDatabase::open(&path, ID, KEY, || Timestamp(100))?;
        assert_eq!(issue(&mut reopened, &input)?, decided);
        input.ops.pop();
        assert_eq!(issue(&mut reopened, &input)?, Err(Refusal::KeyConflict));
        assert_eq!(reopened.snapshot()?.cut(), cut);
        drop(reopened);
        fs::remove_dir_all(path)
    }

    #[test]
    fn memory_wal_and_checkpoint_retain_the_same_cut_and_retry() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        assert!(LocalDatabase::open(&path, ID, KEY, || Timestamp(100)).is_err());
        let mut db = LocalDatabase::create(&path, ID, KEY)?;
        assert!(LocalDatabase::create(&path, ID, KEY).is_err());
        assert!(LocalDatabase::open(&path, ID, KEY, || Timestamp(100)).is_err());
        let mut memory = LocalDatabase::memory(ID, KEY);
        let _ = submit(&mut memory);
        let _ = submit(&mut db);
        let cut = memory.snapshot()?.cut();
        assert_eq!(cut.basis.version(), Version(1));
        assert_eq!(db.snapshot()?.cut(), cut);
        drop(db);
        let wal = path.join("wal");
        let prefix = fs::read(&wal)?;
        OpenOptions::new().append(true).open(&wal)?.write_all(&[1, 2, 3])?;
        assert!(LocalDatabase::open(&path, [2; 16], KEY, || Timestamp(100)).is_err());
        assert!(LocalDatabase::open(&path, ID, [8; 32], || Timestamp(100)).is_err());
        let mut db = LocalDatabase::open(&path, ID, KEY, || Timestamp(100))?;
        assert_eq!(fs::read(&wal)?, prefix);
        assert_eq!(db.snapshot()?.cut(), cut);
        let raised = db.reclaim(Version(1))?.unwrap();
        assert_eq!(raised.floor, cut);
        assert!(raised.clamp.is_none());
        let prefix = fs::read(&wal)?;
        db.checkpoint(|| Timestamp(100))?;
        drop(db);
        // Crash after checkpoint publication but before WAL replacement.
        fs::write(&wal, prefix)?;
        let mut db = LocalDatabase::open(&path, ID, KEY, || Timestamp(100))?;
        assert_eq!(fs::metadata(&wal)?.len(), 0);
        let _ = submit(&mut db);
        assert_eq!(db.snapshot()?.cut(), cut);
        drop(db);
        assert_eq!(LocalDatabase::open(&path, ID, KEY, || Timestamp(100))?.snapshot()?.cut(), cut);
        fs::remove_dir_all(path)
    }

    #[test]
    fn live_and_replayed_projections_share_sequence_cut_and_disposition() -> io::Result<()> {
        use crate::durable::{Installed, Recovery, SubmissionKind, Transition};

        struct Seen {
            steps: Vec<(Transition, Option<SubmissionKind>)>,
        }
        impl Recovery for Seen {
            type Error = io::Error;
            fn project(&mut self, db: &MemoryDatabase, step: Transition, effect: Installed, host: &[u8]) -> io::Result<()> {
                assert_eq!(step.after(), db.cut());
                let kind = match effect {
                    Installed::Submission { decision, .. } => {
                        assert_eq!(host, b"custody");
                        assert_eq!(decision.cut(), step.after());
                        assert_eq!(db.recorded_cut(decision.record().head()), Some(step.after()));
                        Some(decision.kind())
                    }
                    Installed::Stationary => {
                        assert!(host.is_empty());
                        None
                    }
                    _ => panic!("unexpected recovered decision"),
                };
                self.steps.push((step, kind));
                Ok(())
            }
        }

        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut local = LocalDatabase::create(&path, ID, KEY)?;
        let before = local.database().cut();
        let request = request();
        let visibility = DecisionVisibility::unrestricted();
        let fresh = request.prepare_local(false, false).unwrap();
        let writer = session(&mut local);
        let input = LocalSubmission {
            authority: crate::memory::family::register::Mutation::Standalone,
            predecessor: before, prepared: &fresh, principal: [4; 32], visibility: &visibility,
            stamp: Timestamp(10), witness: None, cover: None, lease: None, epochs: None,
        };
        let applied = writer.submit(input, |decision| Ok(Projection {
            retention: crate::memory::RetentionPolicy::Keep,
            metadata: b"custody".to_vec(),
            value: decision.kind(),
        }))?.expect("no epoch premise");
        let (kind, _) = applied.projection.expect("first submission");
        assert_eq!(kind, SubmissionKind::Applied { erased: false });
        assert_eq!(applied.transition.before(), before);
        assert_eq!(applied.transition.sequence(), Some(1));
        let current = writer.database().cut();
        assert_eq!(applied.transition.after(), current);

        // A replay carries a pending clock with no fresh submission frame.
        writer.witness(WitnessedLower::from_persisted_widened(Timestamp(17)))?;
        let replay = request.prepare_local(false, true).unwrap();
        let input = LocalSubmission {
            authority: crate::memory::family::register::Mutation::Standalone,
            predecessor: current, prepared: &replay, principal: [4; 32], visibility: &visibility,
            stamp: Timestamp(17), witness: None, cover: None, lease: None, epochs: None,
        };
        let retry = writer.submit::<()>(input, |_| panic!("duplicate projection"))?
            .expect("no epoch premise");
        assert!(retry.projection.is_none());
        assert_eq!(retry.transition.sequence(), Some(2));
        assert_eq!(retry.transition.before(), current);
        assert_eq!(retry.transition.after(), current);
        drop(local);

        let directory = Locked::acquire(&path, false)?;
        let bytes = fs::read(directory.root.join("checkpoint.bin"))?;
        let restored = Restored::read(FORMAT, &bytes, Opening::Independent { id: ID, key: KEY })?;
        let mut seen = Seen { steps: Vec::new() };
        let file = OpenOptions::new().read(true).write(true).open(directory.root.join("wal"))?;
        let length = file.metadata()?.len();
        let reopened = restored.recover(&directory, file, length, &mut seen, || Timestamp(100))?;
        assert_eq!(reopened.sequence(), 2);
        assert_eq!(seen.steps, vec![(applied.transition, Some(kind)), (retry.transition, None)]);
        drop(reopened);
        drop(directory);
        fs::remove_dir_all(path)
    }

    #[test]
    fn replay_preparation_never_admits_a_fresh_slot_and_the_host_cannot_publish_half_a_turn() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut local = LocalDatabase::create(&path, ID, KEY)?;
        let original = local.database().cut();
        let request = request();
        let visibility = DecisionVisibility::unrestricted();
        let writer = session(&mut local);
        let replay = request.prepare_local(false, true).unwrap();
        let input = LocalSubmission {
            authority: crate::memory::family::register::Mutation::Standalone,
            predecessor: original, prepared: &replay, principal: [4; 32], visibility: &visibility,
            stamp: Timestamp(10), witness: None, cover: None, lease: None, epochs: None,
        };
        let rejected = writer.submit::<()>(input, |_| panic!("unadmitted turn"))?
            .expect("no epoch premise");
        assert!(matches!(rejected.answer, SubmitOrder::Refused(Refusal::EvidenceUnavailable)));
        assert_eq!(writer.sequence(), 0);
        let fresh = request.prepare_local(false, false).unwrap();
        let input = LocalSubmission {
            authority: crate::memory::family::register::Mutation::Standalone,
            predecessor: original, prepared: &fresh, principal: [4; 32], visibility: &visibility,
            stamp: Timestamp(10), witness: None, cover: None, lease: None, epochs: None,
        };
        let mut unrelated = MemoryDatabase::create([7; 16], KEY);
        let wrong_predecessor = LocalSubmission {
            authority: crate::memory::family::register::Mutation::Standalone,
            predecessor: original, prepared: &fresh, principal: [4; 32], visibility: &visibility,
            stamp: Timestamp(10), witness: None, cover: None, lease: None, epochs: None,
        };
        let before = unrelated.cut();
        assert!(matches!(wrong_predecessor.order(&mut unrelated),
            Ok((SubmitOrder::Refused(Refusal::EvidenceUnavailable), None))));
        assert_eq!(unrelated.cut(), before);
        let failed = writer.submit::<()>(input, |decision| {
            assert_eq!(decision.record().head().cut.through, Version(1));
            Err(io::Error::other("projection cancelled"))
        });
        assert!(failed.is_err());
        assert_eq!(writer.sequence(), 0);
        assert_eq!(local.database().cut(), original);
        let applied = submit(&mut local);
        drop(local);
        let mut reopened = LocalDatabase::open(&path, ID, KEY, || Timestamp(100))?;
        assert_eq!(submit(&mut reopened), applied);
        assert_eq!(session(&mut reopened).sequence(), 1);
        drop(reopened);
        fs::remove_dir_all(path)
    }

    #[test]
    fn a_clock_entry_keeps_no_row_image_and_retries_with_no_change_do_not_write() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(&path, ID, KEY)?;
        let _ = submit(&mut db);
        let wal = path.join("wal");
        let complete = fs::read(&wal)?;
        let _ = submit(&mut db);
        assert_eq!(fs::read(&wal)?, complete);
        db.checkpoint(|| Timestamp(100))?;
        db.witness_time(Timestamp(17))?;
        let witness = fs::read(&wal)?;
        assert!(!witness.is_empty());
        assert!(!witness.windows(5).any(|bytes| bytes == b"items"));
        db.witness_time(Timestamp(16))?;
        assert_eq!(fs::read(&wal)?, witness);
        let snapshot = db.snapshot()?.export_full_snapshot_bytes().map_err(io::Error::other)?;
        assert!(witness.len() < snapshot.len());
        drop(db);
        let reopened = LocalDatabase::open(&path, ID, KEY, || Timestamp(100))?;
        assert_eq!(reopened.snapshot()?.export_full_snapshot_bytes().map_err(io::Error::other)?, snapshot);
        drop(reopened);
        fs::remove_dir_all(path)
    }

    #[test]
    fn a_failed_stationary_barrier_fences_the_writer_and_its_handles() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(&path, ID, KEY)?;
        let _ = submit(&mut db);
        session(&mut db).simulate_sync(1, true);
        assert!(db.witness_time(Timestamp(10)).is_err());
        assert!(db.snapshot().is_err());
        assert!(db.erase_status(&[0; 16]).is_err());
        assert!(db.witness_time(Timestamp(11)).is_err());
        assert!(db.checkpoint(|| Timestamp(100)).is_err());
        drop(db);
        let mut reopened = LocalDatabase::open(&path, ID, KEY, || Timestamp(100))?;
        reopened.witness_time(Timestamp(11))?;
        assert_eq!(reopened.snapshot()?.storage_witness(), Some(Timestamp(11)));
        drop(reopened);
        fs::remove_dir_all(path)
    }

    #[test]
    fn witnessed_windows_agree_in_memory_and_across_journal_and_checkpoint() -> io::Result<()> {
        use crate::memory::{CollectionPace, RetentionPolicy};
        use rtdb_history::history_pin::{FloorClamp, FloorHolder};
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let policy = RetentionPolicy::Window { micros: 10, pace: CollectionPace::Through };
        for mut db in [LocalDatabase::memory(ID, KEY), LocalDatabase::create(&path, ID, KEY)?] {
            db.witness_time(Timestamp(0))?;
            let _ = submit(&mut db);
            let cursor = ChangeCursor::Commit(Version(1));
            let pin = db.enroll_cursor(cursor, 3, b"reader", Timestamp(2), None)?.unwrap();
            db.witness_time(Timestamp(10))?;
            assert_eq!(db.reclaim_window(policy)?.unwrap().floor.basis.version(), Version(0));
            db.witness_time(Timestamp(12))?;
            let raised = db.reclaim_window(policy)?.unwrap();
            assert_eq!(raised.floor.basis.version(), Version(1));
            assert_eq!(raised.clamp, Some(FloorClamp { holder: FloorHolder::Hold, at: 1 }));
            assert_eq!(db.snapshot()?.retention_target(policy), pin.enrollment());
        }
        let mut db = LocalDatabase::open(&path, ID, KEY, || Timestamp(0))?;
        assert_eq!(db.snapshot()?.retained_floor(), Version(1));
        assert_eq!(db.snapshot()?.storage_witness(), Some(Timestamp(12)));
        db.checkpoint(|| Timestamp(12))?;
        drop(db);
        let mut db = LocalDatabase::open(&path, ID, KEY, || Timestamp(0))?;
        assert_eq!(db.reclaim_window(policy)?.unwrap().clamp, Some(FloorClamp { holder: FloorHolder::Hold, at: 1 }));
        drop(db);
        fs::remove_dir_all(path)
    }

    #[test]
    fn cursor_clamp_survives_reopen_until_the_same_enrollment_is_released() -> io::Result<()> {
        use rtdb_history::history_pin::{FloorClamp, FloorHolder};
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(&path, ID, KEY)?;
        let _ = submit(&mut db);
        let cursor = ChangeCursor::Commit(Version(1));
        let pin = db.enroll_cursor(cursor, 3, b"reader", Timestamp(2), None)?.unwrap();
        let enrolled = pin.enrollment();
        let expected = Some(FloorClamp { holder: FloorHolder::Hold, at: 1 });
        assert_eq!(db.reclaim(enrolled)?.unwrap().clamp, expected);
        db.checkpoint(|| Timestamp(100))?;
        drop(db);
        let mut db = LocalDatabase::open(&path, ID, KEY, || Timestamp(100))?;
        let mut replay = db.enroll_cursor(cursor, 3, b"reader", Timestamp(3), None)?.unwrap();
        assert_eq!(replay.enrollment(), enrolled);
        assert!(db.advance_cursor_pin(&mut replay, ChangeCursor::Commit(Version(0)), Timestamp(3))?.is_err());
        assert_eq!(replay.enrollment(), enrolled);
        assert_eq!(db.reclaim(enrolled)?.unwrap().clamp, expected);
        db.release_cursor_pin(replay, Timestamp(4))?.unwrap();
        assert_eq!(db.reclaim(enrolled)?.unwrap().clamp, None);
        drop(db);
        fs::remove_dir_all(path)
    }

    fn complete<F: std::future::Future>(future: F) -> F::Output {
        use std::{future::Future, pin::pin, task::{Context, Poll, Waker}};
        match pin!(future).as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("the memory source has no outstanding effects"),
        }
    }

    #[test]
    fn recorded_answer_guards_survive_wal_replay_and_checkpoint() -> io::Result<()> {
        use rtdb_typed::{
            filter::{Predicate, ValidSelect}, model::Value, query::Shape, submit::{PutRow, Term},
        };
        let table = TableName::new("app", "items").unwrap();
        let queries = [Query {
            predicate: Predicate {
                table: table.clone(), places: [b"one".to_vec()].into(), families: Default::default(),
                valid: ValidSelect::All, filter: None,
            },
            shape: Shape::Count, staged: Default::default(), section_after: None,
        }];
        for checkpoint in [false, true] {
            let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
            let mut db = LocalDatabase::create(&path, ID, KEY)?;
            assert!(matches!(submit(&mut db), Evidence::Applied { .. }));
            db.checkpoint(|| Timestamp(100))?;
            let scope = ReaderScope::Unrestricted;
            let inline = ReadOptions { witness: AnswerWitness::Inline, ..Default::default() };
            let writer = session(&mut db);
            assert!(complete(writer.database().read(&queries, None, &scope, 1 << 20, Timestamp(2), None)).is_err());
            assert!(writer.begin_group());
            assert!(complete(writer.read_with_options(
                &queries, None, &scope, 1 << 20, ReadOptions::default(), Timestamp(2), None,
            )).is_err());
            drop(writer.end_group()?);
            let page = complete(db.read_with_options(&queries, None, &scope, 1 << 20, inline, Timestamp(2), None))?.unwrap();
            assert!(matches!(db.admit_read(&page)?.unwrap(), LocalRead::Durable(receipt) if receipt.cut() == page.cut));
            let detached = db.snapshot()?;
            assert_eq!(detached.admit_read(&page).unwrap().cut(), page.cut);
            assert!(page.recorded_answers.is_empty());
            assert_eq!(fs::metadata(path.join("wal"))?.len(), 0);
            let page = complete(db.read(&queries, None, &scope, 1 << 20, Timestamp(2), None))?.unwrap();
            let answer = page.recorded_answers.into_iter().next().flatten().unwrap();
            assert!(fs::metadata(path.join("wal"))?.len() > 0);
            if checkpoint { db.checkpoint(|| Timestamp(100))?; }
            drop(db);
            let mut db = LocalDatabase::open(&path, ID, KEY, || Timestamp(100))?;
            assert_eq!(db.snapshot()?.cut(), page.cut);
            let guarded = Submit {
                retry_key: retry_key(2), guards: vec![answer.guard()],
                ops: vec![Mutation::Put { table: table.clone(), row: PutRow {
                    bound_debits: Default::default(), id: vec![1], place: b"one".to_vec(),
                    units: Default::default(), valid_from: None, valid_to: None, expires: None,
                    columns: [("text".into(), Term::Value(Value::Utf8("first".into())))].into(),
                } }],
                ..request()
            };
            let decision = db.submit(&guarded, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(3))?.unwrap();
            assert!(matches!(decision, Evidence::Applied { .. }));
            let writer = session(&mut db);
            writer.simulate_sync(0, true);
            assert!(complete(writer.read_with_options(
                &queries, None, &scope, 1 << 20, ReadOptions::default(), Timestamp(4), None,
            )).is_err());
            assert!(writer.stopped());
            drop(db);
            fs::remove_dir_all(path)?;
        }
        Ok(())
    }

    #[test]
    fn in_place_deadline_firing_survives_reopen_without_a_new_commit() -> io::Result<()> {
        use rtdb_history::row_deadline::{Edit, RowRange};
        use rtdb_typed::{model::Value, submit::{Key, PutRow, RowDeadlineAddress, RowDeadlineEdit, Term}};
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(&path, ID, KEY)?;
        let _ = submit(&mut db);
        let table = TableName::new("app", "items").unwrap();
        let reference = table.table_ref();
        let request = Submit {
            retry_key: retry_key(2),
            ops: vec![
                Mutation::Put { table, row: PutRow {
                    bound_debits: Default::default(), id: vec![1], place: b"one".to_vec(),
                    units: Default::default(), valid_from: None, valid_to: None, expires: None,
                    columns: [("text".into(), Term::Value(Value::Utf8("due".into())))].into(),
                } },
                Mutation::RowDeadline(RowDeadlineEdit {
                    address: RowDeadlineAddress {
                        key: Key { table: reference.clone(), bytes: rtdb_value::place::row_key(b"one", &[1]).into() },
                        role: "expire".into(),
                    },
                    edit: Edit::Set { at_micros: 4 },
                }),
            ],
            ..request()
        };
        let Evidence::Applied { row_deadlines, .. } = db.submit(
            &request, [4; 32], &DecisionVisibility::unrestricted(), Timestamp(2),
        )?.unwrap() else { panic!("expected armed deadline") };
        let event = row_deadlines[0].armed.unwrap().event_id;
        let cut = db.snapshot()?.cut();
        db.checkpoint(|| Timestamp(100))?;
        db.fire_due_deadlines(Timestamp(4))?.unwrap();
        drop(db);
        let db = LocalDatabase::open(&path, ID, KEY, || Timestamp(100))?;
        let read = db.snapshot()?;
        assert_eq!(read.cut(), cut);
        let rows = RowRange { table: Some(&reference), start: &[], end: None };
        let fired = read.fired_deadlines(rows, None, 1).unwrap();
        assert_eq!(fired[0].slot.armed.event_id, event);
        assert_eq!(fired[0].slot.fired_at_micros, 4);
        drop(db);
        fs::remove_dir_all(path)
    }

    #[test]
    fn purge_waits_for_both_files_even_after_wal_replay() -> io::Result<()> {
        use rtdb_typed::{model::Value, purge::ErasureState, submit::{EraseUnits, PutRow, Term}};
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(&path, ID, KEY)?;
        let _ = submit(&mut db);
        let units = std::collections::BTreeSet::from([b"unit/person".to_vec()]);
        let put = Mutation::Put {
            table: TableName::new("app", "items").unwrap(),
            row: PutRow {
                bound_debits: Default::default(), id: vec![1], place: b"one".to_vec(),
                units: units.clone(), valid_from: None, valid_to: None, expires: None,
                columns: [("text".into(), Term::Value(Value::Utf8("person".into())))].into(),
            },
        };
        let visibility = DecisionVisibility::unrestricted();
        db.submit(&Submit { retry_key: retry_key(2), ops: vec![put], ..request() }, [4; 32], &visibility, Timestamp(2))?.unwrap();
        db.checkpoint(|| Timestamp(100))?;
        let erase = Mutation::Erase(EraseUnits { units, permit: [1; 32], hold: None, requested_at: None });
        let Evidence::Applied { erasures, .. } = db.submit(
            &Submit { retry_key: retry_key(3), ops: vec![erase], ..request() }, [4; 32], &visibility, Timestamp(3),
        )?.unwrap() else { panic!("erase should apply") };
        let id = &erasures[0];
        let head = db.snapshot()?.cut().basis.version();
        db.reclaim(head)?.unwrap();
        assert!(matches!(db.snapshot()?.erase_status(id).unwrap(), ErasureState::Purged { .. }));
        assert!(matches!(db.erase_status(id)?.unwrap(), ErasureState::Pending { .. }));
        drop(db);
        let mut db = LocalDatabase::open(&path, ID, KEY, || Timestamp(100))?;
        assert!(matches!(db.erase_status(id)?.unwrap(), ErasureState::Pending { .. }));
        db.checkpoint(|| Timestamp(100))?;
        let published = db.erase_status(id)?.unwrap();
        let ErasureState::Purged { observed, evidence, .. } = &published else { panic!("both files are clean") };
        assert_eq!(*observed, Timestamp(100));
        assert_eq!(evidence.record_at(), Some(Timestamp(100)));
        drop(db);
        let db = LocalDatabase::open(&path, ID, KEY, || panic!("the WAL already dated the barrier"))?;
        assert_eq!(db.erase_status(id)?.unwrap(), published);
        // Recreate the crash window after WAL replacement and before the
        // barrier witness reached disk. No subsequent user write is present.
        drop(db);
        let wal = path.join("wal");
        let file = OpenOptions::new().write(true).open(&wal)?;
        file.set_len(file.metadata()?.len() - 1)?;
        file.sync_all()?;
        drop(file);
        let mut db = LocalDatabase::open(&path, ID, KEY, || Timestamp(200))?;
        let repaired = db.erase_status(id)?.unwrap();
        assert!(matches!(&repaired, ErasureState::Purged { observed: Timestamp(200), .. }));
        db.checkpoint(|| panic!("an older receipt must not be redated"))?;
        drop(db);
        let db = LocalDatabase::open(&path, ID, KEY, || panic!("the checkpoint retained the original date"))?;
        assert_eq!(db.erase_status(id)?.unwrap(), repaired);
        drop(db);
        fs::remove_dir_all(path)
    }

    #[test]
    fn corrupt_frames_and_missing_files_are_never_reset() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(&path, ID, KEY)?;
        let _ = submit(&mut db);
        drop(db);
        let wal = path.join("wal");
        let mut bytes = fs::read(&wal)?;
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(&wal, &bytes)?;
        assert!(LocalDatabase::open(&path, ID, KEY, || Timestamp(100)).is_err());
        assert_eq!(fs::read(&wal)?, bytes);
        fs::remove_file(wal)?;
        assert!(LocalDatabase::open(&path, ID, KEY, || Timestamp(100)).is_err());
        fs::remove_file(path.join("checkpoint.bin"))?;
        assert!(LocalDatabase::open(&path, ID, KEY, || Timestamp(100)).is_err());
        fs::remove_dir_all(path)
    }
}
