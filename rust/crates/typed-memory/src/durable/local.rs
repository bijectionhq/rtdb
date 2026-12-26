//! Single-process RTDB. No background task, network, clock or implicit retention policy.
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

use rtdb_history::history_pin::{FeedPinRequest, PinAccount, PinTerms, RaisedFloor};
use rtdb_typed::{
    changes::ChangeCursor, generation_floor::GenerationLease, query::Query, reservation::Order, read::{AnswerWitness, ReadRefusal, WorkClock},
    submit::{Evidence, Refusal, Submit},
};
use rtdb_value::{
    coord::{TimedCut, Version}, error::Anomaly, hash::Digest,
    labels::{DecisionVisibility, ReaderScope}, timestamp::Timestamp,
};
use sha2::{Digest as _, Sha256};

use super::{Checkpoint, Directory, Stamp, invalid, wal::{Log, Medium, Stop}};
use crate::memory::{CursorPin, MemoryDatabase, MemoryRead, ReadOptions, SubmitOrder};

const FORMAT: &[u8; 8] = b"RTDBWAL1";

impl Medium for File {
    type Error = io::Error;

    fn append(&mut self, bytes: &[u8]) -> io::Result<()> { self.write_all(bytes) }
    fn barrier(&mut self) -> io::Result<()> { self.sync_all() }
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
        options.mode(0o600);
    }
    options.open(path)
}

impl Locked {
    fn acquire(dir: &Path, create: bool) -> io::Result<Self> {
        let root = dir.canonicalize()?;
        let path = root.join("lock");
        let lock = if create { private_file(&path)? } else { OpenOptions::new().read(true).write(true).open(path)? };
        lock.try_lock().map_err(io::Error::from)?;
        Ok(Self { root, _lock: lock })
    }

    fn save(&self, database: &MemoryDatabase, sequence: u64) -> io::Result<()> {
        let image = database.export_full_snapshot_bytes().map_err(io::Error::other)?;
        self.install(FORMAT, Checkpoint {
            database: database.cut().basis.database_id(),
            host_key: [0; 32],
            metadata: &sequence.to_le_bytes(),
            image: &image,
        })
    }
}

impl Directory for Locked {
    type File = File;

    fn sync_directory(&self) -> io::Result<()> { File::open(&self.root)?.sync_all() }

    fn position(&self, file: &mut File, offset: u64) -> io::Result<()> {
        file.seek(SeekFrom::Start(offset)).map(drop)
    }

    fn replace(&self, name: &str, write: impl FnOnce(&mut File) -> io::Result<()>) -> io::Result<File> {
        let staging = self.root.join(format!("{name}.tmp"));
        match fs::remove_file(&staging) {
            Ok(()) => (),
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(e),
        }
        let mut file = private_file(&staging)?;
        write(&mut file)?;
        file.sync_all()?;
        fs::rename(staging, self.root.join(name))?;
        self.sync_directory()?;
        Ok(file)
    }
}

struct Writer {
    log: Log<File>,
    directory: Locked,
}

fn stamp(database: &MemoryDatabase, image: &[u8]) -> Stamp {
    Stamp { position: database.cut().basis.version().0, digest: Sha256::digest(image).into() }
}

impl Writer {
    fn publish(&mut self, current: &mut MemoryDatabase, candidate: MemoryDatabase) -> io::Result<()> {
        let image = candidate.export_full_snapshot_bytes().map_err(io::Error::other)?;
        self.log.decide(stamp(&candidate, &image), &image).map_err(|reason| match reason {
            Stop::File(error) => error,
            Stop::Exhausted => io::Error::other("WAL sequence exhausted"),
            Stop::Stopped | Stop::Injected => io::Error::other("WAL stopped"),
        })?;
        *current = candidate;
        Ok(())
    }
}

/// An isolated writer. Durable decisions log a complete authenticated image
/// before publishing it. Use for small databases and checkpoint regularly.
/// A failed barrier leaves the outcome uncertain and requires a fresh open.
pub struct LocalDatabase {
    database: MemoryDatabase,
    writer: Option<Writer>,
}

impl LocalDatabase {
    pub fn memory(id: [u8; 16], key: [u8; 32]) -> Self {
        Self { database: MemoryDatabase::create(id, key), writer: None }
    }

    /// Create a new directory under an existing parent. Never initialize on open.
    pub fn create(dir: impl AsRef<Path>, id: [u8; 16], key: [u8; 32]) -> io::Result<Self> {
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(dir.as_ref())?;
        let directory = Locked::acquire(dir.as_ref(), true)?;
        File::open(directory.root.parent().ok_or(io::ErrorKind::InvalidInput)?)?.sync_all()?;
        let database = MemoryDatabase::create(id, key);
        let file = private_file(&directory.root.join("wal"))?;
        file.sync_all()?;
        directory.sync_directory()?;
        directory.save(&database, 0)?;
        Ok(Self { database, writer: Some(Writer { log: Log::opened(file, 0), directory }) })
    }

    pub fn open(dir: impl AsRef<Path>, id: [u8; 16], key: [u8; 32]) -> io::Result<Self> {
        let directory = Locked::acquire(dir.as_ref(), false)?;
        let bytes = fs::read(directory.root.join("checkpoint.bin"))?;
        let checkpoint = Checkpoint::read(FORMAT, &bytes)?;
        require!(checkpoint.database == id && checkpoint.host_key == [0; 32], "wrong local database");
        let sequence = u64::from_le_bytes(checkpoint.metadata.try_into().map_err(|_| invalid("invalid sequence"))?);
        let decode = |image: &[u8]| -> io::Result<MemoryDatabase> {
            let database = MemoryDatabase::from_full_snapshot_bytes(key, image).map_err(io::Error::other)?;
            require!(database.cut().basis.database_id() == id, "wrong local image");
            Ok(database)
        };
        let mut database = decode(checkpoint.image)?;
        let file = OpenOptions::new().read(true).write(true).open(directory.root.join("wal"))?;
        let length = file.metadata()?.len();
        let log = directory.recover::<io::Error>(file, length, sequence, |image| {
            let next = decode(image)?;
            require!(next.cut().basis.version() >= database.cut().basis.version(), "regressing WAL");
            database = next;
            Ok(stamp(&database, image))
        })?;
        Ok(Self { database, writer: Some(Writer { log, directory }) })
    }

    fn ready(&self) -> io::Result<()> {
        if self.writer.as_ref().is_some_and(|writer| writer.log.stopped()) {
            return Err(io::Error::other("uncertain write, reopen local database"));
        }
        Ok(())
    }

    /// Detached snapshots permit all native read APIs without exposing the live writer.
    /// Answers recorded on this copy belong to it alone. Use [`Self::read`] for
    /// observations that a later submission on this writer can present.
    pub fn snapshot(&self) -> io::Result<MemoryDatabase> {
        self.ready()?;
        Ok(self.database.fork_snapshot())
    }

    fn decide<T>(&mut self, apply: impl FnOnce(&mut MemoryDatabase) -> T) -> io::Result<T> {
        self.ready()?;
        let Some(writer) = &mut self.writer else { return Ok(apply(&mut self.database)) };
        let mut candidate = self.database.fork_snapshot();
        let answer = apply(&mut candidate);
        writer.publish(&mut self.database, candidate)?;
        Ok(answer)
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
        if let Some(writer) = &mut self.writer && options.witness == AnswerWitness::Recorded {
            let candidate = self.database.fork_snapshot();
            let result = candidate.read_with_options(queries, at, scope, budget, options, now, clock).await;
            if let Ok(read) = &result
                && (read.recorded_answers.iter().any(Option::is_some)
                    || read.fuse_records.values().flatten().any(Option::is_some))
            {
                writer.publish(&mut self.database, candidate)?;
            }
            return Ok(result);
        }
        Ok(self.database.read_with_options(queries, at, scope, budget, options, now, clock).await)
    }

    /// The outer error is storage. The inner outcome is exactly the native judge's,
    /// including refusals which may have installed a retry receipt.
    pub fn submit(&mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility, time: Timestamp)
        -> io::Result<Result<Evidence, Refusal>>
    {
        self.decide(|db| db.submit(request, principal, visibility, time))
    }

    /// Submit with custody evidence issued for this database. The lease and the
    /// mutation are judged in the same transition, including recorded refusals.
    pub fn submit_with_lease(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionVisibility,
        time: Timestamp, lease: &GenerationLease,
    ) -> io::Result<SubmitOrder> {
        self.decide(|db| db.submit_ordered_with_erasure(
            request, principal, visibility, time, &Order::default(), None, Some(lease),
        ))
    }

    pub fn pin_feed(&mut self, request: FeedPinRequest, principal: &[u8], terms: PinTerms, time: Timestamp)
        -> io::Result<Result<TimedCut, Anomaly>>
    {
        self.decide(|db| db.pin_feed(request, principal, terms, time))
    }

    pub fn release_feed_pin(&mut self, client: u64, principal: &[u8], time: Timestamp)
        -> io::Result<Result<(), Anomaly>>
    {
        self.decide(|db| db.release_feed_pin(client, principal, time))
    }

    /// Fold an externally witnessed lower bound. Commit timestamps never expire a hold.
    pub fn witness_time(&mut self, lower: Timestamp) -> io::Result<()> {
        self.decide(|db| db.witness_time(lower))
    }

    /// Fold the witness and fire every due deadline in one journal decision.
    /// Firing can change a slot without advancing the head position.
    pub fn fire_due_deadlines(&mut self, witnessed: Timestamp) -> io::Result<Result<(), Anomaly>> {
        self.decide(|db| db.fire_due_deadlines(witnessed))
    }

    pub fn reclaim(&mut self, requested: Version) -> io::Result<Result<RaisedFloor<TimedCut>, Anomaly>> {
        self.decide(|db| db.reclaim(requested))
    }

    pub fn enroll_cursor(&mut self, cursor: ChangeCursor, client: u64, principal: &[u8], time: Timestamp, account: Option<PinAccount>)
        -> io::Result<Result<CursorPin, Anomaly>>
    {
        self.decide(|db| db.enroll_cursor(cursor, client, principal, time, account))
    }

    pub fn advance_cursor_pin(&mut self, pin: &mut CursorPin, cursor: ChangeCursor, time: Timestamp)
        -> io::Result<Result<(), Anomaly>>
    {
        let mut next = pin.stage_advance();
        let result = self.decide(|db| db.advance_cursor_pin(&mut next, cursor, time))?;
        if result.is_ok() { *pin = next; }
        Ok(result)
    }

    pub fn release_cursor_pin(&mut self, pin: CursorPin, time: Timestamp) -> io::Result<Result<(), Anomaly>> {
        self.decide(|db| db.release_cursor_pin(pin, time))
    }

    /// Settle the checkpoint name before discarding any WAL byte. A crash
    /// between the two publications leaves a valid, covered prefix.
    pub fn checkpoint(&mut self) -> io::Result<()> {
        self.ready()?;
        let Some(writer) = &mut self.writer else { return Err(io::ErrorKind::Unsupported.into()) };
        let sequence = writer.log.sequence();
        writer.log.stop();
        writer.directory.save(&self.database, sequence)?;
        let file = writer.directory.replace("wal", |_| Ok(()))?;
        writer.log = Log::opened(file, sequence);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::{model::{ColumnDef, ColumnType, TableDef, TableName}, submit::Mutation};
    use rtdb_value::{coord::{DatabaseId, LogId}, retry_identity::RetryIdentity};

    const ID: [u8; 16] = [1; 16];
    const KEY: [u8; 32] = [9; 32];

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
    fn memory_wal_and_checkpoint_retain_the_same_cut_and_retry() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        assert!(LocalDatabase::open(&path, ID, KEY).is_err());
        let mut db = LocalDatabase::create(&path, ID, KEY)?;
        assert!(LocalDatabase::create(&path, ID, KEY).is_err());
        assert!(LocalDatabase::open(&path, ID, KEY).is_err());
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
        assert!(LocalDatabase::open(&path, [2; 16], KEY).is_err());
        assert!(LocalDatabase::open(&path, ID, [8; 32]).is_err());
        let mut db = LocalDatabase::open(&path, ID, KEY)?;
        assert_eq!(fs::read(&wal)?, prefix);
        assert_eq!(db.snapshot()?.cut(), cut);
        let raised = db.reclaim(Version(1))?.unwrap();
        assert_eq!(raised.floor, cut);
        assert!(raised.clamp.is_none());
        let prefix = fs::read(&wal)?;
        db.checkpoint()?;
        drop(db);
        // Crash after checkpoint publication but before WAL replacement.
        fs::write(&wal, prefix)?;
        let mut db = LocalDatabase::open(&path, ID, KEY)?;
        assert_eq!(fs::metadata(&wal)?.len(), 0);
        let _ = submit(&mut db);
        assert_eq!(db.snapshot()?.cut(), cut);
        drop(db);
        assert_eq!(LocalDatabase::open(&path, ID, KEY)?.snapshot()?.cut(), cut);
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
        db.checkpoint()?;
        drop(db);
        let mut db = LocalDatabase::open(&path, ID, KEY)?;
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
            db.checkpoint()?;
            let scope = ReaderScope::Unrestricted;
            let inline = ReadOptions { witness: AnswerWitness::Inline, ..Default::default() };
            let page = complete(db.read_with_options(&queries, None, &scope, 1 << 20, inline, Timestamp(2), None))?.unwrap();
            assert!(page.recorded_answers.is_empty());
            assert_eq!(fs::metadata(path.join("wal"))?.len(), 0);
            let page = complete(db.read(&queries, None, &scope, 1 << 20, Timestamp(2), None))?.unwrap();
            let answer = page.recorded_answers.into_iter().next().flatten().unwrap();
            assert!(fs::metadata(path.join("wal"))?.len() > 0);
            if checkpoint { db.checkpoint()?; }
            drop(db);
            let mut db = LocalDatabase::open(&path, ID, KEY)?;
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
        db.checkpoint()?;
        db.fire_due_deadlines(Timestamp(4))?.unwrap();
        drop(db);
        let db = LocalDatabase::open(&path, ID, KEY)?;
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
    fn corrupt_frames_and_missing_files_are_never_reset() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut db = LocalDatabase::create(&path, ID, KEY)?;
        let _ = submit(&mut db);
        drop(db);
        let wal = path.join("wal");
        let mut bytes = fs::read(&wal)?;
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(&wal, &bytes)?;
        assert!(LocalDatabase::open(&path, ID, KEY).is_err());
        assert_eq!(fs::read(&wal)?, bytes);
        fs::remove_file(wal)?;
        assert!(LocalDatabase::open(&path, ID, KEY).is_err());
        fs::remove_file(path.join("checkpoint.bin"))?;
        assert!(LocalDatabase::open(&path, ID, KEY).is_err());
        fs::remove_dir_all(path)
    }
}
