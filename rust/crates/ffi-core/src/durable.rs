//! The durable database of one directory, over `rtdb-embedded`.
#![forbid(unsafe_code)]

mod cursor;
mod directory;
mod write;

use std::{fs::File, future::Future, io, sync::Arc};
use parking_lot::Mutex;
use rtdb_adapter_api::typed::table_versions::cut_to_wire;
use rtdb_budget::memory::MemoryBudget;
use rtdb_embedded::{DriveError, EmbeddedConfig, EmbeddedDatabase, OpenError, WhenAbsent};
use rtdb_domain::scope::ScopeFilter;
use rtdb_storage_encoding::{coord::DatabaseId, hash::Digest};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use crate::{errors, fault::{Answer, Effect, Fault, Standing}, keystore::Bridge, wire};

pub(crate) use cursor::TypedCursor;
pub(crate) use write::Write;

/// Who every request of the process comes from. The process owns the database, so there is no second principal.
const OWNER: Digest = *b"rtdb/ffi/the-in-process-owner/v1";

struct Open {
    /// Before the lock, so that the engine ends first.
    database: EmbeddedDatabase,
    _lock: File,
}

/// Reserve the caller's handle before opening a directory or deciding a request.
pub(crate) trait Publisher {
    fn database_room(&'static self, memory: &Arc<MemoryBudget>)
        -> Result<impl FnOnce(Durable) -> Result<u64>>;

    fn reply<M: prost::Message>(&'static self, bytes: usize, database: &Durable)
        -> Result<impl FnOnce(&M) -> Result<u64>>;
}

pub(crate) struct Durable {
    id: DatabaseId,
    standing: Arc<Standing>,
    memory: Arc<MemoryBudget>,
    /// Calls run one after another. `None` once closed.
    open: Mutex<Option<Open>>,
}

/// What a handle of the database holds. The last one closes it.
pub(crate) struct DurableHandle(pub Arc<Durable>);
impl Drop for DurableHandle { fn drop(&mut self) { self.0.close(); } }

fn storage(error: &io::Error) -> Fault { Fault::failed(errors::STORAGE, format!("The database's storage failed: {error}")) }

/// The engine never waits. A read of it that did would hang the calling thread for good.
fn ready<F: Future>(future: F) -> Answer<F::Output> {
    rtdb_embedded::run_inline(future)
        .map_err(|_| Fault::failed(errors::TASK, "The engine exceeded the inline yield budget"))
}

impl Durable {
    /// Opens the database of a directory and gives its handle. The keystore is let go before this returns, whatever comes of
    /// it.
    pub(crate) fn open(publisher: &'static impl Publisher, config: &wire::OpenConfig, keys: Bridge<'_>, memory_bytes: usize) -> Answer<u64> {
        crate::keep_memory_out_of_dumps()?;
        if memory_bytes == 0 { return Err(super::invalid("A positive allocation limit is required").into()); }
        let place = directory::Place::of(config)?;
        // Before the directory is touched, so that a process without room for the handle leaves none behind.
        let memory = MemoryBudget::new(memory_bytes);
        let publish = publisher.database_room(&memory)?;
        let (lock, key) = place.claim(&keys)?;
        drop(keys);
        let engine = EmbeddedConfig {
            when_absent: if config.must_exist { WhenAbsent::Refuse } else { WhenAbsent::Create },
            ..EmbeddedConfig::new(place.id, *key, rtdb_effects::system::effects()).with_budget(memory_bytes)
        };
        let database = EmbeddedDatabase::open_local(place.database(), engine, OWNER, ScopeFilter::Database).map_err(|error| match error {
            OpenError::AlreadyOpen => already_open(),
            OpenError::Absent => absent(),
            OpenError::ImageLimit { .. } => super::invalid("The allocation limit is larger than an image may be").into(),
            OpenError::Storage(error) => storage(&error),
        })?;
        let durable = Self {
            id: DatabaseId(place.id), standing: Arc::default(), memory: Arc::clone(&memory), open: Mutex::new(Some(Open { database, _lock: lock })),
        };
        Ok(publish(durable)?)
    }

    pub(crate) fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    pub(crate) fn standing(&self) -> &Arc<Standing> { &self.standing }

    fn admit<T>(&self, effect: Effect, act: impl FnOnce(&mut EmbeddedDatabase) -> Answer<T>) -> Answer<T> {
        // The database stops before the next call gets its turn.
        let mut open = self.open.lock();
        self.standing.guard(effect, || act(&mut open.as_mut().ok_or_else(super::closed)?.database))
    }
    fn reads<T>(&self, act: impl FnOnce(&mut EmbeddedDatabase) -> Answer<T>) -> Answer<T> { self.admit(Effect::Reads, act) }
    fn writes<T>(&self, act: impl FnOnce(&mut EmbeddedDatabase) -> Answer<T>) -> Answer<T> { self.admit(Effect::Writes, act) }

    /// Waits for the call that runs, and lets go of the directory.
    pub(crate) fn close(&self) {
        let open = self.open.lock().take();
        drop(open);
    }

    pub(crate) fn status(&self) -> Answer<wire::DatabaseStatus> {
        self.reads(|database| {
            let (cut, clock, checkpoint_due) = database.status().map_err(|error| storage(&error))?;
            Ok(wire::DatabaseStatus {
                databases: vec![wire::database_status::Database { name: String::new(), cut: Some(cut_to_wire(cut)) }],
                memory_used_bytes: self.memory.used_bytes() as u64,
                memory_limit_bytes: self.memory.limit_bytes() as u64,
                now_micros: Some(clock.now.0),
                withheld_clock_micros: clock.withheld.map(|time| time.0),
                checkpoint_due,
            })
        })
    }

    /// Does what is due and gives the handle of its report. Every part of it can be done again, so an unknown end asks for no
    /// more than another drive.
    pub(crate) fn drive(&self, publisher: &'static impl Publisher, request: &wire::DriveRequest) -> Answer<u64> {
        let unknown = |error: io::Error| Fault::unknown(errors::DRIVE_UNKNOWN, format!("The maintenance did not end: {error}"));
        let reply = publisher.reply::<wire::DriveReport>(1024, self)?;
        self.writes(|database| {
            if let Some(about) = request.clock_confirmed_about_micros
                && !database.confirm_clock(Timestamp(about)).map_err(|error| storage(&error))?
            {
                return Err(super::invalid("The host's clock is not within ten minutes of the confirmed time").into());
            }
            let done = database.drive(request.checkpoint).map_err(|error| match error {
                DriveError::Storage(error) => unknown(error),
                DriveError::Database(error) => Fault::from(error),
                DriveError::Refused(reason) => Fault::judged(self.id, &reason),
            })?;
            let report = wire::DriveReport {
                more: done.more,
                next_expiry_micros: done.next_expiry.map(|time| time.0),
                withheld_clock_micros: done.withheld.map(|time| time.0),
            };
            reply(&report).map_err(|error| Fault::unknown(errors::DRIVE_UNKNOWN, format!("The report was lost: {error}")))
        })
    }
}

fn already_open() -> Fault { Fault::refused(errors::ALREADY_OPEN, "Another handle or another process has the directory open") }
fn absent() -> Fault { Fault::refused(errors::DATABASE_ABSENT, "The directory has no database") }
/// A message that the codecs refuse says why in words.
fn malformed(error: impl std::fmt::Display) -> Fault { Anomaly::from_code(errors::INVALID_ARGUMENT, error.to_string()).into() }
