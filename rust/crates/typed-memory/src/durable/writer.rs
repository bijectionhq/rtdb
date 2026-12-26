//! One passive incremental writer per independent database. Its owner serializes turns and
//! withholds replies until the group barrier. The engine is the sole interpreter of WAL effects.
use std::io;
use bincode::Options as _;
use rtdb_history::history_pin::RaisedFloor;
use rtdb_value::{coord::{TimedCut, Version}, error::Anomaly, lapse::WitnessedLower};

use crate::memory::{DecidedSubmit, MemoryDatabase, MemoryRead, SubmitOrder};
use super::{Directory, Stamp, invalid, wal::{Ended, Log, Medium, Stop}};

type Collection = RaisedFloor<TimedCut>;

/// A host can reconstruct its projection from these results and its own opaque metadata.
/// A changed register may or may not have taken a position. The before and after heads decide.
pub enum Installed {
    Submission { record: Box<DecidedSubmit>, answer: Box<SubmitOrder>, raised: Collection },
    Register,
    Collection(Collection),
    Stationary,
}

/// The target under construction on open. A failed projection discards the entire opening.
pub trait Recovery {
    type Error: From<io::Error>;
    fn engine(&mut self) -> &mut MemoryDatabase;
    fn project(&mut self, before: Version, installed: Installed, host: &[u8]) -> Result<(), Self::Error>;
}

impl Recovery for MemoryDatabase {
    type Error = io::Error;
    fn engine(&mut self) -> &mut MemoryDatabase { self }
    fn project(&mut self, _: Version, _: Installed, host: &[u8]) -> io::Result<()> {
        require!(host.is_empty(), "unexpected metadata on a standalone database");
        Ok(())
    }
}

enum Decision<'a> {
    Submit { record: &'a [u8], after: &'a [u8], collection: &'a [u8] },
    Register(&'a [u8]),
    Answers(&'a [u8]),
    Firing(&'a [u8]),
    Collection(&'a [u8]),
    Witness,
}

impl<'a> Decision<'a> {
    fn encode(self, clock: &[u8], host: &[u8]) -> io::Result<Vec<u8>> {
        let empty = &[][..];
        let (kind, body, after, collection) = match self {
            Self::Submit { record, after, collection } => (1u8, record, after, collection),
            Self::Register(bytes) => (2, bytes, empty, empty),
            Self::Answers(bytes) => (3, bytes, empty, empty),
            Self::Firing(bytes) => (4, bytes, empty, empty),
            Self::Collection(bytes) => (5, bytes, empty, empty),
            Self::Witness => (6, empty, empty, empty),
        };
        bincode::serialize(&(kind, clock, host, body, after, collection)).map_err(io::Error::other)
    }

    fn decode(bytes: &'a [u8]) -> io::Result<(Self, &'a [u8], &'a [u8])> {
        type Parts<'a> = (u8, &'a [u8], &'a [u8], &'a [u8], &'a [u8], &'a [u8]);
        let (kind, clock, host, body, after, collection): Parts<'a> = bincode::DefaultOptions::new()
            .with_fixint_encoding().reject_trailing_bytes().deserialize(bytes).map_err(|_| invalid("invalid WAL decision"))?;
        require!(kind == 1 || (after.is_empty() && collection.is_empty()), "unexpected submit effects");
        require!(matches!(kind, 1 | 2) || host.is_empty(), "unexpected control metadata");
        let decision = match kind {
            1 => Self::Submit { record: body, after, collection },
            2 => Self::Register(body),
            3 => Self::Answers(body),
            4 => Self::Firing(body),
            5 => Self::Collection(body),
            6 if !clock.is_empty() && body.is_empty() => Self::Witness,
            _ => return Err(invalid("unknown or empty WAL decision")),
        };
        Ok((decision, clock, host))
    }

    fn install(self, database: &mut MemoryDatabase) -> io::Result<Installed> {
        match self {
            Self::Submit { record, after, collection } => {
                let record = DecidedSubmit::decode(record).map_err(io::Error::other)?;
                let answer = database.install_decided(&record).map_err(|_| invalid("divergent submitted decision"))?;
                if !after.is_empty() { database.install_clock(after).map_err(io::Error::other)?; }
                let raised = database.install_collection(collection).map_err(io::Error::other)?;
                Ok(Installed::Submission { record: Box::new(record), answer: Box::new(answer), raised })
            }
            Self::Register(bytes) => {
                database.install_register(bytes).map_err(io::Error::other)?;
                Ok(Installed::Register)
            }
            Self::Answers(bytes) => {
                database.restore_journal_answers(bytes).map_err(io::Error::other)?;
                Ok(Installed::Stationary)
            }
            Self::Firing(bytes) => {
                database.install_firing(bytes).map_err(io::Error::other)?;
                Ok(Installed::Stationary)
            }
            Self::Collection(bytes) => database.install_collection(bytes).map(Installed::Collection).map_err(io::Error::other),
            Self::Witness => Ok(Installed::Stationary),
        }
    }
}

/// A clock is folded before judging a turn. Flush it with the first effect, or on its own
/// before returning even a refusal. A group can contain several such turns.
pub struct SingleWriter<F> {
    pub(super) log: Log<F>,
    pending: Option<Vec<u8>>,
    pub(super) checkpoint: u64,
}

fn stamp(database: &MemoryDatabase) -> Stamp {
    Stamp { position: database.cut().basis.position(), digest: database.journal_ancestry() }
}

fn stopped(error: Stop<io::Error>) -> io::Error {
    match error {
        Stop::File(error) => error,
        Stop::Stopped => io::Error::other("uncertain write, reopen database"),
        Stop::Exhausted => io::Error::other("WAL sequence exhausted"),
        Stop::Injected => io::Error::other("injected WAL sync failure"),
    }
}

impl<F: Medium<Error = io::Error>> SingleWriter<F> {
    pub(super) fn created(file: F) -> Self {
        Self { log: Log::opened(file, 0), pending: None, checkpoint: 0 }
    }

    pub fn recover<T: Recovery>(
        directory: &impl Directory<File = F>, file: F, length: u64, checkpoint: u64, target: &mut T,
    ) -> Result<Self, T::Error> {
        let mut sequence = checkpoint;
        let log = directory.recover::<T::Error>(file, length, checkpoint, |entry| {
            sequence = sequence.checked_add(1).ok_or_else(|| invalid("WAL sequence exhausted"))?;
            let db = target.engine();
            let before = db.cut().basis.version();
            let bytes = db.open_entry(sequence, entry).map_err(io::Error::other)?;
            let (decision, clock, host) = Decision::decode(bytes)?;
            if !clock.is_empty() { db.install_clock(clock).map_err(io::Error::other)?; }
            let installed = decision.install(db)?;
            let observed = stamp(db);
            target.project(before, installed, host)?;
            Ok(observed)
        })?;
        Ok(Self { log, pending: None, checkpoint })
    }

    pub fn sequence(&self) -> u64 { self.log.sequence() }
    pub fn since_checkpoint(&self) -> u64 { self.sequence() - self.checkpoint }
    pub fn stopped(&self) -> bool { self.log.stopped() }
    pub fn stop(&mut self) { self.log.stop(); }
    pub fn idle(&self) -> bool { self.log.idle() && self.pending.is_none() }
    pub fn copying(&self) -> bool { self.log.mirrored() }
    pub fn begin_group(&mut self) { self.log.begin_group(); }

    pub fn end_group(&mut self) -> io::Result<Ended> {
        if self.pending.is_some() {
            self.stop();
            return Err(invalid("unfinished clock decision"));
        }
        self.log.end_group().map_err(stopped)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn sync_count(&self) -> usize { self.log.sync_count }
    #[cfg(any(test, feature = "test-support"))]
    pub fn sync_failure(&self) -> bool { self.log.fail_sync }
    #[cfg(any(test, feature = "test-support"))]
    pub fn simulate_sync(&mut self, count: usize, fail: bool) {
        self.log.sync_count = count;
        self.log.fail_sync = fail;
    }

    // Stage installation on a detached root, then expose the result only once the log took it.
    // The identical decoder runs on reopen. A group holds the serialization lock until end_group.
    fn publish(&mut self, db: &mut MemoryDatabase, decision: Decision<'_>, host: &[u8]) -> io::Result<Installed> {
        let result = (|| {
            let sequence = self.log.next().ok_or_else(|| invalid("WAL sequence exhausted"))?;
            let mut entry = decision.encode(self.pending.as_deref().unwrap_or_default(), host)?;
            let length = entry.len();
            db.seal_entry(sequence, &mut entry).map_err(io::Error::other)?;
            let (effect, _, _) = Decision::decode(&entry[..length])?;
            let mut next = db.fork_snapshot();
            let installed = effect.install(&mut next)?;
            self.log.decide(stamp(&next), &entry).map_err(stopped)?;
            *db = next;
            self.pending = None;
            Ok(installed)
        })();
        if result.is_err() { self.stop(); }
        result
    }

    pub fn witness(&mut self, db: &mut MemoryDatabase, lower: WitnessedLower) -> io::Result<bool> {
        let Some(clock) = db.journal_clock(lower.as_timestamp()).map_err(io::Error::other)? else { return Ok(false) };
        self.flush(db)?;
        db.install_clock(&clock).map_err(io::Error::other)?;
        self.pending = Some(clock);
        Ok(true)
    }

    pub fn flush(&mut self, db: &mut MemoryDatabase) -> io::Result<()> {
        if self.pending.is_some() { self.publish(db, Decision::Witness, &[])?; }
        Ok(())
    }

    /// The caller supplies its policy target and any witness that follows the ordered submission.
    /// The proposal is a detached result of submit_ordered_recording, never serialized as a database image.
    pub fn submit(
        &mut self, db: &mut MemoryDatabase, record: &DecidedSubmit, mut proposal: MemoryDatabase,
        after: Option<WitnessedLower>, target: Version, host: &[u8],
    ) -> io::Result<Collection> {
        let clock = match after {
            Some(lower) => proposal.journal_clock(lower.as_timestamp()).map_err(io::Error::other)?.unwrap_or_default(),
            None => Vec::new(),
        };
        if !clock.is_empty() { proposal.install_clock(&clock).map_err(io::Error::other)?; }
        let collection = proposal.journal_collection(target).map_err(io::Error::other)?;
        drop(proposal);
        let encoded = record.encode().map_err(io::Error::other)?;
        let decision = Decision::Submit { record: &encoded, after: &clock, collection: &collection };
        let Installed::Submission { raised, .. } = self.publish(db, decision, host)? else { unreachable!() };
        Ok(raised)
    }

    /// Only a refusal which settled an armed request contributes a register decision.
    pub fn refused(
        &mut self, db: &mut MemoryDatabase, proposal: &MemoryDatabase, principal: &[u8; 32],
        retry_key: &rtdb_value::retry_identity::RetryIdentity,
    ) -> io::Result<()> {
        if let Some(record) = db.journal_refused_pins(proposal, principal, retry_key).map_err(io::Error::other)? {
            self.publish(db, Decision::Register(&record), &[])?;
        }
        Ok(())
    }

    pub fn register<T>(
        &mut self, db: &mut MemoryDatabase, host: &[u8], apply: impl FnOnce(&mut MemoryDatabase) -> Result<T, Anomaly>,
    ) -> io::Result<Result<T, Anomaly>> {
        let basis = db.register_basis().map_err(io::Error::other)?;
        let mut candidate = db.fork_snapshot();
        let reply = apply(&mut candidate);
        let change = candidate.journal_register(basis).map_err(io::Error::other)?;
        drop(candidate);
        if let Some(record) = change { self.publish(db, Decision::Register(&record), host)?; }
        Ok(reply)
    }

    pub fn answers(&mut self, db: &mut MemoryDatabase, read: &MemoryRead) -> io::Result<()> {
        if let Some(record) = db.journal_answers(read).map_err(io::Error::other)? {
            self.publish(db, Decision::Answers(&record), &[])?;
        }
        Ok(())
    }

    pub fn fire(&mut self, db: &mut MemoryDatabase) -> io::Result<Result<(), Anomaly>> {
        match db.journal_firing() {
            Ok(Some(record)) => self.publish(db, Decision::Firing(&record), &[]).map(|_| Ok(())),
            Ok(None) => Ok(Ok(())),
            Err(error) => Ok(Err(error)),
        }
    }

    pub fn collect(&mut self, db: &mut MemoryDatabase, target: Version) -> io::Result<Result<Collection, Anomaly>> {
        let record = match db.journal_collection(target) {
            Ok(record) => record,
            Err(error) => return Ok(Err(error)),
        };
        let Installed::Collection(raised) = self.publish(db, Decision::Collection(&record), &[])? else { unreachable!() };
        Ok(Ok(raised))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::timestamp::Timestamp;

    #[test]
    fn register_metadata_and_sequence_are_authenticated_before_installation() -> io::Result<()> {
        let db = MemoryDatabase::create([1; 16], [9; 32]);
        let mut next = db.fork_snapshot();
        let basis = db.register_basis().map_err(io::Error::other)?;
        next.release_feed_pin(5, b"reader", Timestamp(1)).map_err(io::Error::other)?;
        let edit = next.journal_register(basis).map_err(io::Error::other)?.unwrap();
        let host = b"release-by-host";
        let mut bytes = Decision::Register(&edit).encode(&[], host)?;
        db.seal_entry(8, &mut bytes).map_err(io::Error::other)?;
        let body = db.open_entry(8, &bytes).map_err(io::Error::other)?;
        let (decision, clock, metadata) = Decision::decode(body)?;
        assert_eq!(metadata, host);
        assert!(clock.is_empty());
        let mut reopened = db.fork_snapshot();
        assert!(matches!(decision.install(&mut reopened)?, Installed::Register));
        assert_eq!(reopened.cut(), next.cut());
        assert!(db.open_entry(9, &bytes).is_err());
        let other = MemoryDatabase::create([2; 16], [9; 32]);
        assert!(other.open_entry(8, &bytes).is_err());
        let offset = bytes.windows(host.len()).position(|field| field == host).unwrap();
        bytes[offset] ^= 1;
        assert!(db.open_entry(8, &bytes).is_err());
        Ok(())
    }

    #[test]
    fn a_group_cannot_acknowledge_a_clock_that_was_never_flushed() -> io::Result<()> {
        struct NoFile;
        impl Medium for NoFile {
            type Error = io::Error;
            fn append(&mut self, _: &[u8]) -> io::Result<()> { panic!("no record was offered") }
            fn barrier(&mut self) -> io::Result<()> { panic!("no record was offered") }
        }
        let mut writer = SingleWriter::created(NoFile);
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        writer.begin_group();
        assert!(writer.witness(&mut db, WitnessedLower::from_persisted_widened(Timestamp(17)))?);
        assert!(writer.end_group().is_err());
        assert!(writer.stopped());
        Ok(())
    }
}
