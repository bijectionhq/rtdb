//! A checkpoint owns the sequence it covers. A host may attach installation metadata
//! and copy a materialized image without blocking subsequent decisions.
use std::{io, num::NonZeroU64, sync::Arc};
use crate::memory::{MaterializedSnapshot, MemoryDatabase};
use rtdb_value::{codec::CanonicalCodec, coord::{TimedCut, Version}, timestamp::Timestamp};
use super::{
    Checkpoint, Directory, DurableSession, Recovery, checkpoint_step::{self, Publication}, invalid, stored::CheckpointSequence,
    wal::{self, Log, Medium},
};

/// Full history uses an external key. An installation supplies its own private directory and retains the key in it.
pub(super) enum Opening {
    Independent { id: [u8; 16], key: [u8; 32] },
    Installation,
}

pub(super) struct Restored<'a> {
    database: MemoryDatabase,
    sequence: u64,
    pub metadata: &'a [u8],
    pub host_key: [u8; 32],
}

impl<'a> Restored<'a> {
    /// Consume the exact decoded root and sequence together. Replay callbacks
    /// receive shared observations and can never swap in another engine.
    pub fn recover<F: Medium<Error = io::Error>, T: Recovery>(
        self, directory: &impl Directory<File = F>, file: F, length: u64, target: &mut T, now: impl FnOnce() -> Timestamp,
    ) -> Result<DurableSession<F>, T::Error> {
        DurableSession::recover(directory, file, length, self.sequence, self.database, (), target, now)
    }

    pub fn read(format: &[u8; 8], bytes: &'a [u8], opening: Opening) -> io::Result<Self> {
        let checkpoint = Checkpoint::read(format, bytes)?;
        let (stamp, metadata) = CheckpointSequence::restore(checkpoint.metadata)
            .map_err(|_| invalid("missing checkpoint sequence"))?;
        let mut database = match opening {
            Opening::Independent { id, key } => {
                require!(
                    wal::local_checkpoint(checkpoint.database, id, checkpoint.host_key, metadata.len()),
                    "wrong local database"
                );
                MemoryDatabase::from_full_snapshot_bytes(key, checkpoint.image)
            }
            Opening::Installation => MemoryDatabase::from_snapshot_bytes(checkpoint.host_key, checkpoint.image),
        }.map_err(io::Error::other)?;
        require!(wal::same_database(database.cut().basis.database_id(), checkpoint.database), "wrong database image");
        database.publication = crate::memory::family::Publication::independent();
        Ok(Self { database, sequence: checkpoint_step::unstamped(stamp.sequence), metadata, host_key: checkpoint.host_key })
    }
}

fn save(
    directory: &impl Directory, format: &[u8; 8], database: [u8; 16], host_key: [u8; 32],
    sequence: u64, host: &[u8], image: &[u8],
) -> io::Result<()> {
    let mut metadata = rtdb_value::codec::image(&CheckpointSequence { sequence: checkpoint_step::stamped(sequence) });
    metadata.extend_from_slice(host);
    directory.install(format, Checkpoint { database, host_key, metadata: &metadata, image })
}

pub(super) fn save_full(
    directory: &impl Directory, format: &[u8; 8], database: &MemoryDatabase, sequence: u64,
) -> io::Result<()> {
    let image = database.export_full_snapshot_bytes().map_err(io::Error::other)?;
    save(directory, format, database.cut().basis.database_id(), checkpoint_step::standalone_key(), sequence, &[], &image)
}

/// Initialize only after the installation has acquired exclusive ownership and checked for missing files.
pub fn initialize(
    directory: &impl MirrorDirectory, format: &[u8; 8], id: [u8; 16], host_key: [u8; 32], host: &[u8],
) -> io::Result<()> {
    // Sequence zero may only name a fresh root in the locked directory.
    match directory.read_checkpoint() {
        Ok(_) => return Err(invalid("checkpoint already exists")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    require!(directory.open_wal()?.1 == 0, "cannot initialize over a nonempty WAL");
    let image = MemoryDatabase::create(id, host_key).export_snapshot_bytes().map_err(io::Error::other)?;
    save(directory, format, id, host_key, 0, host, &image)
}

/// Open an empty, synced mirror under the directory lock. Before a rename
/// can take effect the medium must invoke `switching`, even when the rename itself fails.
pub trait MirrorDirectory: Directory {
    fn read_checkpoint(&self) -> io::Result<Vec<u8>>;
    fn open_wal(&self) -> io::Result<(Self::File, u64)>;
    fn open_mirror(&self) -> io::Result<Self::File>;
    fn publish_mirror(&self, switching: impl FnOnce()) -> io::Result<()>;
}

/// The installation directory holds the exclusive lock. Every detached
/// rotation retains that same lease, format and key until publication ends.
pub struct Mirror<D> {
    directory: D,
    format: [u8; 8],
    key: [u8; 32],
}

impl<D: MirrorDirectory> Mirror<D> {
    /// Opening a directory is the only way to obtain its mirrored session.
    /// The host checks and builds its projection before the first replay step.
    pub fn open<T: Recovery>(
        directory: D, format: &[u8; 8],
        load: impl FnOnce(&MemoryDatabase, [u8; 32], &[u8]) -> Result<T, T::Error>,
        now: impl FnOnce() -> Timestamp,
    ) -> Result<(DurableSession<D::File, Arc<Self>>, T), T::Error> {
        let bytes = directory.read_checkpoint()?;
        let restored = Restored::read(format, &bytes, Opening::Installation)?;
        let mut target = load(&restored.database, restored.host_key, restored.metadata)?;
        let (file, length) = directory.open_wal()?;
        let destination = Arc::new(Self { directory, format: *format, key: restored.host_key });
        let writer = DurableSession::recover(
            &destination.directory, file, length, restored.sequence, restored.database, Arc::clone(&destination), &mut target, now,
        )?;
        Ok((writer, target))
    }
}

/// Frozen database roots and WAL coverage from the same exclusive turn.
pub struct Rotation<D> {
    destination: Arc<Mirror<D>>,
    identity: Arc<()>,
    cut: TimedCut,
    sequence: u64,
    snapshot: MaterializedSnapshot,
    publication: Publication,
    eligible: Vec<rtdb_value::coord::Version>,
}

impl<D: MirrorDirectory> Rotation<D> {
    pub fn cut(&self) -> TimedCut { self.cut }

    /// Run outside the writer turn. The original log and mirror both keep accepting decisions
    /// until finish_rotation runs under the lock, including across the directory sync.
    pub fn install(&mut self, host: &[u8]) -> io::Result<()> {
        require!(Arc::strong_count(&self.identity) == 2, "checkpoint session closed");
        require!(checkpoint_step::may_install(self.publication), "checkpoint already published");
        let image = self.snapshot.to_bytes().map_err(io::Error::other)?;
        let Mirror { directory, format, key } = &*self.destination;
        save(directory, format, self.cut.basis.database_id(), *key, self.sequence, host, &image)?;
        directory.publish_mirror(|| self.publication = Publication::Uncertain)?;
        self.publication = Publication::Settled;
        Ok(())
    }
}

impl<F: Medium<Error = io::Error>> DurableSession<F> {
    /// A blocking checkpoint retains the entire history. A failure during either publication
    /// requires reopening, since the WAL name can now resolve to a different file.
    pub(super) fn checkpoint(
        &mut self, directory: &impl Directory<File = F>, format: &[u8; 8],
        now: impl FnOnce() -> Timestamp,
    ) -> io::Result<()> {
        require!(self.idle(), "checkpoint requires an idle writer");
        let sequence = self.sequence();
        let settled: Vec<_> = self.checkpointable_erases().collect();
        self.stop();
        save_full(directory, format, &self.database, sequence)?;
        let file = directory.replace("wal", |_| Ok(()))?;
        self.log = Log::opened(file, sequence);
        self.replaced = self.database.cut().basis.version();
        self.checkpoint = sequence;
        self.record_barrier(settled, now).map(drop)
    }
}

impl<F: Medium<Error = io::Error>, D: MirrorDirectory<File = F>> DurableSession<F, Arc<Mirror<D>>> {
    /// The time witness, if any, has already been folded. Inspect a detached
    /// candidate so polling the scheduler cannot shorten the live history.
    pub fn checkpoint_due(&self, wal_limit: NonZeroU64, stride: NonZeroU64) -> io::Result<bool> {
        require!(!self.stopped(), "cannot inspect a stopped writer");
        if self.since_checkpoint() >= wal_limit.get() || self.erase_checkpoint_due() {
            return Ok(true);
        }
        let Some(newest) = self.newest_outstanding_erase() else { return Ok(false) };
        let mut candidate = self.database.fork_snapshot();
        let target = self.collection_step(newest, stride);
        let raised = candidate.reclaim(target).map_err(io::Error::other)?;
        if raised.floor.basis.version() == target && target < newest { return Ok(true); }
        Ok(self.outstanding.values().any(|id| matches!(candidate.erase_status(id),
            Ok(rtdb_typed::purge::ErasureState::Purged { .. }))))
    }

    fn collection_step(&self, limit: Version, stride: NonZeroU64) -> Version {
        Version(self.database.retained_floor().0.saturating_add(stride.get()).min(limit.0))
    }

    /// Compact in bounded turns. Every observable collection precedes the
    /// capture in the durable prefix even if the later copy is abandoned.
    /// The host trims only its projection. The session opens the mirror.
    pub fn prepare_rotation(
        &mut self, stride: NonZeroU64, trim: impl FnOnce(Version) -> bool,
    ) -> io::Result<Option<Rotation<D>>> {
        require!(self.idle(), "rotation requires an idle writer");
        let cut = self.database.cut();
        let head = cut.basis.version();
        let target = self.collection_step(head, stride);
        // Releasing an in-commit hold can retire erase keys without moving the floor.
        if self.database.retained_floor() < target || self.newest_outstanding_erase().is_some() {
            self.collect(target)?.map_err(io::Error::other)?;
        }
        let floor = self.database.retained_floor();
        if !checkpoint_step::capture_ready(trim(floor), floor.0, target.0, head.0) { return Ok(None); }
        let snapshot = self.database.capture_snapshot();
        snapshot.require_collected(floor).map_err(io::Error::other)?;
        let identity = Arc::new(());
        self.log.mirror_to(self.destination.directory.open_mirror()?);
        self.rotation = Some(Arc::clone(&identity));
        Ok(Some(Rotation {
            destination: Arc::clone(&self.destination), identity, cut, sequence: self.sequence(), snapshot, publication: Publication::Copying,
            eligible: self.checkpointable_erases().collect(),
        }))
    }

    /// Always called, including after a failure while copying the host projection.
    pub fn finish_rotation(
        &mut self, rotation: Rotation<D>, now: impl FnOnce() -> Timestamp,
    ) -> io::Result<()> {
        if self.stopped() || self.grouping() || !self.rotation.take().is_some_and(|id| Arc::ptr_eq(&id, &rotation.identity)) {
            self.stop();
            return Err(invalid("checkpoint belongs to another rotation"));
        }
        let (checkpoint, retired) = self.log.complete_publication(
            rotation.publication, self.checkpoint, rotation.sequence, rotation.eligible,
        ).ok_or_else(|| io::Error::other("uncertain WAL replacement, reopen database"))?;
        if matches!(rotation.publication, Publication::Settled) { self.replaced = rotation.cut.basis.version(); }
        self.checkpoint = checkpoint;
        // Decisions added during copying and keys released after capture still owe a replacement.
        self.record_barrier(retired, now).map(drop)
    }
}
