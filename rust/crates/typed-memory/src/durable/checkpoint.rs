//! A checkpoint owns the sequence it covers. A host may attach installation metadata
//! and copy the retained history without blocking subsequent decisions.
use std::{io, num::NonZeroU64, sync::Arc};
use crate::memory::{MemoryDatabase, RetentionPolicy, family::{WriterImage, WriterMode}};
use rtdb_value::{codec::CanonicalCodec, coord::TimedCut, timestamp::Timestamp};
use super::{
    Checkpoint, Directory, DurableSession, Recovery, checkpoint_step::{self, Publication}, invalid, stored::CheckpointSequence,
    wal::{self, Log, Medium},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod checkpoint_w29_step;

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
        let (key, registered) = match opening {
            Opening::Independent { id, key } => {
                require!(
                    wal::local_checkpoint(checkpoint.database, id, checkpoint.host_key, metadata.len()),
                    "wrong local database"
                );
                (key, false)
            }
            Opening::Installation => (checkpoint.host_key, true),
        };
        let mut database = MemoryDatabase::from_full_snapshot_bytes(key, checkpoint.image).map_err(io::Error::other)?;
        require!(wal::same_database(database.cut().basis.database_id(), checkpoint.database), "wrong database image");
        // The single-root installation has no lifecycle receipt journal.
        if registered {
            require!(database.publication.writer_image() == Some(WriterImage::first_epoch()),
                "installation checkpoint requires the initial serving writer");
        } else {
            require!(database.publication.writer_mode() != Some(WriterMode::Registered),
                "independent checkpoint cannot open a registered writer");
        }
        database.publication.attach_journal(Arc::new(()));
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
    let mut root = MemoryDatabase::create(id, host_key);
    root.publication = crate::memory::family::Publication::from_image(Some(WriterImage::first_epoch()));
    let image = root.export_full_snapshot_bytes().map_err(io::Error::other)?;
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
    snapshot: MemoryDatabase,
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
        let image = self.snapshot.export_full_snapshot_bytes().map_err(io::Error::other)?;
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
    /// Rotation can shorten the WAL or discharge a physical obligation.
    /// A retained key alone cannot be released by another identical copy.
    pub fn checkpoint_due(&self, wal_limit: NonZeroU64) -> io::Result<bool> {
        require!(!self.stopped(), "cannot inspect a stopped writer");
        Ok(checkpoint_w29_step::rotation_due(self.since_checkpoint(), wal_limit.get(), self.erase_checkpoint_due()))
    }

    /// Probe the offered clock on a detached root. A blocked maintenance
    /// poll issues no observation and must not grow the WAL with clock-only
    /// entries. A released cursor can free keys at an unchanged floor.
    pub fn advance_retention(
        &mut self, policy: RetentionPolicy, lower: Option<rtdb_value::lapse::WitnessedLower>,
    ) -> io::Result<()> {
        require!(!self.stopped(), "cannot collect on a stopped writer");
        let mut candidate = self.database.fork_snapshot();
        if let Some(lower) = lower { candidate.witness_time(lower.as_timestamp()); }
        let target = candidate.retention_target(policy);
        let raised = candidate.reclaim(target).map_err(io::Error::other)?;
        let frees_keys = candidate.ready_for_publication() != self.database.ready_for_publication();
        if checkpoint_w29_step::retention_moves(raised.floor.basis.version().0, self.database.retained_floor().0, frees_keys) {
            drop(candidate);
            if let Some(lower) = lower { self.witness(lower)?; }
            self.collect(target)?.map_err(io::Error::other)?;
        }
        Ok(())
    }

    /// Physical compaction freezes the exact retained observation interval,
    /// including unpinned cuts. No time, window or collection decision is made.
    pub fn prepare_rotation(&mut self) -> io::Result<Rotation<D>> {
        require!(self.idle(), "rotation requires an idle writer");
        let cut = self.database.cut();
        let snapshot = self.database.fork_snapshot();
        require!(checkpoint_step::capture_ready(
            self.database.retained_floor().0, cut.basis.position(),
            snapshot.retained_floor().0, snapshot.cut().basis.position(),
        ), "checkpoint changed the retained interval");
        let identity = Arc::new(());
        self.log.mirror_to(self.destination.directory.open_mirror()?);
        self.rotation = Some(Arc::clone(&identity));
        Ok(Rotation {
            destination: Arc::clone(&self.destination), identity, cut, sequence: self.sequence(), snapshot, publication: Publication::Copying,
            eligible: self.checkpointable_erases().collect(),
        })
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

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::{changes::ChangeCursor, suspension::{Standing, Writer}};
    use crate::memory::family::{ManagedFamilies, transition::MemberWriter, register::WriterRegister};
    use rtdb_value::coord::Version;

    #[derive(Copy, Clone, Eq, PartialEq)]
    struct Initial([u8; 16]);

    impl Writer for Initial {
        fn epoch(self) -> u64 { 1 }
        fn at_epoch(self, _: u64) -> Option<Self> { None }
    }

    impl MemberWriter for Initial {
        fn database(self) -> [u8; 16] { self.0 }
    }

    #[test]
    fn opening_checks_mode_even_if_the_outer_fields_match() -> io::Result<()> {
        let id = [1; 16];
        let key = checkpoint_step::standalone_key();
        let mut db = MemoryDatabase::create(id, key);
        let metadata = rtdb_value::codec::image(&CheckpointSequence { sequence: checkpoint_step::stamped(0) });
        let encode = |db: &MemoryDatabase| -> io::Result<Vec<u8>> {
            let image = db.export_full_snapshot_bytes().map_err(io::Error::other)?;
            let mut bytes = Vec::new();
            Checkpoint { database: id, host_key: key, metadata: &metadata, image: &image }.write(b"MIRROR01", &mut bytes)?;
            Ok(bytes)
        };
        let local = encode(&db)?;
        Restored::read(b"MIRROR01", &local, Opening::Independent { id, key })?;
        assert!(Restored::read(b"MIRROR01", &local, Opening::Installation).is_err());
        let mut directory = ManagedFamilies::default();
        directory.register_root(&db, None).map_err(io::Error::other)?;
        let managed = encode(&db)?;
        Restored::read(b"MIRROR01", &managed, Opening::Installation)?;
        assert!(Restored::read(b"MIRROR01", &managed, Opening::Independent { id, key }).is_err());
        let mut writer = WriterRegister::detached(Standing::<_, u64, ()>::serving(Initial(id)));
        writer.bind(&db).map_err(io::Error::other)?;
        writer.suspend(&mut db, Initial(id), 42).unwrap();
        assert!(Restored::read(b"MIRROR01", &encode(&db)?, Opening::Installation).is_err());
        Ok(())
    }

    #[test]
    fn installation_restores_the_unpinned_prefix_and_exact_cursor_beyond_it() -> io::Result<()> {
        let id = [1; 16];
        let key = [9; 32];
        let mut db = MemoryDatabase::create(id, key);
        db.witness_time(Timestamp(0));
        db.release_feed_pin(1, b"reader", Timestamp(1)).map_err(io::Error::other)?;
        let cursor = ChangeCursor::Commit(Version(1));
        let pin = db.enroll_cursor(cursor, 2, b"reader", Timestamp(2), None).map_err(io::Error::other)?;
        db.witness_time(Timestamp(3));
        let mut directory = ManagedFamilies::default();
        directory.register_root(&db, None).map_err(io::Error::other)?;
        let image = db.export_full_snapshot_bytes().map_err(io::Error::other)?;
        let mut metadata = rtdb_value::codec::image(&CheckpointSequence { sequence: checkpoint_step::stamped(4) });
        metadata.extend_from_slice(b"host");
        let encode = |host_key| -> io::Result<Vec<u8>> {
            let mut bytes = Vec::new();
            Checkpoint { database: id, host_key, metadata: &metadata, image: &image }.write(b"MIRROR01", &mut bytes)?;
            Ok(bytes)
        };
        let bytes = encode(key)?;
        let restored = Restored::read(b"MIRROR01", &bytes, Opening::Installation)?;
        assert_eq!(restored.sequence, 4);
        assert_eq!(restored.metadata, b"host");
        let mut opened = restored.database;
        assert!(opened.seal().is_err());
        assert_eq!(opened.storage_witness(), Some(Timestamp(3)));
        assert_eq!(opened.cut(), db.cut());
        assert_eq!(opened.retained_floor(), Version(0));
        assert!(opened.enroll_cursor(cursor, 2, b"reader", Timestamp(4), None).is_err());
        let mut restored_directory = ManagedFamilies::default();
        restored_directory.register_root(&opened, None).map_err(io::Error::other)?;
        let mut writer = WriterRegister::detached(Standing::<_, u64, ()>::serving(Initial(id)));
        writer.bind(&opened).map_err(io::Error::other)?;
        let permit = writer.write_permit(&opened, Initial(id)).map_err(io::Error::other)?;
        let resumed = restored_directory.control_registered(permit, &mut opened, |db| {
            db.enroll_cursor(cursor, 2, b"reader", Timestamp(4), None)
        }).map_err(io::Error::other)?.map_err(io::Error::other)?;
        assert_eq!(resumed.enrollment(), pin.enrollment());
        assert_eq!(opened.cut(), db.cut());
        let raised = opened.reclaim(db.cut().basis.version()).map_err(io::Error::other)?;
        assert_eq!(raised.floor.basis.version(), Version(1));
        assert_eq!(raised.clamp.map(|reason| reason.at), Some(1));
        assert!(Restored::read(b"MIRROR01", &encode([8; 32])?, Opening::Installation).is_err());
        Ok(())
    }
}
