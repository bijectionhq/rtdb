//! A checkpoint owns the sequence it covers. A host may attach installation metadata
//! and copy a materialized image without blocking subsequent decisions.
use std::io;
use crate::memory::{MaterializedSnapshot, MemoryDatabase};
use rtdb_value::{codec::CanonicalCodec, timestamp::Timestamp};
use super::{
    Checkpoint, Directory, SingleWriter, checkpoint_step::{self, Publication}, invalid, stored::CheckpointSequence,
    wal::{self, Log, Medium},
};

/// Full history uses an external key. An installation supplies its own private directory and retains the key in it.
pub enum Opening {
    Independent { id: [u8; 16], key: [u8; 32] },
    Installation,
}

pub struct Restored<'a> {
    pub database: MemoryDatabase,
    pub sequence: u64,
    pub metadata: &'a [u8],
    pub host_key: [u8; 32],
}

impl<'a> Restored<'a> {
    pub fn read(format: &[u8; 8], bytes: &'a [u8], opening: Opening) -> io::Result<Self> {
        let checkpoint = Checkpoint::read(format, bytes)?;
        let (stamp, metadata) = CheckpointSequence::restore(checkpoint.metadata)
            .map_err(|_| invalid("missing checkpoint sequence"))?;
        let database = match opening {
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
    directory: &impl Directory, format: &[u8; 8], db: &MemoryDatabase, host_key: [u8; 32], host: &[u8],
) -> io::Result<()> {
    let image = db.export_snapshot_bytes().map_err(io::Error::other)?;
    save(directory, format, db.cut().basis.database_id(), host_key, 0, host, &image)
}

/// The caller opens an empty, synced mirror under its directory lock. Before a rename
/// can take effect the medium must invoke `switching`, even when the rename itself fails.
pub trait MirrorDirectory: Directory {
    fn open_mirror(&self) -> io::Result<Self::File>;
    fn publish_mirror(&self, switching: impl FnOnce()) -> io::Result<()>;
}

/// Frozen database roots and WAL coverage from the same exclusive turn.
pub struct Rotation {
    database: [u8; 16],
    sequence: u64,
    snapshot: MaterializedSnapshot,
    publication: Publication,
    head: rtdb_value::coord::Version,
    eligible: Vec<rtdb_value::coord::Version>,
}

impl Rotation {
    /// Run outside the writer turn. The original log and mirror both keep accepting decisions
    /// until finish_rotation runs under the lock, including across the directory sync.
    pub fn install(
        &mut self, directory: &impl MirrorDirectory, format: &[u8; 8], key: [u8; 32], host: &[u8],
    ) -> io::Result<()> {
        require!(checkpoint_step::may_install(self.publication), "checkpoint already published");
        let image = self.snapshot.to_bytes().map_err(io::Error::other)?;
        save(directory, format, self.database, key, self.sequence, host, &image)?;
        directory.publish_mirror(|| self.publication = Publication::Uncertain)?;
        self.publication = Publication::Settled;
        Ok(())
    }
}

impl<F: Medium<Error = io::Error>> SingleWriter<F> {
    /// A blocking checkpoint retains the entire history. A failure during either publication
    /// requires reopening, since the WAL name can now resolve to a different file.
    pub fn checkpoint(
        &mut self, db: &mut MemoryDatabase, directory: &impl Directory<File = F>, format: &[u8; 8],
        now: impl FnOnce() -> Timestamp,
    ) -> io::Result<()> {
        require!(self.idle(), "checkpoint requires an idle writer");
        let sequence = self.sequence();
        let settled: Vec<_> = self.checkpointable_erases(db).collect();
        self.stop();
        save_full(directory, format, db, sequence)?;
        let file = directory.replace("wal", |_| Ok(()))?;
        self.log = Log::opened(file, sequence);
        self.replaced = db.cut().basis.version();
        self.checkpoint = sequence;
        self.record_barrier(db, settled, now).map(drop)
    }

    /// The caller has already collected through the head or a binding hold.
    pub fn start_rotation(&mut self, db: &MemoryDatabase, mirror: F) -> io::Result<Rotation> {
        require!(self.idle(), "rotation requires an idle writer");
        let snapshot = db.capture_snapshot();
        snapshot.require_collected(db.retained_floor()).map_err(io::Error::other)?;
        self.log.mirror_to(mirror);
        Ok(Rotation {
            database: db.cut().basis.database_id(), sequence: self.sequence(),
            snapshot, publication: Publication::Copying, head: db.cut().basis.version(),
            eligible: self.checkpointable_erases(db).collect(),
        })
    }

    /// Always called, including after a failure while copying the host projection.
    pub fn finish_rotation(
        &mut self, db: &mut MemoryDatabase, rotation: Rotation, now: impl FnOnce() -> Timestamp,
    ) -> io::Result<()> {
        if rotation.database != db.cut().basis.database_id() {
            self.stop();
            return Err(invalid("checkpoint belongs to another database"));
        }
        let (checkpoint, retired) = self.log.complete_publication(
            rotation.publication, self.checkpoint, rotation.sequence, rotation.eligible,
        ).ok_or_else(|| io::Error::other("uncertain WAL replacement, reopen database"))?;
        if matches!(rotation.publication, Publication::Settled) { self.replaced = rotation.head; }
        self.checkpoint = checkpoint;
        // Decisions added during copying and keys released after capture still owe a replacement.
        self.record_barrier(db, retired, now).map(drop)
    }
}
