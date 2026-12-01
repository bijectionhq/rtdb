use rtdb_store::read_versioned_manifest;
use rtdb_stream_journal::{JournalError, Lsn};
use rtdb_types::Result;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::replay::{CheckpointControl, Committed, JournalCoordinates};

use super::{
    BackupObjectReadback, CheckpointRef, HoldRef, InstalledBackup, MultiDatabase, ObjectVersionHold,
    Record, backup_dependencies, invalid_backup, journal_error, next,
};

impl MultiDatabase {
    /// Reads the compact restore and provider receipts on the unpublished staging path.
    pub async fn inspect_prepared_backup_custody(
        &mut self, archive_sha256: Option<[u8; 32]>, holds: Option<&dyn ObjectVersionHold>,
    ) -> Result<Option<BackupObjectReadback>> {
        let stream = &self.stream;
        let observed = match stream.retained_prefix().await {
            Ok(Some(observed)) => observed,
            Err(JournalError::NotFound) => return Ok(None),
            Ok(None) => return Err(invalid_backup()),
            Err(error) => return Err(journal_error(error)),
        };
        if observed.floor <= Lsn(1) || observed.head == observed.floor {
            return Ok(None);
        }
        if observed.head < observed.floor {
            return Err(invalid_backup());
        }
        let page = stream.read(observed.floor).await.map_err(journal_error)?;
        if page.floor != observed.floor || page.head != observed.head { return Err(invalid_backup()); }
        if page.records.last().map(|(at, _)| *at) != Some(observed.head) {
            return match archive_sha256 {
                Some(archive) => self.read_installed_backup_objects(archive, holds).await.map(Some),
                None => Ok(None),
            };
        }
        let [(at, bytes), (hold_at, hold_bytes), rest @ ..] = page.records.as_slice() else {
            return Err(invalid_backup());
        };
        let announced = stream.decode_unproven(*at, bytes).await?;
        let Record::Checkpoint(checkpoint) = &announced.record else { return Err(invalid_backup()); };
        if *at != observed.floor || *hold_at != next(*at)? || !checkpoint.restore
            || checkpoint.through.checked_add(1) != Some(at.0) || checkpoint.manifest.database != stream.database
            || checkpoint.manifest.epoch != announced.epoch.0 || checkpoint.key_generation != announced.generation
        {
            return Err(invalid_backup());
        }
        let held = stream.decode_unproven(*hold_at, hold_bytes).await?;
        let Record::Hold(hold) = &held.record else { return Err(invalid_backup()); };
        if hold.from != at.0 || hold.until.is_some() || held.epoch != announced.epoch {
            return Err(invalid_backup());
        }
        let journal = stream.history.as_ref().ok_or_else(invalid_backup)?;
        for (at, bytes) in [(*at, bytes), (*hold_at, hold_bytes)] {
            let proof = journal.inclusion(stream.id, at, observed.head).await.map_err(journal_error)?;
            let leaf = proof.verify(journal.anchor()).map_err(|_| invalid_backup())?;
            if leaf.stream != stream.id || leaf.at != at || leaf.writer_epoch != announced.epoch
                || leaf.payload_sha256 != <[u8; 32]>::from(Sha256::digest(bytes))
            {
                return Err(invalid_backup());
            }
        }
        let id = checkpoint.manifest;
        let store = self.store.as_ref();
        let (manifest, version) = read_versioned_manifest(store, stream.kms.as_ref(), id, holds).await?;
        let contents = manifest.contents();
        let generation = manifest.generation;
        let base = contents.recovery_base.as_ref().ok_or_else(invalid_backup)?;
        if generation.number != announced.generation || contents.sql.is_some()
            || !contents.pins.is_empty() || !contents.store_holds.is_empty() || !contents.journal_holds.is_empty()
            || (base.object.epoch, base.object.seq) >= (id.epoch, id.seq) || contents.files.contains(&base.object)
        {
            return Err(invalid_backup());
        }
        let control = CheckpointControl::decode(
            stream, *at, checkpoint, false, JournalCoordinates::default(), &contents.files, &contents.payload,
        )?;
        let origin = control.coordinates.origin.ok_or_else(invalid_backup)?;
        let source = origin.backup.ok_or_else(invalid_backup)?;
        if !control.bytes.is_empty() || archive_sha256.is_some_and(|archive| archive != origin.digest)
            || stream.activation_scope.is_none()
        {
            return Err(invalid_backup());
        }
        let hold = HoldRef {
            id: Uuid::from_bytes(hold.id), at: *hold_at,
            checkpoint: CheckpointRef { at: *at, through: Lsn(checkpoint.through), record_sha256: Sha256::digest(bytes).into() },
        };
        let mut staged = Committed::empty(stream, observed.floor);
        staged.generation = announced.generation;
        staged.lease = Some((announced.epoch, control.until));
        staged.apply(*at, announced, 0)?;
        staged.apply(*hold_at, held, 0)?;
        for (at, record) in rest {
            let entry = stream.decode_unproven(*at, record).await?;
            if !matches!(entry.record, Record::Lease { .. } | Record::WriterRelease { .. }) {
                return Err(backup_dependencies());
            }
            staged.apply(*at, entry, 0)?;
        }
        let installation = InstalledBackup {
            source, destination_basis: control.cut.basis, manifest_sha256: origin.digest,
            activation_scope: stream.activation_scope,
        };
        let versions = self.read_backup_object_versions(installation, contents, generation, version, origin.portable_file_index, holds, true).await?;
        let current = stream.retained_prefix().await.map_err(journal_error)?.ok_or_else(invalid_backup)?;
        if current.head != observed.head || current.floor != observed.floor { return Err(invalid_backup()); }
        tracing::info!(target: "rtdb::recovery", checkpoint = %id, "Verified prepared restore custody from metadata");
        Ok(Some(BackupObjectReadback {
            installation, journal_head: observed.head, hold: Some(hold), checkpoint: id, generation, versions,
        }))
    }
}
