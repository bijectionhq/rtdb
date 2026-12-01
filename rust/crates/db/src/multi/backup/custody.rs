use rtdb_format::journal::{Checkpoint, ObjectId};
use rtdb_store::{VerifiedManifest, read_versioned_manifest};
use rtdb_stream_journal::{Epoch, JournalError, Lsn, history::HistorySuffixVerifier};
use rtdb_types::{Anomaly, AnomalyCategory, PhysicalObjectVersion, Result};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::journal::Entry;
use crate::replay::{CheckpointControl, JournalCoordinates, ReplayBase};

use super::{
    BackupObjectReadback, CheckpointRef, HoldRef, InstalledBackup, MultiDatabase, ObjectVersionHold,
    Record, backup_dependencies, invalid_backup, journal_error, next,
};

struct PreparedCustody {
    installation: InstalledBackup,
    hold: HoldRef,
    manifest: VerifiedManifest,
    version: PhysicalObjectVersion,
    index: Option<ObjectId>,
    lease_until: i64,
}

impl MultiDatabase {
    /// Reads the compact restore and provider receipts on the unpublished staging path.
    pub async fn inspect_prepared_backup_custody(
        &self, archive_sha256: Option<[u8; 32]>, holds: Option<&dyn ObjectVersionHold>,
    ) -> Result<Option<BackupObjectReadback>> {
        let stream = &self.stream;
        let observed = match stream.retained_prefix().await {
            Ok(Some(observed)) => observed,
            Err(JournalError::NotFound) => return Ok(None),
            Ok(None) => return Err(invalid_backup()),
            Err(error) => return Err(journal_error(error)),
        };
        if observed.head == Lsn(0) {
            return Ok(None);
        }
        if observed.head < observed.floor {
            return Err(invalid_backup());
        }
        let journal = stream.history.as_ref().ok_or_else(invalid_backup)?;
        let first = journal.inclusion(stream.id, observed.floor, observed.head).await.map_err(journal_error)?;
        let mut history = HistorySuffixVerifier::new(first, journal.anchor()).map_err(|_| invalid_backup())?;
        if history.cut().stream() != stream.id || history.cut().end() != observed.head {
            return Err(invalid_backup());
        }
        let mut from = observed.floor;
        let mut restore = None;
        let mut lease = None;
        let mut epoch = Epoch(0);
        let mut released = None;
        let mut generation = 1;
        loop {
            let page = stream.read(from).await.map_err(journal_error)?;
            if page.floor != observed.floor || page.head != observed.head {
                return Err(invalid_backup());
            }
            let last = page.records.last().map(|(at, _)| *at).ok_or_else(invalid_backup)?;
            for (at, bytes) in page.records {
                let entry = stream.decode_unproven(at, &bytes).await?;
                let digest = Sha256::digest(bytes).into();
                history.push(at, entry.epoch, digest).map_err(|_| invalid_backup())?;
                if entry.epoch < epoch || released == Some(entry.epoch) {
                    return Err(invalid_backup());
                }
                if let Record::Checkpoint(checkpoint) = &entry.record
                    && restore.is_none()
                {
                    let prepared = self.read_prepared_custody(at, digest, &entry, checkpoint, archive_sha256, holds).await?;
                    let checkpoint_lease = Some((entry.epoch, prepared.lease_until));
                    if at == observed.floor {
                        generation = entry.generation;
                        lease = checkpoint_lease;
                    } else if lease != checkpoint_lease {
                        return Err(invalid_backup());
                    }
                    restore = Some(prepared);
                } else {
                    if observed.floor != Lsn(1) && restore.is_none() {
                        return Err(backup_dependencies());
                    }
                    match entry.record {
                        Record::Commissioned if at == Lsn(1) => (),
                        Record::Lease { until } if lease.is_none_or(|(epoch, old)| epoch != entry.epoch || until > old) => {
                            lease = Some((entry.epoch, until));
                        }
                        Record::WriterRelease { lease_until } if lease == Some((entry.epoch, lease_until)) => {
                            lease = None;
                            released = Some(entry.epoch);
                        }
                        _ => return Err(backup_dependencies()),
                    }
                }
                if entry.generation != generation { return Err(invalid_backup()); }
                epoch = entry.epoch;
            }
            if last == observed.head { break; }
            from = next(last)?;
        }
        history.finish().map_err(|_| invalid_backup())?;
        let Some(restore) = restore else { return Ok(None); };
        let id = restore.manifest.id();
        let generation = restore.manifest.generation;
        let versions = self.read_backup_object_versions(
            restore.installation, restore.manifest.contents(), generation, restore.version, restore.index, holds, true,
        ).await?;
        let current = stream.retained_prefix().await.map_err(journal_error)?.ok_or_else(invalid_backup)?;
        if current.head != observed.head || current.floor != observed.floor { return Err(invalid_backup()); }
        tracing::info!(target: "rtdb::recovery", checkpoint = %id, "Verified prepared restore custody from metadata");
        Ok(Some(BackupObjectReadback {
            installation: restore.installation, journal_head: observed.head, hold: Some(restore.hold), checkpoint: id,
            generation, versions, staging_floor: observed.floor, staging_lease: lease,
        }))
    }

    async fn read_prepared_custody(
        &self, at: Lsn, digest: [u8; 32], entry: &Entry, checkpoint: &Checkpoint,
        archive_sha256: Option<[u8; 32]>, holds: Option<&dyn ObjectVersionHold>,
    ) -> Result<PreparedCustody> {
        let stream = &self.stream;
        let operation = checkpoint.recovery_operation.ok_or_else(invalid_backup)?;
        if !checkpoint.restore || checkpoint.through.checked_add(1) != Some(at.0)
            || checkpoint.manifest.database != stream.database || checkpoint.manifest.epoch != entry.epoch.0
            || checkpoint.key_generation != entry.generation
        {
            return Err(invalid_backup());
        }
        let id = checkpoint.manifest;
        let store = self.store.as_ref();
        let (manifest, version) = read_versioned_manifest(store, stream.kms.as_ref(), id, holds).await?;
        let contents = manifest.contents();
        let generation = manifest.generation;
        let base = contents.recovery_base.as_ref().ok_or_else(invalid_backup)?;
        if generation.number != entry.generation || contents.sql.is_some()
            || !contents.pins.is_empty() || !contents.store_holds.is_empty() || !contents.journal_holds.is_empty()
            || (base.object.epoch, base.object.seq) >= (id.epoch, id.seq) || contents.files.contains(&base.object)
        {
            return Err(invalid_backup());
        }
        let control = CheckpointControl::decode(
            stream, at, checkpoint, false, JournalCoordinates::default(), &contents.files, &contents.payload,
        )?;
        let origin = control.coordinates.origin.ok_or_else(invalid_backup)?;
        let source = origin.backup.ok_or_else(invalid_backup)?;
        if !control.bytes.is_empty() || archive_sha256.is_some_and(|archive| archive != origin.digest)
            || stream.activation_scope.is_none()
        {
            return Err(invalid_backup());
        }
        let hold = HoldRef {
            id: operation,
            checkpoint: CheckpointRef { at, through: Lsn(checkpoint.through), record_sha256: digest },
        };
        let installation = InstalledBackup {
            source, destination_basis: control.cut.basis, manifest_sha256: origin.digest,
            activation_scope: stream.activation_scope,
        };
        let lease_until = control.until;
        Ok(PreparedCustody { installation, hold, manifest, version, index: origin.portable_file_index, lease_until })
    }

    pub async fn finish_prepared_backup_installer(&self, checked: &BackupObjectReadback) -> Result<()> {
        if checked.checkpoint.database != self.stream.database || !self.stream.staging_prepared_restore {
            return Err(invalid_backup());
        }
        let hold = checked.hold.ok_or_else(invalid_backup)?;
        self.finish_backup_installer(hold, checked.staging_floor, checked.journal_head, checked.staging_lease).await
    }

    pub(super) async fn finish_backup_installer(
        &self, hold: HoldRef, floor: Lsn, head: Lsn, lease: Option<(Epoch, i64)>,
    ) -> Result<()> {
        let stream = &self.stream;
        let at = hold.checkpoint.at;
        if floor > at || at > head { return Err(invalid_backup()); }
        let trim = floor < at;
        if !trim && lease.is_none() { return Ok(()); }

        let journal = stream.history.as_ref().ok_or_else(invalid_backup)?;
        let verified_epoch = journal.verified_writer_epoch(stream.id).await.map_err(journal_error)?;
        if let Some((epoch, until)) = lease {
            if verified_epoch < epoch { return Err(invalid_backup()); }
            if verified_epoch == epoch && !self.observed_deadline(until) {
                return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/backup-installer-active",
                    "The installer still holds the destination writer lease"));
            }
            if verified_epoch > epoch && !trim { return Ok(()); }
        }
        self.confirm_clock().await?;
        let fence = Epoch(next(Lsn(verified_epoch.0))?.0);
        let sealed = stream.seal(fence).await.map_err(journal_error)?;
        if sealed != head {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/backup-installation-changed",
                "The destination journal advanced before the installer was fenced"));
        }
        if trim {
            let page = stream.read_checkpoint_record(at).await.map_err(journal_error)?;
            let [(position, bytes)] = page.records.as_slice() else { return Err(invalid_backup()); };
            if *position != at || page.head != head || page.floor != floor
                || <[u8; 32]>::from(Sha256::digest(bytes)) != hold.checkpoint.record_sha256
            {
                return Err(invalid_backup());
            }
            let entry = stream.decode_unproven(at, bytes).await?;
            let Record::Checkpoint(checkpoint) = entry.record else { return Err(invalid_backup()); };
            if checkpoint.recovery_operation != Some(hold.id) || checkpoint.through != hold.checkpoint.through.0 {
                return Err(invalid_backup());
            }
            // Every discarded record was checked as fresh staging control before adopting the restore.
            let proof = stream.certify_checkpoint(&ReplayBase { announced: at, checkpoint }, head).await?;
            stream.trim(fence, proof).await.map_err(journal_error)?;
        }
        Ok(())
    }
}
