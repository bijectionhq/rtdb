//! P0 shim: removed by P3 and P8.
//!
//! Writer sessions on immutable consensus streams. Activation, recovery and
//! portable backup still keep their database streams on the consensus keeper's
//! immutable histories, which refuse the plain seal, append and trim. A
//! database opened `with_immutable_history` seals a session, appends under its
//! fence and installs checkpoints atomically. Every other database uses the
//! plain contract path in `journal.rs`, and nothing here is reached.

use std::sync::RwLock;

use legacy_journal::{
    CheckpointAnchor, CheckpointInstallation, CheckpointReceipt, Epoch, JournalError, Lsn, Page, WriterFence,
    WriterSessionId,
};
use rtdb_format::journal::Record;
use rtdb_types::{Anomaly, Result};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{CertifiedCheckpoint, Entry, JournalAck, NewStream, Stream, StreamAuthentication, journal_error};

pub(super) const KEEPER_BATCH_RECORDS: usize = 256;

pub(super) struct WriterSession {
    id: WriterSessionId,
    fence: RwLock<Option<WriterFence>>,
    verified_history: tokio::sync::OnceCell<()>,
}

/// The keeper-side proof that the immutable history allows a trim: the exact
/// announcement, bound to the session that certified it.
pub(super) struct Certification {
    session_id: WriterSessionId,
    pub(super) anchor: CheckpointAnchor,
}

impl Stream {
    pub(crate) fn with_immutable_history(mut self) -> Self {
        self.session = Some(std::sync::Arc::new(WriterSession {
            id: WriterSessionId(Uuid::new_v4().as_u128()),
            fence: RwLock::new(None),
            verified_history: tokio::sync::OnceCell::new(),
        }));
        self
    }

    pub(crate) fn immutable_history(&self) -> bool {
        self.session.is_some()
    }

    pub(super) async fn create_immutable(&self) -> Result<()> {
        let session = self.session.as_ref().expect("immutable stream");
        if let Some(authenticated) = self.authenticated_journal.as_ref().filter(|_| self.new_stream == NewStream::Authenticated) {
            match StreamAuthentication::of(authenticated, self.id).await.map_err(journal_error)? {
                StreamAuthentication::Authenticated => (),
                StreamAuthentication::Missing => authenticated.create_authenticated(self.id).await.map_err(|error| match error {
                    JournalError::Unsupported => Anomaly::unsupported(
                        "rtdb/lineage-application-catalog",
                        "This database settles against its lineage, so its application catalog must support authenticated streams. Finalize level 14 on application catalogs before the control catalog.",
                    ),
                    error => journal_error(error),
                })?,
                StreamAuthentication::Unsupported => return Err(journal_error(JournalError::Unsupported)),
            }
        } else {
            self.journal.create_immutable(self.id).await.map_err(journal_error)?;
        }
        let _ = session.verified_history.set(());
        Ok(())
    }

    pub(super) async fn verify_history(&self) -> legacy_journal::Result<()> {
        if let Some(session) = &self.session {
            session.verified_history.get_or_try_init(|| self.journal.require_immutable(self.id)).await?;
        }
        Ok(())
    }

    pub(super) async fn commission_immutable(&self) -> Result<()> {
        let session = self.session.as_ref().expect("immutable stream");
        let mut expected_writer_epoch = Epoch(0);
        for _ in 0..8 {
            let head = self.head().await?;
            if head != Lsn(0) {
                return self.check_commissioning(head).await;
            }
            let seal = match self.journal.seal_session(self.id, expected_writer_epoch, session.id).await {
                Ok(seal) => seal,
                Err(JournalError::Fenced { current }) => {
                    expected_writer_epoch = current;
                    continue;
                }
                Err(error) => return Err(journal_error(error)),
            };
            if seal.sealed_head_lsn != Lsn(0) {
                return self.check_commissioning(seal.sealed_head_lsn).await;
            }
            let first_lsn = Lsn(1);
            let entry = Entry {
                epoch: seal.fence.writer_epoch,
                generation: 1,
                record: Record::Commissioned,
            };
            let bytes = self.encode(first_lsn, &entry).await?;
            match self.journal.append_session_batch(seal.fence, first_lsn, vec![bytes]).await {
                Ok(at) if at == first_lsn => return Ok(()),
                Ok(_) => return Err(journal_error(JournalError::Unavailable)),
                Err(JournalError::Fenced { current }) => expected_writer_epoch = current,
                Err(JournalError::Conflict { head }) if head != Lsn(0) => {
                    return self.check_commissioning(head).await;
                }
                Err(error) => return Err(journal_error(error)),
            }
        }
        Err(journal_error(JournalError::Unavailable))
    }

    pub(super) async fn seal_immutable(&self, epoch: Epoch) -> legacy_journal::Result<Lsn> {
        let session = self.session.as_ref().expect("immutable stream");
        self.verify_history().await?;
        let expected_epoch = epoch.0.checked_sub(1).map(Epoch).ok_or(JournalError::Unavailable)?;
        self.authorize_mutation().await?;
        let receipt = self.journal.seal_session(self.id, expected_epoch, session.id).await?;
        let fence = WriterFence { stream: self.id, writer_epoch: epoch, writer_session_id: session.id };
        if receipt.fence != fence {
            return Err(JournalError::Unavailable);
        }
        let mut current = session.fence.write().expect("writer session");
        if let Some(previous) = *current
            && previous.writer_epoch > epoch
        {
            return Err(JournalError::Fenced { current: previous.writer_epoch });
        }
        *current = Some(fence);
        Ok(receipt.sealed_head_lsn)
    }

    /// The fence this stream appends under at `epoch`, or `None` on a plain stream.
    pub(super) fn session_fence(&self, epoch: Epoch) -> legacy_journal::Result<Option<WriterFence>> {
        let Some(session) = &self.session else {
            return Ok(None);
        };
        let fence = session.fence.read().expect("writer session").ok_or(JournalError::Unavailable)?;
        if fence.writer_epoch != epoch {
            return Err(JournalError::Fenced { current: fence.writer_epoch });
        }
        Ok(Some(fence))
    }

    pub(super) async fn immutable_page(
        &self,
        from: Lsn,
        head: Lsn,
        limit: usize,
        wait: std::time::Duration,
    ) -> legacy_journal::Result<Page> {
        self.verify_history().await?;
        self.journal.read_page(self.id, from, head, limit, wait).await
    }

    pub(super) async fn certify_immutable(
        &self,
        base: &crate::replay::ReplayBase,
        minimum_head: Lsn,
    ) -> Result<Certification> {
        let session = self.session.as_ref().expect("immutable stream");
        let invalid = || {
            Anomaly::fault("rtdb/checkpoint-trim-proof", "The trim does not name an exact committed checkpoint")
        };
        let page = self
            .page(base.announced, minimum_head, 1, std::time::Duration::ZERO)
            .await
            .map_err(journal_error)?;
        let [(announced, bytes)] = page.records.as_slice() else {
            return Err(invalid());
        };
        if *announced != base.announced || page.head < minimum_head || page.floor > *announced {
            return Err(invalid());
        }
        let entry = self.decode_unproven(*announced, bytes).await?;
        if entry.generation != base.checkpoint.key_generation
            || !matches!(entry.record, Record::Checkpoint(checkpoint) if checkpoint == base.checkpoint)
        {
            return Err(invalid());
        }
        Ok(Certification {
            session_id: session.id,
            anchor: CheckpointAnchor {
                announced_at: *announced,
                covered_through: Lsn(base.checkpoint.through),
                record_sha256: Sha256::digest(bytes).into(),
            },
        })
    }

    pub(crate) async fn install_checkpoint(
        &self,
        epoch: Epoch,
        checkpoint: CheckpointInstallation,
    ) -> legacy_journal::Result<Option<JournalAck<CheckpointReceipt>>> {
        let Some(fence) = self.session_fence(epoch)? else {
            return Ok(None);
        };
        let permit = self.mutation_permit().await?;
        match self.journal.install_checkpoint(fence, checkpoint).await {
            Ok(receipt) => Ok(Some(JournalAck { value: receipt, permit })),
            // Before the cluster finalizes atomic installation, publish the
            // record and select it with the verified compatibility request.
            Err(JournalError::Unsupported) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn selected_checkpoint(&self) -> Result<Option<CheckpointReceipt>> {
        if self.session.is_none() {
            return Ok(None);
        }
        self.verify_history().await.map_err(journal_error)?;
        match self.journal.selected_checkpoint(self.id).await {
            Ok(receipt) => Ok(receipt),
            Err(JournalError::Unsupported) => Ok(None),
            Err(error) => Err(journal_error(error)),
        }
    }

    pub(crate) async fn read_checkpoint_record(&self, at: Lsn) -> legacy_journal::Result<Page> {
        self.page(at, at, 1, std::time::Duration::ZERO).await
    }

    pub(super) async fn trim_immutable(
        &self,
        epoch: Epoch,
        checkpoint: CertifiedCheckpoint,
    ) -> legacy_journal::Result<()> {
        let session = self.session.as_ref().expect("immutable stream");
        let Some(certification) = checkpoint.immutable.filter(|certification| certification.session_id == session.id) else {
            return Err(JournalError::Unsupported);
        };
        self.authorize_mutation().await?;
        let fence = self.session_fence(epoch)?.ok_or(JournalError::Unsupported)?;
        self.journal.trim_checkpoint(fence, certification.anchor).await
    }
}
