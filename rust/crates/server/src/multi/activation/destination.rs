//! Destination journal custody and terminal deletion.

use std::{sync::Arc, time::Duration};

use rtdb_db::HoldRef;
use rtdb_stream_journal::{Journal as _, JournalError, StreamJournal};
use rtdb_types::Result;
use sha2::{Digest, Sha256};

use super::{HostedDurability, HostedGenesis, conflict, journal_error};
use crate::{config::JournalFile, multi::{
    io_error, root_stream,
}};

pub(in crate::multi) struct DestinationJournal {
    journal: Arc<StreamJournal>,
    /// The identity shared by the staging order and the operator.
    pub connection_sha256: [u8; 32],
}

impl DestinationJournal {
    pub(in crate::multi) fn bound_digest(binding: &JournalFile) -> Result<[u8; 32]> {
        let mut anchor = Vec::new();
        binding.anchor.write_to(&mut anchor).map_err(io_error)?;
        let mut digest = Sha256::new();
        digest.update(b"rtdb.recovery.destination/v2\0");
        digest.update(Sha256::digest(anchor));
        Ok(digest.finalize().into())
    }

    pub(in crate::multi) async fn connect_bound(binding: &JournalFile) -> Result<Self> {
        let journal = root_stream::connect_journal(binding)?;
        Ok(Self { journal, connection_sha256: Self::bound_digest(binding)? })
    }

    pub(super) fn require_durability(&self, durability: HostedDurability) -> Result<()> {
        durability.require_anchor(self.journal.anchor())
    }

    fn require_signed_binding(
        &self, anchor: rtdb_lineage::SignedInstallationAnchor,
    ) -> Result<()> {
        if !anchor.valid() || anchor.journal != self.journal.anchor().journal().0
        {
            return Err(conflict());
        }
        Ok(())
    }

    pub(in crate::multi) async fn require_signed_installation(
        &self, anchor: rtdb_lineage::SignedInstallationAnchor, hold: HoldRef,
    ) -> Result<()> {
        let journal = &self.journal;
        if hold.checkpoint.at != anchor.position || hold.at <= anchor.position {
            return Err(conflict());
        }
        self.require_signed_binding(anchor)?;
        let page = journal.read(anchor.stream, anchor.position, 2, Duration::ZERO).await.map_err(journal_error)?;
        let Some((checkpoint_at, checkpoint)) = page.records.first() else { return Err(conflict()); };
        let checkpoint_digest: [u8; 32] = Sha256::digest(checkpoint).into();
        if *checkpoint_at != anchor.position || checkpoint_digest != hold.checkpoint.record_sha256 {
            return Err(conflict());
        }
        let held = match page.records.get(1) {
            Some((at, bytes)) if *at == hold.at => bytes.clone(),
            _ => {
                let page = journal.read(anchor.stream, hold.at, 1, Duration::ZERO).await.map_err(journal_error)?;
                let [(at, bytes)] = page.records.as_slice() else { return Err(conflict()); };
                if *at != hold.at || page.floor > anchor.position { return Err(conflict()); }
                bytes.clone()
            }
        };
        for (at, record) in [(*checkpoint_at, checkpoint), (hold.at, &held)] {
            let proof = journal.inclusion(anchor.stream, at, hold.at).await.map_err(journal_error)?;
            let leaf = proof.verify(journal.anchor()).map_err(|_| conflict())?;
            if leaf.stream != anchor.stream || leaf.at != at || leaf.payload_sha256 != <[u8; 32]>::from(Sha256::digest(record)) {
                return Err(conflict());
            }
        }
        Ok(())
    }

    /// Whether custody is over: a newer base moved the candidate's retained
    /// floor above the held checkpoint (`HoldRef::released`). The trim rule
    /// lets nothing reach a held position, so the serving writer's `Unhold`
    /// came first. The floor is the one thing a reader without the
    /// destination's keys can see.
    #[cfg(unix)]
    pub(in crate::multi) async fn released(&self, hold: &HoldRef, anchor: rtdb_lineage::SignedInstallationAnchor) -> Result<bool> {
        if hold.id.is_nil() {
            return Err(conflict());
        }
        self.require_signed_binding(anchor)?;
        let at = hold.checkpoint.at;
        if at != anchor.position { return Err(conflict()); }
        let stream = anchor.stream;
        let result = self.journal.read(stream, at, 1, Duration::ZERO).await.map(|page| page.floor);
        let floor = match result {
            Ok(floor) => floor,
            Err(JournalError::Trimmed { floor }) => floor,
            Err(error) => return Err(journal_error(error)),
        };
        Ok(hold.released(floor))
    }

    /// Deletes an abandoned candidate's stream, first creating a stream that
    /// was never created, so the deleted ID stays taken (I1) and a straggling
    /// installer cannot revive it. Every writer identity may delete.
    #[cfg(all(unix, any(test, feature = "backup-object-holds")))]
    pub(in crate::multi) async fn delete_candidate(&self, selected: &HostedGenesis) -> Result<()> {
        let journal = &self.journal;
        let stream = selected.genesis.stream_id();
        if selected.journal != journal.anchor().journal().0 { return Err(conflict()); }
        match journal.head(stream).await {
            Ok(_) => (),
            Err(JournalError::Deleted) => return Ok(()),
            Err(JournalError::NotFound) => match journal.create(selected.genesis.clone()).await {
                Ok(created) if created == stream => (),
                Ok(_) => return Err(conflict()),
                Err(JournalError::Deleted) => return Ok(()),
                Err(error) => return Err(journal_error(error)),
            },
            Err(error) => return Err(journal_error(error)),
        }

        match journal.delete(stream).await {
            Ok(()) | Err(JournalError::Deleted) => (),
            Err(error) => return Err(journal_error(error)),
        }
        match journal.head(stream).await {
            Err(JournalError::Deleted) => Ok(()),
            Ok(_) => Err(conflict()),
            Err(error) => Err(journal_error(error)),
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn verifies_custody_hold_after_a_replacement_lease() {
        use bytes::Bytes;
        use rtdb_db::CheckpointRef;
        use rtdb_lineage::SignedInstallationAnchor;
        use rtdb_stream_journal::{Epoch, Lsn, testing::{Cluster, Options, genesis}};
        use uuid::Uuid;

        const PRINCIPAL: &str = "urn:logkeeper:client:recovery-custody";
        let cluster = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
        let journal = Arc::new(StreamJournal::for_cluster(&cluster, PRINCIPAL).unwrap());
        let stream = journal.create(genesis(&cluster, 1)).await.unwrap();
        let destination = DestinationJournal { journal: journal.clone(), connection_sha256: [0; 32] };

        let checkpoint = Bytes::from_static(b"checkpoint");
        journal.seal(stream, Epoch(1)).await.unwrap();
        journal.append(stream, Epoch(1), Lsn(1), vec![checkpoint.clone()]).await.unwrap();
        assert_eq!(journal.seal(stream, Epoch(2)).await.unwrap(), Lsn(1));
        journal.append(stream, Epoch(2), Lsn(2),
            vec![Bytes::from_static(b"lease"), Bytes::from_static(b"hold")]).await.unwrap();

        let anchor = SignedInstallationAnchor { journal: journal.anchor().journal().0, stream, position: Lsn(1) };
        let hold = HoldRef {
            id: Uuid::from_u128(1), at: Lsn(3),
            checkpoint: CheckpointRef { at: Lsn(1), through: Lsn(0), record_sha256: Sha256::digest(&checkpoint).into() },
        };
        destination.require_signed_installation(anchor, hold).await.unwrap();
        assert!(destination.require_signed_installation(anchor, HoldRef { at: Lsn(4), ..hold }).await.is_err());
        assert!(destination.require_signed_installation(anchor, HoldRef {
            checkpoint: CheckpointRef { record_sha256: [1; 32], ..hold.checkpoint }, ..hold
        }).await.is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn abandoning_the_selected_genesis_tombstones_an_uncreated_stream() {
        use rtdb_stream_journal::testing::{Cluster, Options};

        const PRINCIPAL: &str = "urn:logkeeper:client:bound-abandon";
        let mut cluster = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
        let journal = Arc::new(StreamJournal::for_cluster(&cluster, PRINCIPAL).unwrap());
        let selected = HostedGenesis { journal: journal.anchor().journal().0, genesis: journal.genesis().await.unwrap() };
        let destination = DestinationJournal { journal: journal.clone(), connection_sha256: [0; 32] };
        let stream = selected.genesis.stream_id();
        assert_eq!(journal.head(stream).await, Err(JournalError::NotFound));
        destination.delete_candidate(&selected).await.unwrap();
        destination.delete_candidate(&selected).await.unwrap();
        assert_eq!(journal.head(stream).await, Err(JournalError::Deleted));
        assert_eq!(journal.create(selected.genesis).await, Err(JournalError::Deleted));
        cluster.shutdown().await.unwrap();
    }
}
