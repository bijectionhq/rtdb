//! Activation reads the destination stream's custody floor and retires an
//! abandoned candidate using its recorded root binding.

use std::{sync::Arc, time::Duration};

use rtdb_db::HoldRef;
use rtdb_stream_journal::{Journal as _, JournalError, StreamJournal};
use rtdb_types::Result;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{conflict, journal_error};
use crate::{config::JournalFile, multi::{
    io_error, root_stream::{self, BindingKey, RootStream},
}};

pub(in crate::multi) struct DestinationJournal {
    journal: Arc<StreamJournal>,
    root: Arc<RootStream>,
    /// The identity shared by the staging order and the operator.
    pub connection_sha256: [u8; 32],
}

impl DestinationJournal {
    pub(in crate::multi) fn bound_digest(binding: &JournalFile) -> Result<[u8; 32]> {
        let mut anchor = Vec::new();
        binding.anchor.write_to(&mut anchor).map_err(io_error)?;
        let mut digest = Sha256::new();
        digest.update(b"rtdb.recovery.destination/v1\0");
        digest.update(binding.root.0.to_be_bytes());
        digest.update(Sha256::digest(anchor));
        Ok(digest.finalize().into())
    }

    pub(in crate::multi) async fn connect_bound(binding: &JournalFile) -> Result<Self> {
        let (journal, root) = root_stream::connect_reader_binding(binding).await?;
        Ok(Self { journal, root, connection_sha256: Self::bound_digest(binding)? })
    }

    pub(in crate::multi) async fn require_signed_binding(
        &self, candidate: Uuid, anchor: rtdb_lineage::SignedInstallationAnchor,
    ) -> Result<()> {
        if !anchor.valid() || anchor.journal != self.journal.anchor().journal().0
            || self.root.lookup(&BindingKey::Incarnation { incarnation: candidate }).await? != Some(anchor.stream)
        {
            return Err(conflict());
        }
        Ok(())
    }

    pub(in crate::multi) async fn require_signed_installation(
        &self, candidate: Uuid, anchor: rtdb_lineage::SignedInstallationAnchor, hold: HoldRef,
    ) -> Result<()> {
        let journal = &self.journal;
        if hold.checkpoint.at != anchor.position || anchor.position.0.checked_add(1) != Some(hold.at.0) {
            return Err(conflict());
        }
        self.require_signed_binding(candidate, anchor).await?;
        let page = journal.read(anchor.stream, anchor.position, 2, Duration::ZERO).await.map_err(journal_error)?;
        let [(checkpoint_at, checkpoint), (hold_at, held)] = page.records.as_slice() else { return Err(conflict()); };
        let checkpoint_digest: [u8; 32] = Sha256::digest(checkpoint).into();
        if *checkpoint_at != anchor.position || *hold_at != hold.at || checkpoint_digest != hold.checkpoint.record_sha256 {
            return Err(conflict());
        }
        for (at, record) in [(*checkpoint_at, checkpoint), (*hold_at, held)] {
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
    pub(in crate::multi) async fn released(&self, hold: &HoldRef, candidate: Uuid) -> Result<bool> {
        if hold.id.is_nil() {
            return Err(conflict());
        }
        let at = hold.checkpoint.at;
        let stream = self.root.lookup(&BindingKey::Incarnation { incarnation: candidate })
            .await?.ok_or_else(conflict)?;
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
    pub(in crate::multi) async fn delete_candidate(&self, candidate: Uuid) -> Result<()> {
        let journal = &self.journal;
        let root = &self.root;
        let key = BindingKey::Incarnation { incarnation: candidate };
        let selected = match root.lookup(&key).await? {
            Some(stream) => match journal.head(stream).await {
                Ok(_) => Ok(stream),
                Err(JournalError::Deleted) => return Ok(()),
                Err(JournalError::NotFound) => root.open(&key).await.and_then(|stream| stream.ok_or_else(conflict)),
                Err(error) => return Err(journal_error(error)),
            },
            None => root.bind(key.clone()).await,
        };
        let stream = match selected {
            Ok(stream) => stream,
            Err(error) => {
                if let Some(stream) = root.lookup(&key).await?
                    && matches!(journal.head(stream).await, Err(JournalError::Deleted))
                {
                    return Ok(());
                }
                return Err(error);
            }
        };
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn abandoning_a_bound_candidate_keeps_its_root_binding_tombstoned() {
        use rtdb_stream_journal::testing::{self, Cluster, Options};

        const PRINCIPAL: &str = "urn:logkeeper:client:bound-abandon";
        let mut cluster = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
        let journal = Arc::new(StreamJournal::for_cluster(&cluster, PRINCIPAL).unwrap());
        let genesis = testing::genesis(&cluster, 101);
        let root = RootStream::connect(journal.clone(), genesis.stream_id(), genesis).await.unwrap();
        let destination = DestinationJournal {
            journal: journal.clone(),
            root: root.clone(),
            connection_sha256: [1; 32],
        };
        let incarnation = Uuid::new_v4();
        let key = BindingKey::Incarnation { incarnation };
        assert_eq!(root.lookup(&key).await.unwrap(), None);
        destination.delete_candidate(incarnation).await.unwrap();
        let stream = root.lookup(&key).await.unwrap().unwrap();
        assert_eq!(journal.head(stream).await, Err(JournalError::Deleted));
        destination.delete_candidate(incarnation).await.unwrap();
        assert!(root.bind(key).await.is_err());

        let staged = Uuid::new_v4();
        let staged_key = BindingKey::Incarnation { incarnation: staged };
        let stream = root.bind(staged_key.clone()).await.unwrap();
        assert_eq!(journal.head(stream).await.unwrap(), rtdb_stream_journal::Lsn(0));
        destination.delete_candidate(staged).await.unwrap();
        assert_eq!(journal.head(stream).await, Err(JournalError::Deleted));
        assert_eq!(root.lookup(&staged_key).await.unwrap(), Some(stream));
        destination.delete_candidate(staged).await.unwrap();

        cluster.shutdown().await.unwrap();
    }
}
