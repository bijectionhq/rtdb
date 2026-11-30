//! P0 shim: removed by P9. A destination journal as an activation operator
//! sees it: the consensus keepers a `logkeeper-consensus://` URL names, read
//! under one identity. Recovery custody is records in the destination's own
//! stream (`Hold`, `Unhold`), so this holds no custody. It only identifies the
//! journal, reads the floor, and deletes an abandoned candidate.

use std::{path::Path, sync::Arc, time::Duration};

use legacy_journal::{Journal, JournalError, StreamId};
use rtdb_db::HoldRef;
use rtdb_types::Result;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{configuration, conflict, legacy_journal_error as journal_error};
use crate::multi::{CONSENSUS_SCHEME, Credentials, JournalConfig, io_error};

pub(in crate::multi) struct DestinationJournal {
    journal: Arc<rtdb_stream_journal::ConsensusJournal>,
    /// A digest of the journal's keepers and the CA that vouches for them, so a
    /// staged order and the journal an operator deletes from name one journal.
    pub connection_sha256: [u8; 32],
}

impl DestinationJournal {
    pub(in crate::multi) fn connect(url: &str, credentials: &Credentials) -> Result<Self> {
        let path = Path::new(
            url.strip_prefix(CONSENSUS_SCHEME)
                .ok_or_else(configuration)?,
        );
        if !path.is_absolute() {
            return Err(configuration());
        }
        let config = JournalConfig::read(path).map_err(io_error)?;
        let ca = std::fs::read(&credentials.ca).map_err(io_error)?;
        let peers = serde_json::to_vec(&(config.catalog, config.catalog_voters, &config.keepers))
            .map_err(|_| configuration())?;
        let mut binding = Sha256::new();
        binding.update(b"rtdb.activation.connection/v1\0");
        binding.update(Sha256::digest(peers));
        binding.update(Sha256::digest(ca));
        let journal =
            rtdb_stream_journal::ConsensusJournal::new(credentials, &config).map_err(io_error)?;
        Ok(Self {
            journal: Arc::new(journal),
            connection_sha256: binding.finalize().into(),
        })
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
        let stream = StreamId(candidate.as_u128());
        let at = hold.checkpoint.at;
        let floor = match self
            .journal
            .read_page(stream, at, at, 1, Duration::ZERO)
            .await
        {
            Ok(page) => page.floor,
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
        let stream = StreamId(candidate.as_u128());
        match self.journal.head(stream).await {
            Ok(_) => (),
            Err(JournalError::Deleted) => return Ok(()),
            Err(JournalError::NotFound) => match self.journal.create_immutable(stream).await {
                Ok(()) | Err(JournalError::Conflict { .. }) => (),
                Err(JournalError::Deleted) => return Ok(()),
                Err(error) => return Err(journal_error(error)),
            },
            Err(error) => return Err(journal_error(error)),
        }
        match self.journal.delete(stream).await {
            Ok(()) | Err(JournalError::Deleted) => (),
            Err(error) => return Err(journal_error(error)),
        }
        match self.journal.head(stream).await {
            Err(JournalError::Deleted) => Ok(()),
            Ok(_) => Err(conflict()),
            Err(error) => Err(journal_error(error)),
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use stream_logkeeper::stream::consensus::{CLUSTER_VERSION_CURRENT, testing::LocalCluster};

    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn abandoning_a_candidate_deletes_its_stream_and_keeps_its_id_taken() {
        const PRINCIPAL: &str = "urn:logkeeper:client:abandon-candidate";
        let mut keepers = LocalCluster::start_authenticated(&[PRINCIPAL])
            .await
            .unwrap();
        let journal = Arc::new(
            keepers
                .journal(PRINCIPAL, &keepers.journal_config(64 << 20, 4 << 20))
                .unwrap(),
        );
        journal
            .finalize_version(CLUSTER_VERSION_CURRENT)
            .await
            .unwrap();
        let destination = DestinationJournal {
            journal: journal.clone(),
            connection_sha256: [1; 32],
        };

        // A staged candidate, with records beside its restored checkpoint, is deleted.
        let staged = Uuid::new_v4();
        let stream = StreamId(staged.as_u128());
        journal.create_authenticated(stream).await.unwrap();
        destination.delete_candidate(staged).await.unwrap();
        assert!(matches!(
            journal.head(stream).await,
            Err(JournalError::Deleted)
        ));
        destination.delete_candidate(staged).await.unwrap();

        // A candidate that was never created is tombstoned, so a straggling installer cannot create it.
        let untouched = Uuid::new_v4();
        let stream = StreamId(untouched.as_u128());
        assert!(matches!(
            journal.head(stream).await,
            Err(JournalError::NotFound)
        ));
        destination.delete_candidate(untouched).await.unwrap();
        assert!(matches!(
            journal.head(stream).await,
            Err(JournalError::Deleted)
        ));
        assert!(journal.create_authenticated(stream).await.is_err());
        keepers.shutdown().await.unwrap();
    }
}
