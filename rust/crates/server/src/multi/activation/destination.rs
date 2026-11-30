//! Activation reads the destination stream's custody floor and retires an
//! abandoned candidate using its recorded root binding.

use std::{path::Path, sync::Arc, time::Duration};

use legacy_journal::{JournalError, StreamId};
use rtdb_db::HoldRef;
use rtdb_stream_journal::{Journal as _, JournalError as BoundError, StreamJournal};
use rtdb_types::Result;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{configuration, conflict, legacy_journal_error as journal_error};
use crate::{config::JournalFile, multi::{
    CONSENSUS_SCHEME, Credentials, JournalConfig, io_error, root_stream::{self, BindingKey, RootStream},
}};

pub(in crate::multi) struct DestinationJournal {
    journal: JournalConnection,
    /// The identity shared by the staging order and the operator.
    pub connection_sha256: [u8; 32],
}

enum JournalConnection {
    Bound { journal: Arc<StreamJournal>, root: Arc<RootStream> },
    Consensus(Arc<rtdb_stream_journal::ConsensusJournal>),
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
        Ok(Self { journal: JournalConnection::Bound { journal, root }, connection_sha256: Self::bound_digest(binding)? })
    }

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
            journal: JournalConnection::Consensus(Arc::new(journal)),
            connection_sha256: binding.finalize().into(),
        })
    }

    pub(in crate::multi) async fn require_signed_binding(
        &self, candidate: Uuid, anchor: rtdb_lineage::SignedInstallationAnchor,
    ) -> Result<()> {
        let JournalConnection::Bound { journal, root } = &self.journal else { return Err(conflict()); };
        if !anchor.valid() || anchor.journal != journal.anchor().journal().0
            || root.lookup(&BindingKey::Incarnation { incarnation: candidate }).await? != Some(anchor.stream)
        {
            return Err(conflict());
        }
        Ok(())
    }

    pub(in crate::multi) async fn require_signed_installation(
        &self, candidate: Uuid, anchor: rtdb_lineage::SignedInstallationAnchor, hold: HoldRef,
    ) -> Result<()> {
        let JournalConnection::Bound { journal, .. } = &self.journal else { return Err(conflict()); };
        if hold.checkpoint.at != anchor.position || anchor.position.0.checked_add(1) != Some(hold.at.0) {
            return Err(conflict());
        }
        self.require_signed_binding(candidate, anchor).await?;
        let read_error = |error| journal_error(legacy_journal::legacy_error(error));
        let page = journal.read(anchor.stream, anchor.position, 2, Duration::ZERO).await.map_err(read_error)?;
        let [(checkpoint_at, checkpoint), (hold_at, held)] = page.records.as_slice() else { return Err(conflict()); };
        let checkpoint_digest: [u8; 32] = Sha256::digest(checkpoint).into();
        if *checkpoint_at != anchor.position || *hold_at != hold.at || checkpoint_digest != hold.checkpoint.record_sha256 {
            return Err(conflict());
        }
        for (at, record) in [(*checkpoint_at, checkpoint), (*hold_at, held)] {
            let proof = journal.inclusion(anchor.stream, at, hold.at).await.map_err(read_error)?;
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
        let result = match &self.journal {
            JournalConnection::Bound { journal, root } => {
                let stream = root.lookup(&BindingKey::Incarnation { incarnation: candidate }).await?.ok_or_else(conflict)?;
                journal.read(stream, at, 1, Duration::ZERO).await.map(|page| page.floor).map_err(legacy_journal::legacy_error)
            }
            JournalConnection::Consensus(journal) => {
                journal.read_page(StreamId(candidate.as_u128()), at, at, 1, Duration::ZERO).await.map(|page| page.floor)
            }
        };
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
        let journal = match &self.journal {
            JournalConnection::Bound { journal, root } => return Self::delete_bound(journal, root, candidate).await,
            JournalConnection::Consensus(journal) => journal,
        };
        let stream = StreamId(candidate.as_u128());
        match journal.head(stream).await {
            Ok(_) => (),
            Err(JournalError::Deleted) => return Ok(()),
            Err(JournalError::NotFound) => match journal.create_immutable(stream).await {
                Ok(()) | Err(JournalError::Conflict { .. }) => (),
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

    #[cfg(all(unix, any(test, feature = "backup-object-holds")))]
    async fn delete_bound(journal: &StreamJournal, root: &RootStream, incarnation: Uuid) -> Result<()> {
        let key = BindingKey::Incarnation { incarnation };
        let selected = match root.lookup(&key).await? {
            Some(stream) => match journal.head(stream).await {
                Ok(_) => Ok(stream),
                Err(BoundError::Deleted) => return Ok(()),
                Err(BoundError::NotFound) => root.open(&key).await.and_then(|stream| stream.ok_or_else(conflict)),
                Err(error) => return Err(journal_error(legacy_journal::legacy_error(error))),
            },
            None => root.bind(key.clone()).await,
        };
        let stream = match selected {
            Ok(stream) => stream,
            Err(error) => {
                if let Some(stream) = root.lookup(&key).await?
                    && matches!(journal.head(stream).await, Err(BoundError::Deleted))
                {
                    return Ok(());
                }
                return Err(error);
            }
        };
        match journal.delete(stream).await {
            Ok(()) | Err(BoundError::Deleted) => (),
            Err(error) => return Err(journal_error(legacy_journal::legacy_error(error))),
        }
        match journal.head(stream).await {
            Err(BoundError::Deleted) => Ok(()),
            Ok(_) => Err(conflict()),
            Err(error) => Err(journal_error(legacy_journal::legacy_error(error))),
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use stream_logkeeper::stream::consensus::{CLUSTER_VERSION_CURRENT, testing::LocalCluster};

    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn abandoning_a_bound_candidate_keeps_its_root_binding_tombstoned() {
        use stream_logkeeper::stream::testing::{Cluster, Options};

        const PRINCIPAL: &str = "urn:logkeeper:client:bound-abandon";
        let mut cluster = Cluster::start(Options::new([PRINCIPAL])).await.unwrap();
        let journal = Arc::new(StreamJournal::for_cluster(&cluster, PRINCIPAL).unwrap());
        let genesis = cluster.genesis(101);
        let root = RootStream::connect(journal.clone(), genesis.stream_id(), genesis).await.unwrap();
        let destination = DestinationJournal {
            journal: JournalConnection::Bound { journal: journal.clone(), root: root.clone() },
            connection_sha256: [1; 32],
        };
        let incarnation = Uuid::new_v4();
        let key = BindingKey::Incarnation { incarnation };
        assert_eq!(root.lookup(&key).await.unwrap(), None);
        destination.delete_candidate(incarnation).await.unwrap();
        let stream = root.lookup(&key).await.unwrap().unwrap();
        assert_eq!(journal.head(stream).await, Err(BoundError::Deleted));
        destination.delete_candidate(incarnation).await.unwrap();
        assert!(root.bind(key).await.is_err());
        cluster.shutdown().await.unwrap();
    }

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
            journal: JournalConnection::Consensus(journal.clone()),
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
