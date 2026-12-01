use std::{
    fs::File,
    io::Read,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use lru::LruCache;
use rtdb_stream_journal::{Epoch, JournalTrustAnchor, StreamId, StreamJournal, StreamKey};
use rtdb_types::Result;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex as AsyncMutex, OnceCell};
use uuid::Uuid;

use super::{ControlJournal, configuration};
use crate::{config::JournalFile, multi::root_stream};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileFile {
    shards: Vec<PathBuf>,
}

pub(super) struct ActivationProfile {
    bindings: Vec<JournalFile>,
    digest: [u8; 32],
}

impl ActivationProfile {
    pub(super) fn read(path: &Path) -> Result<Self> {
        const MAX_PROFILE_BYTES: u64 = 64 * 1024;
        let mut bytes = Vec::new();
        File::open(path).map_err(|_| configuration())?.take(MAX_PROFILE_BYTES + 1)
            .read_to_end(&mut bytes).map_err(|_| configuration())?;
        if bytes.len() as u64 > MAX_PROFILE_BYTES { return Err(configuration()); }
        let file: ProfileFile = serde_json::from_slice(&bytes).map_err(|_| configuration())?;
        let mut bindings = Vec::with_capacity(file.shards.len());
        for binding in file.shards {
            if !binding.is_absolute() { return Err(configuration()); }
            bindings.push(JournalFile::read(&binding)?);
        }
        Self::new(bindings)
    }

    pub(super) fn new(bindings: Vec<JournalFile>) -> Result<Self> {
        if bindings.is_empty() { return Err(configuration()); }
        let mut digest = Sha256::new();
        digest.update(b"rtdb.activation.shards/v2\0");
        digest.update((bindings.len() as u64).to_be_bytes());
        for (index, binding) in bindings.iter().enumerate() {
            if !StreamJournal::is_opening_namespace(&binding.root_genesis) { return Err(configuration()); }
            if bindings[..index].iter().any(|other| !binding.anchor.independent_of(&other.anchor)) {
                return Err(configuration());
            }
            let mut anchor = Vec::new();
            binding.anchor.write_to(&mut anchor).map_err(|_| configuration())?;
            digest.update(Sha256::digest(anchor));
            digest.update(binding.root.0.to_be_bytes());
        }
        Ok(Self { bindings, digest: digest.finalize().into() })
    }

    pub(super) fn digest(&self) -> [u8; 32] { self.digest }

    pub(super) fn authority_id(&self) -> Uuid {
        Uuid::from_bytes(self.digest[..16].try_into().expect("16 bytes"))
    }

    pub(super) fn require_identity(&self, identity: Uuid) -> Result<()> {
        if self.authority_id() != identity { return Err(configuration()); }
        Ok(())
    }

    pub(super) fn control_anchor(&self, name: &str) -> Result<&JournalTrustAnchor> {
        rtdb_lineage::validate_deployment_name(name)?;
        let index = select(self.authority_id(), name, self.bindings.len());
        Ok(&self.bindings[index].anchor)
    }

    pub(super) fn control_stream(&self, name: &str) -> Result<StreamId> {
        let identity = self.authority_id();
        let key = super::control_key(identity, name)?;
        let binding = &self.bindings[select(identity, name, self.bindings.len())];
        Ok(stream_key(binding.anchor.journal().0.as_u128(), binding.root, key)?.stream_id())
    }

    pub(super) fn independent_of(&self, anchor: &JournalTrustAnchor) -> bool {
        self.bindings.iter().all(|binding| binding.anchor.independent_of(anchor))
    }

    pub(super) fn into_shards(self) -> Vec<Shard> {
        self.bindings.into_iter().map(Shard::from_binding).collect()
    }
}

pub(super) fn select(identity: Uuid, name: &str, count: usize) -> usize {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.activation.shard/v1\0");
    digest.update(identity.as_bytes());
    digest.update(name.as_bytes());
    let hash = u64::from_be_bytes(digest.finalize()[..8].try_into().expect("eight bytes"));
    (hash % count as u64) as usize
}

pub(super) enum Shard {
    Connected(ConnectedShard),
    Configured { binding: JournalFile, connection: OnceCell<ConnectedShard> },
}

impl Shard {
    fn from_binding(binding: JournalFile) -> Self {
        Self::Configured { binding, connection: OnceCell::new() }
    }

    pub(super) fn anchor(&self) -> Option<&JournalTrustAnchor> {
        match self {
            Self::Connected(shard) => shard.journal.anchor(),
            Self::Configured { binding, .. } => Some(&binding.anchor),
        }
    }

    pub(super) fn key(&self, key: [u8; 32]) -> Result<StreamKey> {
        match self {
            Self::Connected(shard) => stream_key(shard.journal_id, shard.namespace, key),
            Self::Configured { binding, .. } => stream_key(binding.anchor.journal().0.as_u128(), binding.root, key),
        }
    }

    pub(super) async fn connect(&self) -> Result<&ConnectedShard> {
        match self {
            Self::Connected(shard) => Ok(shard),
            Self::Configured { binding, connection } => connection.get_or_try_init(|| async {
                Ok(ConnectedShard::new(root_stream::connect_journal(binding)?, binding.root))
            }).await,
        }
    }
}

pub(super) struct ConnectedShard {
    pub(super) journal: Arc<dyn ControlJournal>,
    journal_id: u128,
    namespace: StreamId,
    epochs: Mutex<LruCache<StreamId, Epoch>>,
    pub(super) recovery_acknowledgements: AsyncMutex<()>,
}

const EPOCH_HINT_CACHE_ENTRIES: NonZeroUsize = NonZeroUsize::new(4_096).unwrap();

impl ConnectedShard {
    pub(super) fn new(journal: Arc<dyn ControlJournal>, namespace: StreamId) -> Self {
        let journal_id = journal.anchor().map_or(1, |anchor| anchor.journal().0.as_u128());
        Self { journal, journal_id, namespace, epochs: Mutex::new(LruCache::sparse(EPOCH_HINT_CACHE_ENTRIES)),
            recovery_acknowledgements: AsyncMutex::new(()) }
    }

    pub(super) fn epoch_hint(&self, stream: StreamId) -> Epoch {
        self.epochs.lock().unwrap().get(&stream).copied().unwrap_or(Epoch(0))
    }

    pub(super) fn remember_epoch(&self, stream: StreamId, epoch: Epoch) {
        let mut epochs = self.epochs.lock().unwrap();
        let known = epochs.get_or_insert_mut(stream, || epoch);
        *known = (*known).max(epoch);
    }
}

fn stream_key(journal: u128, namespace: StreamId, key: [u8; 32]) -> Result<StreamKey> {
    StreamKey::new(journal, namespace, key).ok_or_else(configuration)
}

#[cfg(test)]
mod tests {
    use std::{fs, path::Path};

    use rtdb_stream_journal::{Journal, Lsn, testing::{Cluster, Options}, text::{genesis_to_text, stream_to_text}};
    use serde_json::json;

    use super::*;
    use crate::multi::activation::{Access, ActivationAuthority, testing::Control};

    const OPERATOR: &str = "urn:logkeeper:client:activation-shard";

    async fn write_binding(cluster: &Cluster, path: &Path) {
        cluster.credentials(OPERATOR).unwrap();
        let root = StreamJournal::fixture_namespace(cluster, 17);
        StreamJournal::for_cluster(cluster, OPERATOR).unwrap().create(root.clone()).await.unwrap();
        fs::write(path, json!({
            "url": cluster.url(),
            "anchor": cluster.anchor_file(),
            "tls_dir": cluster.credentials_dir(OPERATOR),
            "root": stream_to_text(root.stream_id()),
            "root_genesis": genesis_to_text(&root),
        }).to_string()).unwrap();
    }

    #[tokio::test]
    async fn evicted_epoch_hint_is_recovered_from_the_journal() {
        let control = Control::start().await;
        let authority = control.authority(Uuid::new_v4()).await;
        let binding = authority.bootstrap("shop", Uuid::new_v4()).await.unwrap();
        let shard = authority.shard("shop").await.unwrap();
        let stream = authority.control_stream("shop").unwrap();
        let sealed = Epoch(shard.epoch_hint(stream).0 + 2);
        assert_eq!(shard.journal.seal(stream, sealed).await.unwrap(), Lsn(1));
        shard.remember_epoch(stream, sealed);
        shard.epochs.lock().unwrap().resize(NonZeroUsize::MIN);

        authority.bootstrap("other-shop", Uuid::new_v4()).await.unwrap();
        assert_eq!(shard.epoch_hint(stream), Epoch(0));
        authority.close_grants("shop", binding).await.unwrap();
        assert!(shard.epoch_hint(stream) > sealed);
        assert!(authority.status("shop").await.unwrap().grants_closed);
        assert_eq!(shard.journal.head(stream).await.unwrap(), Lsn(2));
    }

    #[tokio::test]
    async fn activation_shards_bootstrap_and_read_with_a_peer_shard_offline() {
        let directory = tempfile::tempdir().unwrap();
        let (first, second) = tokio::join!(Cluster::start(Options::new([OPERATOR])), Cluster::start(Options::new([OPERATOR])));
        let mut first = first.unwrap();
        let mut second = second.unwrap();
        let first_binding = directory.path().join("first.json");
        write_binding(&first, &first_binding).await;
        let second_binding = directory.path().join("second.json");
        write_binding(&second, &second_binding).await;
        let profile_file = directory.path().join("activation.json");
        fs::write(&profile_file, json!({"shards": [&first_binding, &second_binding]}).to_string()).unwrap();
        let profile = ActivationProfile::read(&profile_file).unwrap();
        assert!(ActivationProfile::read(&first_binding).is_err());
        let reversed = ActivationProfile::new(vec![JournalFile::read(&second_binding).unwrap(), JournalFile::read(&first_binding).unwrap()]).unwrap();
        assert_ne!(profile.digest(), reversed.digest());
        assert!(ActivationProfile::new(vec![JournalFile::read(&first_binding).unwrap(), JournalFile::read(&first_binding).unwrap()]).is_err());

        let identity = profile.authority_id();
        assert!(ActivationAuthority::from_profile(reversed, identity, Access::Operator).is_err());
        let operator = ActivationAuthority::from_profile(profile, identity, Access::Operator).unwrap();
        let mut names = (0..256).map(|id| format!("deployment-{id}"));
        let first_name = names.find(|name| operator.shard_number(name).unwrap() == 0).unwrap();
        let second_name = names.find(|name| operator.shard_number(name).unwrap() == 1).unwrap();
        operator.bootstrap(&first_name, Uuid::new_v4()).await.unwrap();
        let first_stream = operator.control_stream(&first_name).unwrap();
        assert_eq!(ActivationProfile::read(&profile_file).unwrap().control_stream(&first_name).unwrap(), first_stream);
        let first_anchor = StreamJournal::for_cluster(&first, OPERATOR).unwrap().anchor().clone();
        assert_eq!(operator.control_anchor(&first_name), Some(&first_anchor));
        for keeper in first.keepers() {
            first.stop(keeper).await.unwrap();
        }

        let expected = operator.bootstrap(&second_name, Uuid::new_v4()).await.unwrap();
        let reader = ActivationAuthority::connect_profile_reader(&profile_file, identity).unwrap();
        assert_eq!(reader.binding(&second_name).await.unwrap(), expected);
        let second_stream = operator.control_stream(&second_name).unwrap();
        assert_ne!(first_stream, second_stream);
        let second_shard = reader.shard(&second_name).await.unwrap();
        assert_eq!(second_shard.journal.head(second_stream).await.unwrap(), Lsn(1));
        let proof = second_shard.journal.inclusion(second_stream, Lsn(1), Lsn(1)).await.unwrap().unwrap();
        let offline = ActivationProfile::read(&profile_file).unwrap();
        let selected = offline.control_anchor(&second_name).unwrap();
        assert_eq!(reader.control_anchor(&second_name), Some(selected));
        assert_eq!(proof.verify(selected).unwrap().stream, second_stream);
        assert!(proof.verify(&first_anchor).is_err());
        first.shutdown().await.unwrap();
        second.shutdown().await.unwrap();
    }
}
