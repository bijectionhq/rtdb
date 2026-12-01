use bytes::Bytes;
use rtdb_lineage::SignedApplicationCut;
use rtdb_stream_journal::Lsn;
use rtdb_storage::{ObjectKey, ObjectVersionHold};
use rtdb_types::PhysicalObjectVersion;
use rtdb_db::PreparedRecoveryBackup;
use rtdb_stream_journal::HistoryArchive;

use crate::multi::activation::{ActivationAuthority, Binding, recovery::Status};

use super::{held_objects::read_published_lineage, *};

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LineageObject {
    sha256: [u8; 32],
    bytes: usize,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct HeldLineage {
    pub(super) object: LineageObject,
    pub(super) manifest: [u8; 32],
    pub(super) version: PhysicalObjectVersion,
    pub(super) prefix: Option<PreparedLineage>,
}

impl HeldLineage {
    pub(super) fn versions(&self) -> impl Iterator<Item = &PhysicalObjectVersion> {
        std::iter::once(&self.version).chain(self.prefix.iter().map(|prefix| &prefix.version))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparedLineage {
    object: LineageObject,
    pub(super) cut: SignedApplicationCut,
    pub(super) floor: Option<SignedApplicationCut>,
    pub(super) version: PhysicalObjectVersion,
}

impl PreparedLineage {
    pub(super) async fn stage(
        candidate: Uuid, archive: &HistoryArchive, cut: SignedApplicationCut, floor: Option<SignedApplicationCut>,
        writes: &dyn ObjectStore, reads: &dyn ObjectStore,
    ) -> Result<Self> {
        let mut bytes = Vec::new();
        archive.write_to(&mut bytes).map_err(|_| invalid())?;
        let object = LineageObject::describe(&bytes);
        let key = object.prefix_key(candidate)?;
        writes.put(&key, Bytes::from(bytes)).await?;
        let observed = reads.observe_fresh_exact(&key, object.bytes).await?;
        if LineageObject::describe(&observed.value) != object { return Err(invalid()); }
        let version = observed.version.ok_or_else(invalid)?;
        Ok(Self { object, cut, floor, version })
    }

    pub(super) fn key(&self, candidate: Uuid) -> Result<ObjectKey> { self.object.prefix_key(candidate) }

    pub(super) fn metadata(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(self).map_err(|_| invalid())
    }

    pub(super) async fn require_version(
        &self, candidate: Uuid, store: &dyn ObjectStore, holds: Option<&dyn ObjectVersionHold>,
    ) -> Result<()> {
        let key = self.key(candidate)?;
        let observed = store.observe_head(&key).await?;
        if observed.version.as_ref() != Some(&self.version) || observed.value.size != self.object.bytes as u64 {
            return Err(invalid());
        }
        if let Some(holds) = holds { holds.require_held(&key, &self.version).await?; }
        Ok(())
    }

    async fn read(&self, candidate: Uuid, store: &dyn ObjectStore, holds: &dyn ObjectVersionHold) -> Result<HistoryArchive> {
        let key = self.key(candidate)?;
        holds.require_held(&key, &self.version).await?;
        let observed = store.observe_fresh_exact(&key, self.object.bytes).await?;
        if observed.version.as_ref() != Some(&self.version) || LineageObject::describe(&observed.value) != self.object {
            return Err(invalid());
        }
        HistoryArchive::read_from(&mut observed.value.as_ref()).map_err(|_| invalid())
    }
}

impl LineageObject {
    pub(super) fn describe(bytes: &[u8]) -> Self {
        Self { sha256: Sha256::digest(bytes).into(), bytes: bytes.len() }
    }

    fn require_description(self) -> Result<()> {
        if self.bytes == 0 || self.bytes > PortableBackup::MAX_BYTES || self.sha256 == [0; 32] {
            return Err(invalid());
        }
        Ok(())
    }

    pub(super) fn key(self, candidate: Uuid, manifest: [u8; 32]) -> Result<ObjectKey> {
        self.require_description()?;
        if manifest == [0; 32] { return Err(invalid()); }
        Ok(ObjectKey::new(format!("db/{candidate}/lineage/{}/{}", digest_hex(&manifest), digest_hex(&self.sha256)))?)
    }

    fn prefix_key(self, candidate: Uuid) -> Result<ObjectKey> {
        self.require_description()?;
        Ok(ObjectKey::new(format!("db/{candidate}/lineage-prefix/{}", digest_hex(&self.sha256)))?)
    }

    pub(super) async fn read(
        self, candidate: Uuid, manifest: [u8; 32], store: &dyn ObjectStore, holds: Option<&dyn ObjectVersionHold>,
    ) -> Result<(PhysicalObjectVersion, Bytes)> {
        let key = self.key(candidate, manifest)?;
        let observed = store.observe_fresh_exact(&key, self.bytes).await?;
        let version = observed.version.ok_or_else(invalid)?;
        if Self::describe(&observed.value) != self { return Err(invalid()); }
        if let Some(holds) = holds { holds.require_held(&key, &version).await?; }
        Ok((version, observed.value))
    }
}

#[derive(Clone, Debug)]
pub(super) struct HeldInclusion {
    database: String,
    authority: Uuid,
    /// The binding file of the activation authority's control journal.
    journal: PathBuf,
    predecessor: Binding,
    source: LineageSource,
    position: Lsn,
    objects: rtdb_s3::S3Config,
}

impl HeldInclusion {
    pub(super) fn parse(mut fields: BTreeMap<String, String>) -> Result<Self> {
        let database = fields.remove("--database").unwrap_or_else(|| DEVELOPMENT_DATABASE.to_owned());
        let authority = backup_uuid(&backup_field(&mut fields, "--authority-id")?)?;
        let journal = PathBuf::from(backup_field(&mut fields, "--authority-journal")?);
        let incarnation = backup_uuid(&backup_field(&mut fields, "--expected-incarnation")?)?;
        let revision = nonzero(&mut fields, "--expected-revision")?;
        let source = LineageSource::parse(&mut fields)?;
        let position = Lsn(nonzero(&mut fields, "--position")?);
        let objects = hosted_s3(&mut fields)?;
        if !fields.is_empty() || !journal.is_absolute() {
            return Err(arguments_error());
        }
        Ok(Self { database, authority, journal, predecessor: Binding { incarnation, revision }, source, position, objects })
    }

    pub(super) async fn run(self) -> Result<Value> {
        let authority = ActivationAuthority::connect_profile_reader(&self.journal, self.authority)?;
        self.run_with_authority(&authority).await
    }

    pub(super) async fn run_with_authority(self, authority: &ActivationAuthority) -> Result<Value> {
        let Status::Published { intent, binding, installation, .. } =
            authority.recovery_status_for_predecessor(&self.database, self.predecessor).await?
        else { return Err(unavailable()); };
        let (manifest, key_hold, objects_sha256, source) =
            installation.signed_lineage_custody().ok_or_else(unavailable)?;
        if source.journal != self.source.anchor.journal().0 || source.stream != self.source.stream
            || !authority.control_anchor(&self.database).ok_or_else(unavailable)?.independent_of(&self.source.anchor)
        {
            return Err(invalid());
        }
        if authority.identity() != self.authority || intent.operation.predecessor != self.predecessor
            || intent.operation.operation_id != key_hold.operation || key_hold.authority != self.authority
            || key_hold.generation.database != binding.incarnation
            || self.position > source.through
        {
            return Err(invalid());
        }
        let intent = activation::operator::attestation::Intent {
            authority_id: self.authority, database: self.database, expected: self.predecessor,
            operation_id: key_hold.operation, cell: intent.destination_cell, incarnation: binding.incarnation,
        };
        let root = ObjectKey::new("multi")?;
        let remotes = BTreeMap::new();
        let inventory = self.objects.versioned_inventory(&root, &remotes).await?;
        inventory.require_versioned().await?;
        let io = IoRegion::new();
        let result = async {
            let store = self.objects.open(&root, &remotes, Arc::clone(&io)).await?;
            let held = read_published_lineage(store.as_ref(), &intent, manifest, key_hold, objects_sha256).await?;
            let versions: Vec<_> = held.versions().cloned().collect();
            let pinned = inventory.pinned_read_store(&versions)?;
            let (version, bytes) = held.object.read(binding.incarnation, manifest, pinned.as_ref(), Some(&inventory)).await?;
            if version != held.version { return Err(invalid()); }
            if let Some(prefix) = held.prefix {
                let (metadata, suffix) = PreparedRecoveryBackup::read_lineage(&bytes)?;
                if metadata != prefix.metadata()? { return Err(invalid()); }
                let archive = prefix.read(binding.incarnation, pinned.as_ref(), &inventory).await?;
                let archive = archive.extend_with(&suffix, &self.source.anchor).map_err(|_| invalid())?;
                return signed_inclusion(archive, source, &self.source.anchor, self.position);
            }
            checked_signed_inclusion(&bytes, source, &self.source.anchor, self.position)
        }.await;
        io.close_and_wait().await;
        result
    }
}

fn checked_signed_inclusion(
    mut bytes: &[u8], source: rtdb_lineage::SignedApplicationCut, anchor: &JournalTrustAnchor, position: Lsn,
) -> Result<Value> {
    let archive = HistoryArchive::read_from(&mut bytes).map_err(|_| invalid())?;
    if !bytes.is_empty() { return Err(invalid()); }
    signed_inclusion(archive, source, anchor, position)
}

fn signed_inclusion(
    archive: HistoryArchive, source: SignedApplicationCut, anchor: &JournalTrustAnchor, position: Lsn,
) -> Result<Value> {
    let cut = archive.cut();
    if cut.journal().0 != source.journal || cut.stream() != source.stream
        || cut.end() != source.through || cut.root() != source.root
    {
        return Err(invalid());
    }
    archive.verify(anchor).map_err(|_| invalid())?;
    let proof = archive.inclusion(position).map_err(|_| invalid())?;
    serde_json::to_value(proof).map_err(|_| invalid())
}

fn nonzero(fields: &mut BTreeMap<String, String>, name: &str) -> Result<u64> {
    backup_field(fields, name)?.parse::<u64>().ok().filter(|value| *value > 0).ok_or_else(arguments_error)
}

pub(super) fn invalid() -> Anomaly {
    Anomaly::incorrect("rtdb/held-lineage-proof", "The retained proof does not match the published recovery cut")
}

pub(super) fn unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/held-lineage-proof-unavailable", "The recovery has no published held lineage proof")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_stream_journal::{Epoch, Journal, StreamJournal};
    use rtdb_stream_journal::testing::{Cluster, Options, genesis};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn signed_held_inclusion_requires_the_published_archive_cut() {
        const PRINCIPAL: &str = "urn:logkeeper:client:held-lineage";
        let cluster = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
        let journal = StreamJournal::for_cluster(&cluster, PRINCIPAL).unwrap();
        let stream = journal.create(genesis(&cluster, 3)).await.unwrap();
        journal.seal(stream, Epoch(1)).await.unwrap();
        let at = Lsn(1);
        journal.append(stream, Epoch(1), at, vec![Bytes::from_static(b"held entry")]).await.unwrap();
        let archive = journal.archive(stream, at).await.unwrap();
        let mut bytes = Vec::new();
        archive.write_to(&mut bytes).unwrap();
        let scope = ApplicationStream { stream, anchor: journal.anchor() };
        let selected = rtdb_lineage::SignedApplicationCut::verify(&archive.cut(), scope).unwrap();

        let proof = checked_signed_inclusion(&bytes, selected, journal.anchor(), at).unwrap();
        let proof: rtdb_stream_journal::HistoryInclusion = serde_json::from_value(proof).unwrap();
        assert_eq!(proof.cut(), archive.cut());
        assert_eq!(proof.verify(journal.anchor()).unwrap().at, at);
        let other = rtdb_lineage::SignedApplicationCut { root: [9; 32], ..selected };
        assert!(checked_signed_inclusion(&bytes, other, journal.anchor(), at).is_err());
    }
}
