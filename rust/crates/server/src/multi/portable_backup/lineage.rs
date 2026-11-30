use bytes::Bytes;
use legacy_journal::Lsn;
use rtdb_storage::{ObjectKey, ObjectVersionHold};
use rtdb_types::PhysicalObjectVersion;
use rtdb_stream_journal::{HistoryArchive, authenticated::Archive};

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
}

impl LineageObject {
    pub(super) fn describe(bytes: &[u8]) -> Self {
        Self { sha256: Sha256::digest(bytes).into(), bytes: bytes.len() }
    }

    pub(super) fn key(self, candidate: Uuid, manifest: [u8; 32]) -> Result<ObjectKey> {
        if self.bytes == 0 || self.bytes > PortableBackup::MAX_BYTES || self.sha256 == [0; 32] || manifest == [0; 32] {
            return Err(invalid());
        }
        Ok(ObjectKey::new(format!("db/{candidate}/lineage/{}/{}", digest_hex(&manifest), digest_hex(&self.sha256)))?)
    }

    pub(super) async fn read(
        self, candidate: Uuid, manifest: [u8; 32], store: &dyn ObjectStore, holds: Option<&dyn ObjectVersionHold>,
    ) -> Result<(HeldLineage, Bytes)> {
        let key = self.key(candidate, manifest)?;
        let observed = store.observe_fresh_exact(&key, self.bytes).await?;
        let version = observed.version.ok_or_else(invalid)?;
        if Self::describe(&observed.value) != self { return Err(invalid()); }
        if let Some(holds) = holds { holds.require_held(&key, &version).await?; }
        Ok((HeldLineage { object: self, manifest, version }, observed.value))
    }
}

enum PublishedCut {
    Catalog(rtdb_db::AuthenticatedCut),
    Signed(rtdb_lineage::SignedApplicationCut),
}

impl PublishedCut {
    fn through(&self) -> Lsn {
        match self {
            Self::Catalog(cut) => cut.end(),
            Self::Signed(cut) => cut.through,
        }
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
        let source = match (
            fields.remove("--catalog-root"),
            fields.remove("--application-anchor"),
            fields.remove("--application-stream"),
        ) {
            (Some(root), None, None) => LineageSource::Catalog(CatalogRoot(activation::operator::hex_digest(root)?)),
            (None, Some(anchor), Some(stream)) => LineageSource::Signed {
                anchor: JournalTrustAnchor::read(Path::new(&anchor)).map_err(|_| arguments_error())?,
                stream: rtdb_stream_journal::text::stream_from_text(&stream).ok_or_else(arguments_error)?,
            },
            _ => return Err(arguments_error()),
        };
        let position = Lsn(nonzero(&mut fields, "--position")?);
        let objects = hosted_s3(&mut fields)?;
        if !fields.is_empty() || !journal.is_absolute() {
            return Err(arguments_error());
        }
        Ok(Self { database, authority, journal, predecessor: Binding { incarnation, revision }, source, position, objects })
    }

    pub(super) async fn run(self) -> Result<Value> {
        let authority = ActivationAuthority::connect_reader(&crate::config::JournalFile::read(&self.journal)?, self.authority).await?;
        self.run_with_authority(&authority).await
    }

    pub(super) async fn run_with_authority(self, authority: &ActivationAuthority) -> Result<Value> {
        let Status::Published { intent, binding, installation, .. } =
            authority.recovery_status_for_predecessor(&self.database, self.predecessor).await?
        else { return Err(unavailable()); };
        let (manifest, key_hold, objects_sha256, source) = match &self.source {
            LineageSource::Catalog(root) => {
                let (manifest, hold, digest, cut) = installation.lineage_custody().ok_or_else(unavailable)?;
                if cut.catalog_root != *root {
                    return Err(invalid());
                }
                (manifest, hold, digest, PublishedCut::Catalog(cut))
            }
            LineageSource::Signed { anchor, stream } => {
                let (manifest, hold, digest, cut) = installation.signed_lineage_custody().ok_or_else(unavailable)?;
                if cut.journal != anchor.journal().0 || cut.stream != *stream
                    || !authority.control_anchor().ok_or_else(unavailable)?.independent_of(anchor)
                {
                    return Err(invalid());
                }
                (manifest, hold, digest, PublishedCut::Signed(cut))
            }
        };
        if authority.identity() != self.authority || intent.operation.predecessor != self.predecessor
            || intent.operation.operation_id != key_hold.operation || key_hold.authority != self.authority
            || key_hold.generation.database != binding.incarnation
            || self.position > source.through()
        {
            return Err(invalid());
        }
        let intent = activation::operator::attestation::Intent {
            authority_id: self.authority, database: self.database, expected: self.predecessor,
            operation_id: key_hold.operation, cell: intent.destination_cell,
        };
        let root = ObjectKey::new("multi")?;
        let remotes = BTreeMap::new();
        let inventory = self.objects.versioned_inventory(&root, &remotes).await?;
        inventory.require_versioned().await?;
        let io = IoRegion::new();
        let result = async {
            let store = self.objects.open(&root, &remotes, Arc::clone(&io)).await?;
            let held = read_published_lineage(store.as_ref(), &intent, manifest, key_hold, objects_sha256).await?;
            let pinned = inventory.pinned_read_store(std::slice::from_ref(&held.version))?;
            let (observed, bytes) = held.object.read(binding.incarnation, manifest, pinned.as_ref(), Some(&inventory)).await?;
            if observed != held { return Err(invalid()); }
            match (&self.source, source) {
                (LineageSource::Catalog(_), PublishedCut::Catalog(source)) => checked_inclusion(&bytes, source, self.position),
                (LineageSource::Signed { anchor, .. }, PublishedCut::Signed(source)) => {
                    checked_signed_inclusion(&bytes, source, anchor, self.position)
                }
                _ => Err(invalid()),
            }
        }.await;
        io.close_and_wait().await;
        result
    }
}

fn checked_inclusion(bytes: &[u8], source: rtdb_db::AuthenticatedCut, position: Lsn) -> Result<Value> {
    let mut input = bytes;
    let archive = Archive::read_from(&mut input).map_err(|_| invalid())?;
    if !input.is_empty() || archive.signed_head.head != source.head { return Err(invalid()); }
    archive.verify(source.catalog_root).map_err(|_| invalid())?;
    let proof = archive.inclusion(position).map_err(|_| invalid())?;
    serde_json::to_value(proof).map_err(|_| invalid())
}

fn checked_signed_inclusion(
    mut bytes: &[u8], source: rtdb_lineage::SignedApplicationCut, anchor: &JournalTrustAnchor, position: Lsn,
) -> Result<Value> {
    let archive = HistoryArchive::read_from(&mut bytes).map_err(|_| invalid())?;
    let cut = archive.cut();
    if !bytes.is_empty() || cut.journal().0 != source.journal || cut.stream() != source.stream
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
    use stream_logkeeper::stream::testing::{Cluster, Options};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn signed_held_inclusion_requires_the_published_archive_cut() {
        const PRINCIPAL: &str = "urn:logkeeper:client:held-lineage";
        let cluster = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
        let journal = StreamJournal::for_cluster(&cluster, PRINCIPAL).unwrap();
        let stream = journal.create(cluster.genesis(3)).await.unwrap();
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
