use prost::Message;
use rtdb_format::{IID_PREFIX_BYTES, IidPrefixRange, trie::{FileClass, FileMeta}};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp, coord::{Lsn, Version}}, rtdb_value::object::{ObjectName, ObjectRef}, rtdb_value::hash::Digest};
use rtdb_keys::names::{LineageId, UnitSeal};
use sha2::{Digest as _, Sha256};

use crate::catalog::publish::{LiveFile, Publication};
use crate::catalog::proto::{self, publication};
use rtdb_format::table_keys::TrieKey;

/// The record of what a unit's stored bytes are sealed under, if they are sealed.
pub fn sealed_under(seal: Option<(UnitSeal, u32)>) -> Option<publication::SealedUnder> {
    seal.map(|(seal, pages)| publication::SealedUnder {
        lineage: Some(seal.lineage.0.to_vec()), keyring: Some(seal.keyring.to_vec()), object: Some(u32::from(seal.object)),
        pages: Some(pages), overlay: None,
    })
}

impl publication::File {
    /// The exact descriptor bytes retained by a catalog image.
    pub fn descriptor_body(&self) -> Vec<u8> {
        self.encode_to_vec()
    }

    /// Decodes the canonical file body stored by a catalog image.
    pub fn decode_descriptor_body(bytes: &[u8]) -> Result<Self> {
        let file = Self::decode(bytes).map_err(invalid_descriptor)?;
        if file.descriptor_body() != bytes {
            return Err(invalid_descriptor(
                "Noncanonical publication file descriptor",
            ));
        }
        file.check().map_err(invalid_descriptor)?;
        Ok(file)
    }

    /// Commits to the canonical Rust protobuf body of one published file descriptor.
    pub fn descriptor_digest(&self) -> Digest {
        Sha256::digest(self.descriptor_body()).into()
    }

    /// Inline and backfilled index objects, including failed-build markers.
    pub fn index_objects(&self) -> impl Iterator<Item = ([u8; 32], ObjectName)> + '_ {
        let inline = self.sections.iter().filter_map(|section| {
            let identity = section.identity.as_deref()?.try_into().ok()?;
            Some((identity, object_name(section.object.as_ref()?)?))
        });
        let backfilled = self.artefacts.iter().filter_map(|file| {
            let (identity, _) = file.index_sidecar_key().expect("checked sidecar")?;
            Some((identity, object_name(file.object.as_ref()?)?))
        });
        inline.chain(backfilled)
    }

    /// Every object the descriptor names: its data, its metadata and each derived file.
    pub fn object_names(&self) -> impl Iterator<Item = ObjectName> + '_ {
        self.objects().filter_map(object_name)
    }

    /// Every object the descriptor names, with what its stored bytes are sealed under, if they are sealed.
    pub fn sealed_objects(&self) -> impl Iterator<Item = (ObjectName, Option<UnitSeal>)> + '_ {
        self.objects().filter_map(|object| {
            let name = ObjectName::try_from(object.name.clone()?).ok()?;
            Some((name, object.sealed.as_ref().and_then(publication::SealedUnder::seal)))
        })
    }

    fn objects(&self) -> impl Iterator<Item = &publication::PhysicalObject> {
        [self.data.as_ref(), self.metadata.as_ref()]
            .into_iter()
            .flatten()
            .chain(self.artefacts.iter().filter_map(|artefact| artefact.object.as_ref()))
            .chain(self.sections.iter().filter_map(|section| section.object.as_ref()))
    }

    fn check(&self) -> Result<()> {
        self.objects().try_for_each(publication::PhysicalObject::check_seal)?;
        if let Some(summary) = &self.summary {
            summary.iid_prefixes()?;
        }
        Ok(())
    }
}

fn object_name(object: &publication::PhysicalObject) -> Option<ObjectName> {
    object.name.clone()?.try_into().ok()
}

impl publication::Summary {
    /// The `iid` prefixes the summary records, `None` when it records none.
    pub fn iid_prefixes(&self) -> Result<Option<IidPrefixRange>> {
        match (self.first_iid.as_deref(), self.last_iid.as_deref()) {
            (None, None) => Ok(None),
            (Some(first), Some(last)) => {
                let prefix = |bytes: &[u8]| <[u8; IID_PREFIX_BYTES]>::try_from(bytes).map_err(|_| {
                    invalid_publication(format!("A file summary records an iid prefix other than {IID_PREFIX_BYTES} bytes"))
                });
                IidPrefixRange::from_prefixes(prefix(first)?, prefix(last)?).map(Some)
                    .ok_or_else(|| invalid_publication("A file summary's first iid prefix is above its last"))
            }
            _ => Err(invalid_publication("A file summary records one end of its iid range")),
        }
    }

    pub fn with_iid_prefixes(self, range: Option<IidPrefixRange>) -> Self {
        let prefixes = range.map(IidPrefixRange::prefixes);
        Self { first_iid: prefixes.map(|(first, _)| first.to_vec()), last_iid: prefixes.map(|(_, last)| last.to_vec()), ..self }
    }
}

impl publication::PhysicalObject {
    fn check_seal(&self) -> Result<()> {
        let Some(sealed) = &self.sealed else { return Ok(()); };
        for (field, bytes) in [("lineage", &sealed.lineage), ("keyring", &sealed.keyring)] {
            let bytes = bytes.as_deref().ok_or_else(|| missing(&format!("sealed {field}")))?;
            if bytes.len() != 16 {
                return Err(invalid_publication(&format!("Publication sealed {field} is not 16 bytes")));
            }
        }
        let object = sealed.object.ok_or_else(|| missing("sealed object"))?;
        if object > u32::from(u16::MAX) {
            return Err(invalid_publication("Publication sealed object is past a keyring's objects"));
        }
        let pages = sealed.pages.ok_or_else(|| missing("sealed pages"))?;
        if pages == 0 || pages > 1 << 16 {
            return Err(invalid_publication("Publication sealed pages are not within a keyring object's pages"));
        }
        if sealed.overlay.is_some() {
            return Err(invalid_publication("A published object carries no page overlay: only a reader's view of one does"));
        }
        Ok(())
    }
}

impl publication::SealedUnder {
    /// The seal this records, where it is well formed.
    pub fn seal(&self) -> Option<UnitSeal> {
        Some(UnitSeal {
            lineage: LineageId(self.lineage.as_deref()?.try_into().ok()?),
            keyring: self.keyring.as_deref()?.try_into().ok()?,
            object: u16::try_from(self.object?).ok()?,
        })
    }

    /// The unit's page count, each page a leaf of its keyring; a well-formed record has at least one.
    pub fn page_count(&self) -> u32 { self.pages.unwrap_or_default() }
}

impl From<ObjectName> for publication::ObjectName {
    fn from(name: ObjectName) -> Self {
        Self { database_id: Some(name.space.bytes().to_vec()), sequence: Some(name.seq) }
    }
}

#[cfg(test)]
#[test]
fn an_object_name_keeps_its_protobuf_storage_bytes() {
    let name = ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes([0x42; 32]), seq: 42 };
    let encoded = prost::Message::encode_to_vec(&publication::ObjectName::from(name));
    let golden = [0x0a, 0x20].into_iter().chain([0x42; 32]).chain([0x10, 0x2a]).collect::<Vec<_>>();
    assert_eq!(encoded, golden);
    let decoded = <publication::ObjectName as prost::Message>::decode(golden.as_slice()).unwrap();
    assert_eq!(ObjectName::try_from(decoded).unwrap(), name);
}

impl TryFrom<publication::ObjectName> for ObjectName {
    type Error = Anomaly;

    fn try_from(wire: publication::ObjectName) -> Result<Self> {
        Ok(Self {
            space: rtdb_value::object::ObjectSpace::from_bytes(digest(wire.database_id, "object name database id")?),
            seq: wire.sequence.ok_or_else(|| missing("object name sequence"))?,
        })
    }
}

/// Projects a file descriptor onto its history reference: the data object's name and digest.
impl TryFrom<&publication::File> for ObjectRef {
    type Error = Anomaly;

    fn try_from(file: &publication::File) -> Result<Self> {
        let data = file.data.as_ref().ok_or_else(|| missing("output data object"))?;
        Ok(Self {
            name: data.name.clone().ok_or_else(|| missing("output data object name"))?.try_into()?,
            digest: digest(data.sha256.clone(), "output data object digest")?,
        })
    }
}

impl TryFrom<publication::File> for ObjectRef {
    type Error = Anomaly;

    fn try_from(file: publication::File) -> Result<Self> {
        Self::try_from(&file)
    }
}

/// The catalog's view of a published file: its data object, and the level, partition and class its trie key names.
pub fn file_meta(file: &publication::File) -> Result<FileMeta> {
    file_identity(file).map(|(meta, _)| meta)
}

pub(super) fn file_identity(file: &publication::File) -> Result<(FileMeta, Version)> {
    file.check()?;
    let key: TrieKey = file.trie_key.as_deref().ok_or_else(|| missing("output trie key"))?.parse()?;
    let class = match (key.level(), key.recency()) {
        (0, _) => FileClass::L0,
        (_, None) => FileClass::Current,
        (_, Some(_)) => FileClass::Historical,
    };
    let level = u32::try_from(key.level()).map_err(|_| invalid_publication("Publication output level exceeds the catalog's range"))?;
    Ok((FileMeta { object: ObjectRef::try_from(file)?, level, part: key.part().to_vec(), class }, key.through()))
}

/// One table's publication with the full descriptor of each output: the body of a log `Publish` record and of a
/// chained publication frame.
/// The wire form is the one source of truth; the kernel publication and each output's `FileMeta` are its projections,
/// computed once when the record is built, so replay hands the catalog the descriptors a kernel output alone cannot give.
#[derive(Clone, Debug, PartialEq)]
pub struct PublishRecord {
    wire: proto::Publication,
    publication: Publication,
    files: Vec<LiveFile>,
    derivations: Vec<Derivation>,
    retirements: Vec<Retirement>,
}

/// One live trie a derived publication extends, and the derived files it adds, each with the name of its object.
#[derive(Clone, Debug, PartialEq)]
pub struct Derivation {
    trie: ObjectName,
    artefacts: Vec<(ObjectName, publication::DerivedFile)>,
}

impl Derivation {
    /// The data object of the trie the artefacts extend.
    pub fn trie(&self) -> ObjectName { self.trie }
    pub fn artefacts(&self) -> &[(ObjectName, publication::DerivedFile)] { &self.artefacts }

    fn try_from_wire(wire: &publication::Derivation) -> Result<Self> {
        let trie = wire.trie.clone().ok_or_else(|| missing("derivation trie"))?.try_into()?;
        let artefacts = wire.artefacts.iter().map(|artefact| -> Result<_> {
            let object = artefact.object.as_ref().ok_or_else(|| missing("derived file object"))?;
            object.check_seal()?;
            artefact.metadata.as_ref().ok_or_else(|| missing("derived file record"))?;
            artefact.index_sidecar_key()?;
            Ok((object.name.clone().ok_or_else(|| missing("derived file object name"))?.try_into()?, artefact.clone()))
        }).collect::<Result<Vec<_>>>()?;
        if artefacts.is_empty() { return Err(invalid_publication("A derivation adds no derived file")); }
        Ok(Self { trie, artefacts })
    }
}

/// What a derived publication drops from every live trie of its table: every derived file of one definition version,
/// or the one derived file stored under an object name, as when a merge replaces its input runs with its output.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Retirement {
    Version { kind: String, definition: rtdb_format::table_keys::ArtefactId, version: u64 },
    File(ObjectName),
}

impl Retirement {
    /// Whether this retirement drops `file`.
    pub fn matches(&self, file: &publication::DerivedFile) -> bool {
        match self {
            Self::Version { .. } => file.index_sidecar_key().is_ok_and(|key| key.is_none())
                && file.metadata.as_ref().is_some_and(|record| Self::of(record).as_ref() == Some(self)),
            Self::File(name) => file.object.as_ref().and_then(|object| object.name.clone())
                .and_then(|held| ObjectName::try_from(held).ok()) == Some(*name),
        }
    }

    /// A signed section is removed only by its exact object name.
    pub(super) fn matches_section(&self, section: &publication::IndexSection) -> bool {
        matches!(self, Self::File(name) if section.object.as_ref().and_then(object_name) == Some(*name))
    }

    /// The retirement of the definition version `record` was derived for.
    pub fn of(record: &rtdb_format::trie::proto::ArtefactRecord) -> Option<Self> {
        Some(Self::Version {
            kind: record.kind().to_owned(),
            definition: record.artefact_id(),
            version: u64::try_from(record.definition_version()).ok()?,
        })
    }

    fn try_from_wire(wire: &publication::DerivedRetirement) -> Result<Self> {
        match (wire.file.clone(), &wire.kind, wire.definition_ordinal, &wire.encoding, wire.version) {
            (Some(file), None, None, None, None) => Ok(Self::File(file.try_into()?)),
            (None, Some(kind), Some(ordinal), Some(encoding), Some(version)) if !encoding.is_empty() =>
                Ok(Self::Version { kind: kind.clone(), definition: rtdb_format::table_keys::ArtefactId::new(ordinal, encoding.clone()), version }),
            _ => Err(invalid_publication("A retirement names neither exactly a definition version nor exactly a file")),
        }
    }
}

impl From<&Retirement> for publication::DerivedRetirement {
    fn from(retirement: &Retirement) -> Self {
        match retirement {
            Retirement::Version { kind, definition, version } => Self {
                kind: Some(kind.clone()), definition_ordinal: Some(definition.ordinal), encoding: Some(definition.encoding.clone()),
                version: Some(*version), file: None,
            },
            Retirement::File(name) => Self { file: Some((*name).into()), ..Default::default() },
        }
    }
}

/// The publication adding `derivations`' derived files to live tries of `table`, planned against the catalog at `base`.
/// It has no inputs, tail or outputs: each trie keeps its data and metadata objects, and gains the derived files, which are
/// stored under fresh object names.
/// A log `Publish` record and a chained publication frame both carry it.
pub fn derived_publication(table_oid: u32, base: Version, derivations: Vec<(ObjectName, Vec<publication::DerivedFile>)>)
    -> Result<PublishRecord>
{
    PublishRecord::try_from(proto::Publication {
        table_oid: Some(table_oid),
        base: Some(base.0),
        derivations: derivations.into_iter()
            .map(|(trie, artefacts)| publication::Derivation { trie: Some(trie.into()), artefacts })
            .collect(),
        ..Default::default()
    })
}

const INDEX_SIDECAR: &str = "index.sidecar-sections";
const SIGNED_SECTION: &str = "signed-section";
const SECTION_FAILURE: &str = "section-failure";

impl publication::DerivedFile {
    /// One immutable run of a backfilled index section. All runs of the section are published together.
    pub fn index_sidecar(section: publication::IndexSection) -> Result<Self> {
        Self::index_build_record(section, None)
    }

    /// Evidence that a file's section is missing after a build attempt.
    pub fn index_build_failure(section: publication::IndexSection, error: &Anomaly) -> Result<Self> {
        Self::index_build_record(section, Some(error))
    }

    fn index_build_record(section: publication::IndexSection, error: Option<&Anomaly>) -> Result<Self> {
        let length = section.object.as_ref().and_then(|object| object.length)
            .and_then(|length| i64::try_from(length).ok()).ok_or_else(|| missing("section object length"))?;
        let generation = section.generation.and_then(|generation| i64::try_from(generation).ok())
            .ok_or_else(|| missing("section table generation"))?;
        let mut stats = digest(section.identity, "sidecar projection identity")?.to_vec();
        if let Some(error) = error { stats.extend_from_slice(error.code.name.as_bytes()); }
        let file = Self {
            object: section.object,
            metadata: Some(rtdb_format::trie::proto::ArtefactRecord {
                kind: Some(INDEX_SIDECAR.to_owned()),
                encoding: Some(if error.is_some() { SECTION_FAILURE } else { SIGNED_SECTION }.to_owned()),
                definition_version: Some(generation),
                stats: Some(stats),
                scope: Some(rtdb_format::trie::proto::ArtefactScope::Trie as i32),
                file_size: Some(length),
                ..Default::default()
            }),
            planned: None,
        };
        file.index_sidecar_key()?;
        Ok(file)
    }

    pub(crate) fn index_sidecar_key(&self) -> Result<Option<([u8; 32], u64)>> {
        let Some(record) = self.metadata.as_ref().filter(|record| record.kind.as_deref() == Some(INDEX_SIDECAR))
            else { return Ok(None) };
        let stats = record.stats.as_deref().ok_or_else(|| missing("sidecar metadata"))?;
        let (identity, detail) = stats.split_at_checked(32).ok_or_else(|| missing("sidecar projection identity"))?;
        match record.encoding.as_deref() {
            Some(SIGNED_SECTION) if detail.is_empty() => {}
            Some(SECTION_FAILURE) if !detail.is_empty() && std::str::from_utf8(detail).is_ok() => {}
            _ => return Err(invalid_publication("An index sidecar has an invalid encoding")),
        }
        let generation = record.definition_version.and_then(|generation| u64::try_from(generation).ok())
            .ok_or_else(|| missing("sidecar table generation"))?;
        Ok(Some((identity.try_into().expect("32 identity bytes"), generation)))
    }

    /// The derived file naming a trie's exact unit set (SHARD-v2 §5.1 K11): the fingerprints of every unit its rows are
    /// attached to, in the wire form of [`super::UnitSet`], stored as the sealed object `object`. A flush or compaction writes
    /// it with the file, and nothing else does.
    pub fn unit_set(object: publication::PhysicalObject, units: u64) -> Result<Self> {
        let length = object.length.and_then(|length| i64::try_from(length).ok()).ok_or_else(|| missing("unit set object length"))?;
        object.check_seal()?;
        Ok(Self {
            object: Some(object),
            metadata: Some(rtdb_format::trie::proto::ArtefactRecord {
                kind: Some(super::UNIT_SET_KIND.to_owned()),
                encoding: Some(super::UNIT_SET_ENCODING.to_owned()),
                definition_version: Some(0),
                stats: Some(units.to_le_bytes().to_vec()),
                scope: Some(rtdb_format::trie::proto::ArtefactScope::Trie as i32),
                file_size: Some(length),
                ..Default::default()
            }),
            planned: None,
        })
    }

    /// Whether this is a trie's unit set, which no reader of derived files interprets: written with its file, never derived.
    pub fn is_unit_set(&self) -> bool {
        self.metadata.as_ref().is_some_and(|record| record.kind.as_deref() == Some(super::UNIT_SET_KIND))
    }

    pub(crate) fn index_failure(&self) -> Option<&str> {
        let record = self.metadata.as_ref()?;
        if record.kind.as_deref() != Some(INDEX_SIDECAR) || record.encoding.as_deref() != Some(SECTION_FAILURE) { return None; }
        std::str::from_utf8(record.stats.as_deref()?.get(32..)?).ok()
    }
}

/// The derived publication dropping every derived file of each of `retirements` from every live trie of `table`, then
/// adding `derivations`' derived files, planned against the catalog at `base`.
/// Carrying both makes replacing one definition version with the next a single step.
pub fn derived_retirement(table_oid: u32, base: Version, retirements: Vec<Retirement>,
    derivations: Vec<(ObjectName, Vec<publication::DerivedFile>)>) -> Result<PublishRecord>
{
    PublishRecord::try_from(proto::Publication {
        table_oid: Some(table_oid),
        base: Some(base.0),
        derivations: derivations.into_iter()
            .map(|(trie, artefacts)| publication::Derivation { trie: Some(trie.into()), artefacts })
            .collect(),
        retirements: retirements.iter().map(Into::into).collect(),
        ..Default::default()
    })
}

/// The wire messages hold no floating-point field, so their equality is an equivalence.
impl Eq for PublishRecord {}

impl PublishRecord {
    /// The record publishing `outputs` under `publication`, whose kernel outputs must be the descriptors' data objects, in order.
    pub fn new(publication: &Publication, outputs: Vec<publication::File>) -> Result<Self> {
        let Publication { table_oid, base, inputs, tail, outputs: _, drop_markers_below, absorbs_erase, horizon } = publication;
        let record = Self::try_from(proto::Publication {
            table_oid: Some(*table_oid),
            base: Some(base.0),
            inputs: inputs.iter().map(|name| (*name).into()).collect(),
            tail: tail.map(|(lower, upper)| publication::Tail { lower: Some(lower.0), upper: Some(upper.0) }),
            outputs,
            drop_markers_below: drop_markers_below.map(|position| position.0),
            absorbs_erase: absorbs_erase.map(|position| position.0),
            horizon: horizon.map(|horizon| horizon.0),
            pruning_horizon: None,
            derivations: Vec::new(),
            retirements: Vec::new(),
        })?;
        if record.publication != *publication {
            return Err(invalid_publication("Publication outputs are not its descriptors' data objects, in order"));
        }
        Ok(record)
    }

    pub fn wire(&self) -> &proto::Publication { &self.wire }

    pub fn publication(&self) -> &Publication { &self.publication }

    /// Marks a complete-table horizon rewrite as evidence of prefix pruning.
    pub fn certify_pruning(mut self) -> Result<Self> {
        self.wire.pruning_horizon = Some(self.wire.horizon.take().ok_or_else(|| missing("compaction horizon"))?);
        Self::try_from(self.wire)
    }

    pub fn pruning_horizon(&self) -> Option<Timestamp> { self.wire.pruning_horizon.map(Timestamp) }

    /// Validated files in output order.
    pub(super) fn files(&self) -> &[LiveFile] { &self.files }

    /// The live tries a derived publication extends; empty for any other publication.
    pub fn derivations(&self) -> &[Derivation] { &self.derivations }

    /// One backfill publication carries one section identity and generation.
    pub fn index_backfill(&self) -> Option<([u8; 32], u64)> {
        self.derivations.iter().flat_map(Derivation::artefacts)
            .find_map(|(_, file)| file.index_sidecar_key().expect("checked sidecar"))
    }

    /// The definition versions whose derived files this publication drops, before it adds its derivations'.
    pub fn retirements(&self) -> &[Retirement] { &self.retirements }

    /// Whether this is a derived publication: one that only drops or adds derived files of live tries.
    pub fn is_derived(&self) -> bool { !self.derivations.is_empty() || !self.retirements.is_empty() }

    /// What replay folds: `CatalogEvent::Publish(publication, files)`.
    pub fn into_parts(self) -> (Publication, Vec<FileMeta>) {
        (self.publication, self.files.into_iter().map(LiveFile::into_meta).collect())
    }

    /// This record with every derived file it adds marked as planned under `ledgers`, the newest entry of each erase
    /// ledger by issuer, in place of any mark it carried.
    pub fn planned_under(self, ledgers: &[([u8; 16], Option<u64>)]) -> Result<Self> {
        let planned = publication::PlannedMark {
            ledgers: ledgers.iter().map(|(issuer, newest)| publication::PlannedLedger { issuer: Some(issuer.to_vec()), newest: *newest }).collect(),
        };
        let mut wire = self.wire;
        for artefact in wire.derivations.iter_mut().flat_map(|derivation| derivation.artefacts.iter_mut()) {
            artefact.planned = Some(planned.clone());
        }
        Self::try_from(wire)
    }

    /// Refuses a record that adds a derived file with no planned mark: one of a format before the mark, whose files an
    /// erase could not tell from those built after it.
    pub fn check_planned(&self) -> Result<()> {
        match self.derivations.iter().flat_map(Derivation::artefacts).find(|(_, file)| file.planned.is_none()) {
            Some((name, _)) => Err(invalid_publication(format!("The derived file {name:?} records no ledger mark it was planned under"))),
            None => Ok(()),
        }
    }
}

impl publication::DerivedFile {
    /// Whether this file's build was planned before the entry at `position` of `issuer`'s erase ledger, so that the
    /// erase may have reached the rows it read: its mark records an older newest entry of that ledger, none, or no
    /// mark at all.
    pub fn planned_before(&self, issuer: [u8; 16], position: u64) -> bool {
        let Some(planned) = &self.planned else { return true };
        let newest = planned.ledgers.iter().find(|ledger| ledger.issuer.as_deref() == Some(issuer.as_slice())).and_then(|ledger| ledger.newest);
        newest.is_none_or(|newest| newest < position)
    }
}

impl From<&PublishRecord> for proto::Publication {
    fn from(record: &PublishRecord) -> Self { record.wire.clone() }
}

impl TryFrom<proto::Publication> for PublishRecord {
    type Error = Anomaly;

    fn try_from(wire: proto::Publication) -> Result<Self> {
        let files = wire.outputs.iter().cloned().map(LiveFile::new).collect::<Result<_>>()?;
        let publication = Publication::try_from(&wire)?;
        let derivations = wire.derivations.iter().map(Derivation::try_from_wire).collect::<Result<Vec<_>>>()?;
        let retirements = wire.retirements.iter().map(Retirement::try_from_wire).collect::<Result<Vec<_>>>()?;
        if let Some(key) = derivations.iter().flat_map(Derivation::artefacts)
            .find_map(|(_, file)| file.index_sidecar_key().expect("checked sidecar"))
            && (derivations.len() != 1 || !retirements.is_empty()
                || derivations[0].artefacts().iter().any(|(_, file)| {
                    file.index_sidecar_key().expect("checked sidecar") != Some(key)
                        || (file.index_failure().is_some() && derivations[0].artefacts().len() != 1)
                })
                || derivations[0].artefacts().iter().map(|(name, _)| name).collect::<std::collections::BTreeSet<_>>().len()
                    != derivations[0].artefacts().len())
        {
            return Err(invalid_publication("An index sidecar publication must completely cover one file and projection"));
        }
        if !(derivations.is_empty() && retirements.is_empty()) && !(publication.inputs.is_empty() && publication.tail.is_none() && publication.outputs.is_empty()
            && publication.drop_markers_below.is_none() && publication.absorbs_erase.is_none() && publication.horizon.is_none())
        {
            return Err(invalid_publication("A derived publication has inputs, a tail, outputs or a data rewrite field"));
        }
        // A file's unit set is written with the file by its flush or compaction (SHARD-v2 §5.1 K11): no file predates the sets,
        // so none is ever added to a live file by a derived publication.
        if derivations.iter().flat_map(Derivation::artefacts).any(|(_, file)| file.is_unit_set()) {
            return Err(invalid_publication("A unit set is written with its file, never by a derived publication"));
        }
        let mut tries = std::collections::BTreeSet::new();
        if let Some(derivation) = derivations.iter().find(|derivation| !tries.insert(derivation.trie)) {
            return Err(invalid_publication(format!("A derived publication extends {:?} twice", derivation.trie)));
        }
        let mut retired = std::collections::BTreeSet::new();
        if retirements.iter().any(|retirement| !retired.insert(retirement)) {
            return Err(invalid_publication("A derived publication retires one definition version or file twice"));
        }
        if derivations.iter().flat_map(Derivation::artefacts).any(|(_, file)| retirements.iter().any(|retirement| retirement.matches(file))) {
            return Err(invalid_publication("A derived publication adds a derived file it retires"));
        }
        Ok(Self { wire, publication, files, derivations, retirements })
    }
}

impl TryFrom<&proto::Publication> for Publication {
    type Error = Anomaly;

    fn try_from(wire: &proto::Publication) -> Result<Self> {
        if wire.pruning_horizon.is_some() && (wire.horizon.is_some() || wire.tail.is_some() || wire.inputs.is_empty()) {
            return Err(invalid_publication("A pruning horizon requires a nonempty rewrite with no second horizon or flush tail"));
        }
        let table_oid = wire.table_oid.filter(|oid| *oid > 0).ok_or_else(|| missing("publication table oid"))?;
        let tail = wire.tail.as_ref().map(|tail| -> Result<_> {
            let lower = Version(tail.lower.ok_or_else(|| missing("publication tail lower bound"))?);
            let upper = Version(tail.upper.ok_or_else(|| missing("publication tail upper bound"))?);
            if lower >= upper {
                return Err(invalid_publication("Publication tail is empty or reversed"));
            }
            Ok((lower, upper))
        }).transpose()?;
        Ok(Self {
            table_oid,
            base: Lsn(wire.base.ok_or_else(|| missing("publication base"))?),
            inputs: wire.inputs.iter().cloned().map(ObjectName::try_from).collect::<Result<_>>()?,
            tail,
            outputs: wire.outputs.iter().map(ObjectRef::try_from).collect::<Result<_>>()?,
            drop_markers_below: wire.drop_markers_below.map(Version),
            absorbs_erase: wire.absorbs_erase.map(Version),
            horizon: wire.horizon.or(wire.pruning_horizon).map(Timestamp),
        })
    }
}

fn digest(bytes: Option<Vec<u8>>, field: &str) -> Result<Digest> {
    bytes.ok_or_else(|| missing(field))?.try_into()
        .map_err(|_| invalid_publication(format!("Publication {field} is not 32 bytes")))
}

fn missing(field: &str) -> Anomaly {
    invalid_publication(format!("Publication is missing its {field}"))
}

fn invalid_publication(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_PUBLICATION, message)
}

fn invalid_descriptor(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_unit_store::errors::PUBLICATION_DESCRIPTOR, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::id::Iid;

    #[test]
    fn publication_descriptor_digest_hashes_only_the_file_body() {
        let file = publication::File {
            trie_key: Some("test".into()),
            ..Default::default()
        };
        let body = file.descriptor_body();
        assert_eq!(body.as_slice(), b"\x22\x04test");
        assert_eq!(
            publication::File::decode_descriptor_body(&body).unwrap(),
            file
        );
        assert_eq!(
            file.descriptor_digest(),
            [
                0xce, 0xd4, 0xdd, 0x9c, 0xbb, 0xcc, 0x37, 0x14, 0xf7, 0x18, 0x46, 0x2b, 0xb5, 0x78,
                0x7a, 0x6a, 0x6d, 0x7e, 0x70, 0xd0, 0x3c, 0x56, 0xe7, 0x99, 0xfb, 0x0c, 0xd1, 0x7f,
                0x41, 0x99, 0xde, 0x47,
            ]
        );
        let metadata = publication::PhysicalObject { sealed: None,
            sha256: Some(vec![1; 32]),
            ..Default::default()
        };
        assert_ne!(
            publication::File {
                metadata: Some(metadata),
                ..file.clone()
            }
            .descriptor_digest(),
            file.descriptor_digest(),
        );
    }

    fn name(seq: u64) -> ObjectName { ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes([3; 32]), seq } }

    fn descriptor(seq: u64, key: TrieKey) -> publication::File {
        publication::File {
            data: Some(publication::PhysicalObject { sealed: None,
                name: Some(name(seq).into()), sha256: Some(vec![seq as u8; 32]), length: Some(64), version: None,
            }),
            metadata: Some(publication::PhysicalObject { sealed: None,
                name: Some(name(seq + 100).into()), sha256: Some(vec![1; 32]), length: Some(8), version: None,
            }),
            trie_key: Some(key.to_string()),
            ..Default::default()
        }
    }

    fn outputs() -> Vec<publication::File> {
        let recency = rtdb_value::calendar::CivilDate::from_epoch_day(19_000).unwrap();
        vec![
            descriptor(7, TrieKey::new(1, None, vec![], rtdb_value::coord::Version(4)).unwrap()),
            descriptor(8, TrieKey::new(2, Some(recency), vec![3, 0], rtdb_value::coord::Version(4)).unwrap()),
        ]
    }

    fn kernel_publication() -> Publication {
        Publication {
            table_oid: 7,
            base: Lsn(4),
            inputs: vec![name(1), name(2)],
            tail: Some((Version(4), Version(9))),
            outputs: outputs().iter().map(|file| ObjectRef::try_from(file).unwrap()).collect(),
            drop_markers_below: Some(Version(2)),
            absorbs_erase: None, horizon: None,
        }
    }

    #[test]
    fn publish_record_round_trips_its_descriptors_and_projects_their_file_meta() {
        let record = PublishRecord::new(&kernel_publication(), outputs()).unwrap();
        let encoded = proto::Publication::from(&record).encode_to_vec();
        let decoded = PublishRecord::try_from(proto::Publication::decode(encoded.as_slice()).unwrap()).unwrap();
        assert_eq!(decoded, record);
        assert_eq!(decoded.wire().outputs, outputs());
        let (publication, files) = decoded.into_parts();
        assert_eq!(publication, kernel_publication());
        assert_eq!(files.iter().map(|file| (file.object, file.level, file.part.clone(), file.class)).collect::<Vec<_>>(), vec![
            (publication.outputs[0], 1, vec![], FileClass::Current),
            (publication.outputs[1], 2, vec![3, 0], FileClass::Historical),
        ]);
    }

    #[test]
    fn publication_horizon_round_trips_absence_and_exact_time() {
        let mut publication = kernel_publication();
        for horizon in [None, Some(Timestamp(0)), Some(Timestamp(-1)), Some(Timestamp(73))] {
            publication.horizon = horizon;
            let record = PublishRecord::new(&publication, outputs()).unwrap();
            let encoded = record.wire().encode_to_vec();
            let wire = proto::Publication::decode(encoded.as_slice()).unwrap();
            assert_eq!(wire.horizon, horizon.map(|time| time.0));
            let observed = PublishRecord::try_from(wire).unwrap();
            assert_eq!(observed.publication(), &publication);
        }
    }

    #[test]
    fn publication_owned_and_borrowed_descriptors_project_the_same_object() {
        let mut files = outputs();
        let valid = files.pop().unwrap();
        let borrowed = ObjectRef::try_from(&valid).unwrap();
        assert_eq!(ObjectRef::try_from(valid).unwrap(), borrowed);
        let mut invalid = files.pop().unwrap();
        invalid.data = None;
        let borrowed_error = ObjectRef::try_from(&invalid).unwrap_err();
        let owned_error = ObjectRef::try_from(invalid).unwrap_err();
        assert_eq!(owned_error.code, borrowed_error.code);
        assert_eq!(owned_error.message, borrowed_error.message);
    }

    #[test]
    fn publish_record_refuses_outputs_its_descriptors_do_not_name() {
        let mut reordered = outputs();
        reordered.reverse();
        assert!(PublishRecord::new(&kernel_publication(), reordered).is_err());
        assert!(PublishRecord::new(&kernel_publication(), outputs()[..1].to_vec()).is_err());
    }

    #[test]
    fn publish_record_refuses_a_missing_field_an_empty_tail_or_a_keyless_output() {
        let wire = proto::Publication::from(&PublishRecord::new(&kernel_publication(), outputs()).unwrap());
        assert!(PublishRecord::try_from(proto::Publication { base: None, ..wire.clone() }).is_err());
        assert!(PublishRecord::try_from(proto::Publication {
            tail: Some(publication::Tail { lower: Some(9), upper: Some(9) }),
            ..wire.clone()
        }).is_err());
        let mut short = wire.clone();
        short.inputs[0].database_id = Some(vec![3; 31]);
        assert!(PublishRecord::try_from(short).is_err());
        let mut keyless = wire;
        keyless.outputs[0].trie_key = None;
        assert!(PublishRecord::try_from(keyless).is_err());
    }

    fn derived_file(seq: u64) -> publication::DerivedFile {
        publication::DerivedFile {
            object: Some(publication::PhysicalObject { sealed: None, name: Some(name(seq).into()), sha256: Some(vec![9; 32]), length: Some(16), version: None }),
            metadata: Some(rtdb_format::trie::proto::ArtefactRecord { kind: Some("spatial".into()), definition_ordinal: Some(16_390), encoding: Some("f3".into()), definition_version: Some(1),
                ..Default::default() }),
            planned: None,
        }
    }

    #[test]
    fn a_file_summary_records_only_iid_prefixes_and_a_descriptor_with_more_is_refused() {
        let iid = |prefix: u8, rest: u8| {
            let mut bytes = [rest; 16];
            bytes[..IID_PREFIX_BYTES].fill(prefix);
            Iid(bytes)
        };
        let range = IidPrefixRange::covering(iid(9, 0x11), iid(2, 0x22));
        let summary = publication::Summary::default().with_iid_prefixes(Some(range));
        assert_eq!(summary.first_iid.as_deref(), Some([2; IID_PREFIX_BYTES].as_slice()));
        assert_eq!(summary.last_iid.as_deref(), Some([9; IID_PREFIX_BYTES].as_slice()));
        assert_eq!(summary.iid_prefixes().unwrap(), Some(range));
        assert!(range.may_hold(iid(9, 0xff)) && range.may_hold(iid(2, 0)), "a prefix match holds whatever the rest of the iid");
        assert!(!range.may_hold(iid(10, 0)) && !range.may_hold(iid(1, 0xff)));
        assert_eq!(range.bounds(), (iid(2, 0), iid(9, 0xff)));

        let with = |first: Option<Vec<u8>>, last: Option<Vec<u8>>| publication::File {
            summary: Some(publication::Summary { first_iid: first, last_iid: last, ..Default::default() }),
            ..descriptor(1, TrieKey::l0(Version(1)).unwrap())
        };
        assert!(file_meta(&with(summary.first_iid.clone(), summary.last_iid.clone())).is_ok());
        assert!(file_meta(&with(None, None)).is_ok(), "a summary may record no iid range");
        for (first, last) in [
            (Some(iid(2, 0x22).0.to_vec()), Some(iid(9, 0x11).0.to_vec())),
            (Some(vec![2; IID_PREFIX_BYTES]), None),
            (Some(vec![9; IID_PREFIX_BYTES]), Some(vec![2; IID_PREFIX_BYTES])),
        ] {
            let file = with(first, last);
            assert!(file_meta(&file).is_err(), "{:?}", file.summary);
            assert!(publication::File::decode_descriptor_body(&file.descriptor_body()).is_err());
        }
    }

    #[test]
    fn publication_refuses_malformed_seals_on_every_published_object() {
        let valid = publication::SealedUnder { lineage: Some(vec![3; 16]), keyring: Some(vec![4; 16]), object: Some(0), pages: Some(3), overlay: None };
        let mut files = outputs();
        files[0].data.as_mut().unwrap().sealed = Some(valid.clone());
        files[0].metadata.as_mut().unwrap().sealed = Some(valid.clone());
        let mut derived = derived_file(40);
        derived.object.as_mut().unwrap().sealed = Some(valid.clone());
        files[0].artefacts.push(derived.clone());
        let publication = kernel_publication();
        assert!(PublishRecord::new(&publication, files.clone()).is_ok());
        assert!(derived_publication(
            publication.table_oid,
            Version(6),
            vec![(name(7), vec![derived.clone()])],
        ).is_ok());

        for invalid in [
            publication::SealedUnder { lineage: None, ..valid.clone() },
            publication::SealedUnder { lineage: Some(vec![3; 15]), ..valid.clone() },
            publication::SealedUnder { keyring: Some(vec![4; 32]), ..valid.clone() },
            publication::SealedUnder { object: None, ..valid.clone() },
            publication::SealedUnder { object: Some(1 << 16), ..valid.clone() },
            publication::SealedUnder { pages: None, ..valid.clone() },
            publication::SealedUnder { pages: Some(0), ..valid.clone() },
            publication::SealedUnder { overlay: Some(publication::PageOverlay { pages: vec![publication::OverlaidPage {
                page: Some(1), patch: Some("data/d/patches/i/0000000000000001-p.pages".into()), patch_page: Some(1),
            }] }), ..valid.clone() },
        ] {
            let mut candidates = files.clone();
            candidates[0].data.as_mut().unwrap().sealed = Some(invalid.clone());
            assert!(PublishRecord::new(&publication, candidates).is_err());

            let mut candidates = files.clone();
            candidates[0].metadata.as_mut().unwrap().sealed = Some(invalid.clone());
            assert!(PublishRecord::new(&publication, candidates).is_err());

            let mut derived = derived.clone();
            derived.object.as_mut().unwrap().sealed = Some(invalid);
            let mut candidates = files.clone();
            candidates[0].artefacts[0] = derived.clone();
            assert!(publication::File::decode_descriptor_body(&candidates[0].descriptor_body()).is_err());
            assert!(PublishRecord::new(&publication, candidates).is_err());
            assert!(derived_publication(publication.table_oid, Version(6), vec![(name(7), vec![derived])]).is_err());
        }
    }

    #[test]
    fn a_derived_publication_round_trips_with_no_outputs_and_names_its_derived_objects() {
        let table = 7;
        let record = derived_publication(table, Version(6), vec![(name(7), vec![derived_file(40)])]).unwrap();
        let decoded = PublishRecord::try_from(proto::Publication::decode(proto::Publication::from(&record).encode_to_vec().as_slice()).unwrap()).unwrap();
        assert_eq!(decoded, record);
        assert!(decoded.publication().outputs.is_empty() && decoded.files().is_empty());
        assert_eq!(decoded.derivations()[0].trie(), name(7));
        assert_eq!(decoded.derivations()[0].artefacts()[0].0, name(40));

        let mut with_file = descriptor(7, TrieKey::l0(rtdb_value::coord::Version(1)).unwrap());
        with_file.artefacts.push(derived_file(40));
        assert_eq!(with_file.object_names().collect::<Vec<_>>(), vec![name(7), name(107), name(40)]);
    }

    #[test]
    fn a_retirement_round_trips_and_refuses_outputs_a_repeated_version_or_a_file_of_a_version_it_retires() {
        let table = 7;
        let geo = |version| Retirement::Version { kind: "spatial".into(), definition: rtdb_format::table_keys::ArtefactId::new(16_390, "f3"), version };
        let record = derived_retirement(table, Version(6), vec![geo(1)], Vec::new()).unwrap();
        let decoded = PublishRecord::try_from(proto::Publication::decode(proto::Publication::from(&record).encode_to_vec().as_slice()).unwrap()).unwrap();
        assert_eq!(decoded, record);
        assert_eq!(decoded.retirements(), [geo(1)]);
        assert!(decoded.is_derived() && decoded.derivations().is_empty() && decoded.files().is_empty());
        assert!(geo(1).matches(&derived_file(40)) && !geo(2).matches(&derived_file(40)));

        let wire = proto::Publication::from(&record);
        assert!(PublishRecord::try_from(proto::Publication { outputs: outputs(), ..wire.clone() }).is_err());
        assert!(PublishRecord::try_from(proto::Publication { tail: Some(publication::Tail { lower: Some(1), upper: Some(2) }), ..wire }).is_err());
        assert!(derived_retirement(table, Version(6), vec![geo(1), geo(1)], Vec::new()).is_err());
        assert!(derived_retirement(table, Version(6), vec![geo(1)], vec![(name(7), vec![derived_file(40)])]).is_err());
        assert!(derived_retirement(table, Version(6), vec![geo(2)], vec![(name(7), vec![derived_file(40)])]).is_ok());
    }

    #[test]
    fn a_file_retirement_drops_one_derived_file_and_a_merge_retires_its_inputs_beside_its_output() {
        let table = 7;
        let (input, other) = (derived_file(40), derived_file(41));
        assert!(Retirement::File(name(40)).matches(&input) && !Retirement::File(name(40)).matches(&other));
        let merge = derived_retirement(table, Version(6), vec![Retirement::File(name(40)), Retirement::File(name(41))],
            vec![(name(7), vec![derived_file(42)])]).unwrap();
        let decoded = PublishRecord::try_from(proto::Publication::from(&merge)).unwrap();
        assert_eq!(decoded.retirements(), [Retirement::File(name(40)), Retirement::File(name(41))]);
        assert!(derived_retirement(table, Version(6), vec![Retirement::File(name(40))], vec![(name(7), vec![derived_file(40)])]).is_err(),
            "a publication does not retire the file it adds");
        let both = publication::DerivedRetirement { file: Some(name(40).into()),
            ..publication::DerivedRetirement::from(&Retirement::Version { kind: "spatial".into(), definition: rtdb_format::table_keys::ArtefactId::new(16_390, "f3"), version: 1 }) };
        assert!(PublishRecord::try_from(proto::Publication { retirements: vec![both], ..proto::Publication::from(&merge) }).is_err());
    }

    #[test]
    fn a_derived_publication_refuses_outputs_a_repeated_trie_or_no_derived_file() {
        let table = 7;
        let wire = proto::Publication::from(&derived_publication(table, Version(6), vec![(name(7), vec![derived_file(40)])]).unwrap());
        assert!(PublishRecord::try_from(proto::Publication { outputs: outputs(), ..wire.clone() }).is_err());
        assert!(PublishRecord::try_from(proto::Publication { inputs: vec![name(1).into()], ..wire.clone() }).is_err());
        assert!(derived_publication(table, Version(6), vec![(name(7), vec![derived_file(40)]), (name(7), vec![derived_file(41)])]).is_err());
        assert!(derived_publication(table, Version(6), vec![(name(7), vec![])]).is_err());
        let set = publication::DerivedFile::unit_set(publication::PhysicalObject {
            name: Some(name(9).into()), sha256: Some(vec![1; 32]), length: Some(8), ..Default::default()
        }, 2).unwrap();
        assert!(derived_publication(table, Version(6), vec![(name(7), vec![set])]).is_err(),
            "a unit set is written with its file, never derived (SHARD-v2 §5.1 K11)");
        let mut unnamed = derived_file(40);
        unnamed.object.as_mut().unwrap().name = None;
        assert!(derived_publication(table, Version(6), vec![(name(7), vec![unnamed])]).is_err());
    }

    #[test]
    fn publication_descriptor_decode_requires_the_exact_canonical_body() {
        let file = publication::File {
            trie_key: Some("test".into()),
            ..Default::default()
        };
        let body = file.descriptor_body();
        for suffix in [body.as_slice(), b"\xa0\x06\x01".as_slice()] {
            let reencoded = [body.as_slice(), suffix].concat();
            assert_eq!(
                publication::File::decode(reencoded.as_slice()).unwrap(),
                file
            );
            assert!(publication::File::decode_descriptor_body(&reencoded).is_err());
        }
        let truncated = &body[..body.len() - 1];
        assert!(publication::File::decode_descriptor_body(truncated).is_err());
    }
}
