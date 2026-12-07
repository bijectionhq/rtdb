use prost::Message;
use crate::trie::{FileClass, FileMeta};
use {rtdb_value::{error::{Anomaly, Result}, id::Iid, timestamp::Timestamp, coord::{Lsn, Version}}, rtdb_budget::kernel::{self, Digest, DatabaseId, ObjectRef}};
use sha2::{Digest as _, Sha256};

use crate::log::proto::{self, publication};
use rtdb_columnar::object_keys::TrieKey;

/// The record of what a unit's stored bytes are sealed under, if they are sealed.
pub fn sealed_under(seal: Option<(kernel::UnitSeal, u32)>) -> Option<publication::SealedUnder> {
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

    /// Every object the descriptor names: its data, its metadata and each derived file.
    pub fn object_names(&self) -> impl Iterator<Item = kernel::ObjectName> + '_ {
        self.objects().filter_map(|object| kernel::ObjectName::try_from(object.name.clone()?).ok())
    }

    /// Every object the descriptor names, with what its stored bytes are sealed under, if they are sealed.
    pub fn sealed_objects(&self) -> impl Iterator<Item = (kernel::ObjectName, Option<kernel::UnitSeal>)> + '_ {
        self.objects().filter_map(|object| {
            let name = kernel::ObjectName::try_from(object.name.clone()?).ok()?;
            Some((name, object.sealed.as_ref().and_then(publication::SealedUnder::seal)))
        })
    }

    fn objects(&self) -> impl Iterator<Item = &publication::PhysicalObject> {
        [self.data.as_ref(), self.metadata.as_ref()]
            .into_iter()
            .flatten()
            .chain(self.artefacts.iter().filter_map(|artefact| artefact.object.as_ref()))
    }

    fn check(&self) -> Result<()> {
        self.objects().try_for_each(publication::PhysicalObject::check_seal)?;
        if let Some(summary) = &self.summary {
            summary.iid_prefixes()?;
            summary.custody()?;
        }
        Ok(())
    }
}

/// How many leading bytes of an `iid` a file's summary records.
pub const IID_PREFIX_BYTES: usize = 4;

/// The `iid` range a file's summary records, each end cut to its first [`IID_PREFIX_BYTES`].
/// The catalog holds a file's descriptor, so it holds only these prefixes; the full `iid`s stay in the sealed meta file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IidPrefixRange {
    first: [u8; IID_PREFIX_BYTES],
    last: [u8; IID_PREFIX_BYTES],
}

fn iid_prefix(iid: Iid) -> [u8; IID_PREFIX_BYTES] {
    iid.0[..IID_PREFIX_BYTES].try_into().expect("an iid is longer than its prefix")
}

impl IidPrefixRange {
    /// The range of a file holding the `iid`s `a` and `b` and none outside them.
    pub fn covering(a: Iid, b: Iid) -> Self { Self { first: iid_prefix(a.min(b)), last: iid_prefix(a.max(b)) } }

    pub fn join(self, other: Self) -> Self { Self { first: self.first.min(other.first), last: self.last.max(other.last) } }

    /// Whether a file of this range may hold `iid`.
    pub fn may_hold(self, iid: Iid) -> bool { (self.first..=self.last).contains(&iid_prefix(iid)) }

    /// The widest inclusive `iid` bounds the prefixes admit.
    pub fn bounds(self) -> (Iid, Iid) {
        let (mut lower, mut upper) = ([0; 16], [u8::MAX; 16]);
        lower[..IID_PREFIX_BYTES].copy_from_slice(&self.first);
        upper[..IID_PREFIX_BYTES].copy_from_slice(&self.last);
        (Iid(lower), Iid(upper))
    }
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
                let (first, last) = (prefix(first)?, prefix(last)?);
                if first > last { return Err(invalid_publication("A file summary's first iid prefix is above its last")); }
                Ok(Some(IidPrefixRange { first, last }))
            }
            _ => Err(invalid_publication("A file summary records one end of its iid range")),
        }
    }

    pub fn with_iid_prefixes(self, range: Option<IidPrefixRange>) -> Self {
        Self { first_iid: range.map(|range| range.first.to_vec()), last_iid: range.map(|range| range.last.to_vec()), ..self }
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
    pub fn seal(&self) -> Option<kernel::UnitSeal> {
        Some(kernel::UnitSeal {
            lineage: kernel::LineageId(self.lineage.as_deref()?.try_into().ok()?),
            keyring: self.keyring.as_deref()?.try_into().ok()?,
            object: u16::try_from(self.object?).ok()?,
        })
    }

    /// The unit's page count, each page a leaf of its keyring; a well-formed record has at least one.
    pub fn page_count(&self) -> u32 { self.pages.unwrap_or_default() }
}

impl From<kernel::ObjectName> for publication::ObjectName {
    fn from(name: kernel::ObjectName) -> Self {
        Self { database_id: Some(name.database_id.0.to_vec()), sequence: Some(name.seq) }
    }
}

impl TryFrom<publication::ObjectName> for kernel::ObjectName {
    type Error = Anomaly;

    fn try_from(wire: publication::ObjectName) -> Result<Self> {
        Ok(Self {
            database_id: DatabaseId(digest(wire.database_id, "object name database id")?),
            seq: wire.sequence.ok_or_else(|| missing("object name sequence"))?,
        })
    }
}

/// Projects a file descriptor onto the kernel's view of it: the data object's name and digest.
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
    file.check()?;
    let key: TrieKey = file.trie_key.as_deref().ok_or_else(|| missing("output trie key"))?.parse()?;
    let class = match (key.level(), key.recency()) {
        (0, _) => FileClass::L0,
        (_, None) => FileClass::Current,
        (_, Some(_)) => FileClass::Historical,
    };
    let level = u32::try_from(key.level()).map_err(|_| invalid_publication("Publication output level exceeds the catalog's range"))?;
    Ok(FileMeta { object: ObjectRef::try_from(file)?, level, part: key.part().to_vec(), class })
}

/// The `FileMeta` of each of `wire`'s outputs, in output order.
pub fn publication_files(wire: &proto::Publication) -> Result<Vec<FileMeta>> {
    wire.outputs.iter().map(file_meta).collect()
}

/// One table's publication with the full descriptor of each output: the body of a log `Publish` record and of a
/// chained publication frame.
/// The wire form is the one source of truth; the kernel publication and each output's `FileMeta` are its projections,
/// computed once when the record is built, so replay hands the catalog the descriptors a kernel output alone cannot give.
#[derive(Clone, Debug, PartialEq)]
pub struct PublishRecord {
    wire: proto::Publication,
    publication: kernel::Publication,
    files: Vec<FileMeta>,
    derivations: Vec<Derivation>,
    retirements: Vec<Retirement>,
    filtered_custody: std::collections::BTreeSet<crate::CustodyGroup>,
}

/// One live trie a derived publication extends, and the derived files it adds, each with the name of its object.
#[derive(Clone, Debug, PartialEq)]
pub struct Derivation {
    trie: kernel::ObjectName,
    artefacts: Vec<(kernel::ObjectName, publication::DerivedFile)>,
}

impl Derivation {
    /// The data object of the trie the artefacts extend.
    pub fn trie(&self) -> kernel::ObjectName { self.trie }
    pub fn artefacts(&self) -> &[(kernel::ObjectName, publication::DerivedFile)] { &self.artefacts }

    fn try_from_wire(wire: &publication::Derivation) -> Result<Self> {
        let trie = wire.trie.clone().ok_or_else(|| missing("derivation trie"))?.try_into()?;
        let artefacts = wire.artefacts.iter().map(|artefact| -> Result<_> {
            let object = artefact.object.as_ref().ok_or_else(|| missing("derived file object"))?;
            object.check_seal()?;
            artefact.metadata.as_ref().ok_or_else(|| missing("derived file record"))?;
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
    Version { kind: String, definition: rtdb_columnar::object_keys::ArtefactId, version: u64 },
    File(kernel::ObjectName),
}

impl Retirement {
    /// Whether this retirement drops `file`.
    pub fn matches(&self, file: &publication::DerivedFile) -> bool {
        match self {
            Self::Version { .. } => file.metadata.as_ref().is_some_and(|record| Self::of(record).as_ref() == Some(self)),
            Self::File(name) => file.object.as_ref().and_then(|object| object.name.clone())
                .and_then(|held| kernel::ObjectName::try_from(held).ok()) == Some(*name),
        }
    }

    /// The retirement of the definition version `record` was derived for.
    pub fn of(record: &proto::ArtefactRecord) -> Option<Self> {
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
                Ok(Self::Version { kind: kind.clone(), definition: rtdb_columnar::object_keys::ArtefactId::new(ordinal, encoding.clone()), version }),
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
pub fn derived_publication(table_oid: u32, base: Version, derivations: Vec<(kernel::ObjectName, Vec<publication::DerivedFile>)>)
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

/// The derived publication dropping every derived file of each of `retirements` from every live trie of `table`, then
/// adding `derivations`' derived files, planned against the catalog at `base`.
/// Carrying both makes replacing one definition version with the next a single step.
pub fn derived_retirement(table_oid: u32, base: Version, retirements: Vec<Retirement>,
    derivations: Vec<(kernel::ObjectName, Vec<publication::DerivedFile>)>) -> Result<PublishRecord>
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
    pub fn new(publication: &kernel::Publication, outputs: Vec<publication::File>) -> Result<Self> {
        let kernel::Publication { table_oid, base, inputs, tail, outputs: _, drop_markers_below, absorbs_erase, horizon } = publication;
        let record = Self::try_from(proto::Publication {
            table_oid: Some(*table_oid),
            base: Some(base.0),
            inputs: inputs.iter().map(|name| (*name).into()).collect(),
            tail: tail.map(|(lower, upper)| publication::Tail { lower: Some(lower.0), upper: Some(upper.0) }),
            outputs,
            drop_markers_below: drop_markers_below.map(|position| position.0),
            absorbs_erase: absorbs_erase.map(|position| position.0),
            horizon: horizon.map(|horizon| horizon.0),
            derivations: Vec::new(),
            retirements: Vec::new(),
            filtered_custody: None,
            ordered_index_erase: None,
        })?;
        if record.publication != *publication {
            return Err(invalid_publication("Publication outputs are not its descriptors' data objects, in order"));
        }
        Ok(record)
    }

    /// This record with the custody groups its plan masked whose revocations still tainted an input, which its outputs'
    /// indexes may exclude; at most [`crate::CUSTODY_INDEX_GROUPS`] of them.
    pub fn filtering(self, groups: &std::collections::BTreeSet<crate::CustodyGroup>) -> Result<Self> {
        if groups.is_empty() { return Ok(self); }
        Self::try_from(proto::Publication { filtered_custody: Some(crate::custody_index::custody_groups_to_wire(groups)), ..self.wire })
    }

    pub fn wire(&self) -> &proto::Publication { &self.wire }

    pub fn ordered_index_erase(&self) -> Option<Version> { self.wire.ordered_index_erase.map(Version) }

    /// The custody groups the plan masked whose revocations still tainted an input: an output's index may exclude only
    /// these.
    pub fn filtered_custody(&self) -> &std::collections::BTreeSet<crate::CustodyGroup> { &self.filtered_custody }

    pub fn publication(&self) -> &kernel::Publication { &self.publication }

    /// The `FileMeta` of each output, in output order.
    pub fn files(&self) -> &[FileMeta] { &self.files }

    /// The live tries a derived publication extends; empty for any other publication.
    pub fn derivations(&self) -> &[Derivation] { &self.derivations }

    /// The definition versions whose derived files this publication drops, before it adds its derivations'.
    pub fn retirements(&self) -> &[Retirement] { &self.retirements }

    /// Whether this is a derived publication: one that only drops or adds derived files of live tries.
    pub fn is_derived(&self) -> bool { !self.derivations.is_empty() || !self.retirements.is_empty() }

    /// What replay folds: `CatalogEvent::Publish(publication, files)`.
    pub fn into_parts(self) -> (kernel::Publication, Vec<FileMeta>) { (self.publication, self.files) }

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
    pub(crate) fn check_planned(&self) -> Result<()> {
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
        let files = publication_files(&wire)?;
        let publication = kernel::Publication::try_from(&wire)?;
        let derivations = wire.derivations.iter().map(Derivation::try_from_wire).collect::<Result<Vec<_>>>()?;
        let retirements = wire.retirements.iter().map(Retirement::try_from_wire).collect::<Result<Vec<_>>>()?;
        if !(derivations.is_empty() && retirements.is_empty()) && !(publication.inputs.is_empty() && publication.tail.is_none() && publication.outputs.is_empty()
            && publication.drop_markers_below.is_none() && publication.absorbs_erase.is_none() && publication.horizon.is_none())
        {
            return Err(invalid_publication("A derived publication has inputs, a tail, outputs or a data rewrite field"));
        }
        if let Some(erase) = wire.ordered_index_erase
            && (erase > publication.base.0 || derivations.is_empty() || derivations.iter().flat_map(Derivation::artefacts)
                .any(|(_, file)| file.metadata.as_ref().is_none_or(|record| record.kind() != rtdb_columnar::object_keys::ORDERED_INDEX_ARTEFACT_KIND)))
        {
            return Err(invalid_publication("Only ordered index packs may witness an erase at or before their planning cut"));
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
        let filtered_custody = match &wire.filtered_custody {
            None => std::collections::BTreeSet::new(),
            Some(groups) => {
                let groups = crate::custody_index::custody_groups_of_wire(groups, "A publication's filter set")?;
                if groups.is_empty() || publication.inputs.is_empty() {
                    return Err(invalid_publication("A publication records an empty filter set, or one with no input to filter"));
                }
                groups
            }
        };
        Ok(Self { wire, publication, files, derivations, retirements, filtered_custody })
    }
}

impl TryFrom<&proto::Publication> for kernel::Publication {
    type Error = Anomaly;

    fn try_from(wire: &proto::Publication) -> Result<Self> {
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
            inputs: wire.inputs.iter().cloned().map(kernel::ObjectName::try_from).collect::<Result<_>>()?,
            tail,
            outputs: wire.outputs.iter().map(ObjectRef::try_from).collect::<Result<_>>()?,
            drop_markers_below: wire.drop_markers_below.map(Version),
            absorbs_erase: wire.absorbs_erase.map(Version),
            horizon: wire.horizon.map(Timestamp),
        })
    }
}

impl From<kernel::Removed> for proto::Removed {
    fn from(removed: kernel::Removed) -> Self {
        Self { names: removed.names.into_iter().map(Into::into).collect() }
    }
}

impl TryFrom<proto::Removed> for kernel::Removed {
    type Error = Anomaly;

    fn try_from(wire: proto::Removed) -> Result<Self> {
        Ok(Self { names: wire.names.into_iter().map(kernel::ObjectName::try_from).collect::<Result<_>>()? })
    }
}

fn digest(bytes: Option<Vec<u8>>, field: &str) -> Result<Digest> {
    bytes.ok_or_else(|| missing(field))?.try_into()
        .map_err(|_| invalid_publication(format!("Publication {field} is not 32 bytes")))
}

fn missing(field: &str) -> Anomaly {
    invalid_publication(format!("Publication is missing its {field}"))
}

pub(crate) fn invalid_publication(message: impl Into<String>) -> Anomaly {
    Anomaly::incorrect("rtdb.format/invalid-publication", message)
}

fn invalid_descriptor(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.format/publication-descriptor", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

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

    fn name(seq: u64) -> kernel::ObjectName { kernel::ObjectName { database_id: DatabaseId([3; 32]), seq } }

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

    fn kernel_publication() -> kernel::Publication {
        kernel::Publication {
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
        let removed = kernel::Removed { names: publication.inputs.clone() };
        assert_eq!(kernel::Removed::try_from(proto::Removed::from(removed.clone())).unwrap(), removed);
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
            metadata: Some(proto::ArtefactRecord { kind: Some("spatial".into()), definition_ordinal: Some(16_390), encoding: Some("f3".into()), definition_version: Some(1),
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
    fn a_descriptor_whose_summary_lists_a_malformed_custody_index_is_refused() {
        let with = |groups: Vec<Vec<u8>>| publication::File {
            summary: Some(publication::Summary { custody: Some(publication::CustodyGroups { groups }), ..Default::default() }),
            ..descriptor(1, TrieKey::l0(Version(1)).unwrap())
        };
        let listed = with(vec![vec![1; 16], vec![2; 16]]);
        assert_eq!(publication::File::decode_descriptor_body(&listed.descriptor_body()).unwrap(), listed);
        for file in [with(vec![vec![1; 17]]), with(vec![vec![2; 16], vec![1; 16]])] {
            assert!(file_meta(&file).is_err(), "{:?}", file.summary);
            assert!(publication::File::decode_descriptor_body(&file.descriptor_body()).is_err());
        }
    }

    #[test]
    fn a_publication_records_a_well_formed_filter_set_only_where_it_has_inputs() {
        let record = PublishRecord::new(&kernel_publication(), outputs()).unwrap();
        let groups = std::collections::BTreeSet::from([[3; 16], [1; 16]]);
        let filtering = record.clone().filtering(&groups).unwrap();
        assert_eq!(filtering.filtered_custody(), &groups);
        assert_eq!(PublishRecord::try_from(proto::Publication::from(&filtering)).unwrap(), filtering);
        assert_eq!(record.clone().filtering(&Default::default()).unwrap(), record, "an empty filter set is recorded as none");
        let wire = proto::Publication::from(&record);
        for filtered in [
            Vec::new(),
            vec![vec![2; 16], vec![1; 16]],
            vec![vec![1; 15]],
            (0..=crate::CUSTODY_INDEX_GROUPS as u8).map(|group| vec![group; 16]).collect(),
        ] {
            let filtered_custody = Some(publication::CustodyGroups { groups: filtered });
            assert!(PublishRecord::try_from(proto::Publication { filtered_custody, ..wire.clone() }).is_err());
        }
        let flush = proto::Publication { inputs: Vec::new(), filtered_custody: Some(publication::CustodyGroups { groups: vec![vec![1; 16]] }), ..wire };
        assert!(PublishRecord::try_from(flush).is_err(), "a publication with no input filters nothing");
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
        let geo = |version| Retirement::Version { kind: "spatial".into(), definition: rtdb_columnar::object_keys::ArtefactId::new(16_390, "f3"), version };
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
            ..publication::DerivedRetirement::from(&Retirement::Version { kind: "spatial".into(), definition: rtdb_columnar::object_keys::ArtefactId::new(16_390, "f3"), version: 1 }) };
        assert!(PublishRecord::try_from(proto::Publication { retirements: vec![both], ..proto::Publication::from(&merge) }).is_err());
    }

    #[test]
    fn only_a_pack_built_after_the_witnessed_erase_can_decode_with_a_witness() {
        let record = derived_publication(7, Version(6), vec![(name(7), vec![derived_file(40)])]).unwrap();
        let mut wire = proto::Publication::from(&record);
        wire.ordered_index_erase = Some(5);
        assert!(PublishRecord::try_from(wire.clone()).is_err());
        wire.derivations[0].artefacts[0].metadata.as_mut().unwrap().kind = Some(rtdb_columnar::object_keys::ORDERED_INDEX_ARTEFACT_KIND.into());
        let accepted = PublishRecord::try_from(wire.clone()).unwrap();
        assert_eq!(accepted.ordered_index_erase(), Some(Version(5)));
        wire.ordered_index_erase = Some(7);
        assert!(PublishRecord::try_from(wire).is_err());
    }

    #[test]
    fn a_derived_publication_refuses_outputs_a_repeated_trie_or_no_derived_file() {
        let table = 7;
        let wire = proto::Publication::from(&derived_publication(table, Version(6), vec![(name(7), vec![derived_file(40)])]).unwrap());
        assert!(PublishRecord::try_from(proto::Publication { outputs: outputs(), ..wire.clone() }).is_err());
        assert!(PublishRecord::try_from(proto::Publication { inputs: vec![name(1).into()], ..wire.clone() }).is_err());
        assert!(derived_publication(table, Version(6), vec![(name(7), vec![derived_file(40)]), (name(7), vec![derived_file(41)])]).is_err());
        assert!(derived_publication(table, Version(6), vec![(name(7), vec![])]).is_err());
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
