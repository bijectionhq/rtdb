use prost::Message;
use rtdb_format::{IID_PREFIX_BYTES, IidPrefixRange, trie::{FileClass, FileMeta}};
use {rtdb_storage_encoding::coord::{Lsn, Version}, rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::object::{ObjectName, ObjectRef}, rtdb_storage_encoding::hash::Digest};
use rtdb_fold_core::erasure::LedgerMark;
use rtdb_keys::names::{LineageId, UnitSeal};
use rtdb_unit_store::recovery_point::{Reached, Recorded};
use sha2::{Digest as _, Sha256};

use crate::account::{self, Grants, KeptRows, Tally};
use crate::named::{DroppedBelow, RetryFloor};
use crate::publication_fields::{self as fields, Bounds, ColdPlanFields, ColdPlanRow, ReplacementFields, SuccessorFields};
use crate::publish::{LiveFile, Publication};
use crate::publish_record_step::{
    self as step, BackfillOutcomeKind, ColdChangeMode, ColdEntryGate, ColdSuccessorMode,
    DerivedPubGate, FileClassTag, RewriteBoundsGate, SealShapeVerdict,
};
use crate::proto::{self, publication};
use rtdb_format_keys::table_keys::TrieKey;

/// The record of what a unit's stored bytes are sealed under, if they are sealed.
pub fn sealed_under(seal: Option<(UnitSeal, u32)>) -> Option<publication::SealedUnder> {
    seal.map(|(seal, pages)| publication::SealedUnder {
        lineage: Some(seal.lineage.0.to_vec()), keyring: Some(seal.keyring.to_vec()), object: Some(u32::from(seal.object)),
        pages: Some(pages), overlay: None,
    })
}

impl publication::File {
    pub fn cold_compartment(&self) -> Result<Option<rtdb_storage_encoding::key_id::KeyId>> {
        use rtdb_keys::compartment::{cold_object_scope, compartment_keyring_id};
        let Some(raw) = &self.cold_unit else { return Ok(None) };
        let unit = rtdb_storage_encoding::key_id::KeyId(raw.as_slice().try_into()
            .map_err(|_| invalid_publication("Invalid cold unit digest"))?);
        let data = self.data.as_ref().ok_or_else(|| missing("compartment data"))?;
        let seal = data.sealed.as_ref().and_then(|sealed| sealed.seal()).ok_or_else(|| missing("compartment seal"))?;
        let key = rtdb_storage_encoding::object::published_object_key(data.checked_name("compartment data")?)?;
        let expected = compartment_keyring_id(seal.lineage, cold_object_scope(unit, &key));
        let metadata = self.metadata.as_ref().and_then(|object| object.sealed.as_ref()).and_then(|s| s.seal())
            .ok_or_else(|| missing("compartment metadata seal"))?;
        if !step::cold_compartment_valid(
            metadata.ring() == expected, metadata.object, seal.keyring == expected.keyring,
            seal.object, self.run_index.is_some(), self.unit_count,
        ) {
            return Err(invalid_publication("Cold owner disagrees with data seal or unit evidence"));
        }
        Ok(Some(unit))
    }


    /// The exact descriptor bytes retained by a catalog image.
    pub fn descriptor_body(&self) -> Vec<u8> {
        self.encode_to_vec()
    }

    /// Decodes the canonical file body stored by a catalog image.
    pub fn decode_descriptor_body(bytes: &[u8]) -> Result<Self> {
        let file = Self::decode(bytes).map_err(invalid_descriptor)?;
        if !rtdb_value::canonical::is_encoding(bytes, &file.descriptor_body()) {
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

    /// Replace the outcome for this checked projection and generation at the end of the descriptor.
    pub(crate) fn record_backfill(&mut self, backfill: &publication::IndexBackfill) {
        self.index_backfills.retain(|held| !held.same_section(backfill));
        self.index_backfills.push(backfill.clone());
    }

    /// Inline and backfilled index objects, including failed-build markers.
    pub fn index_objects(&self) -> impl Iterator<Item = ([u8; 32], ObjectName)> + '_ {
        let inline = self.sections.iter().filter_map(|section| {
            let identity = section.identity.as_deref()?.try_into().ok()?;
            Some((identity, object_name(section.object.as_ref()?)?))
        });
        let backfilled = self.index_backfills.iter().flat_map(|backfill| {
            let key = backfill.key().ok();
            backfill.objects().filter_map(move |object| Some((key?.0, object_name(object)?)))
        });
        inline.chain(backfilled)
    }

    /// Every object the descriptor names: its data, its metadata and each derived file. A descriptor a record or a catalog
    /// holds passed [`Self::check`], so no object of it is left out here.
    pub fn object_names(&self) -> impl Iterator<Item = ObjectName> + '_ {
        self.objects().filter_map(object_name)
    }

    /// Reach and retirement cannot use a malformed name as negative evidence.
    pub fn physical_keys(&self) -> impl Iterator<Item = Result<rtdb_blob::key::ObjectKey>> + '_ {
        self.objects().map(physical_key)
    }

    /// The same objects, each with the digest of its stored bytes, where the descriptor records one.
    pub fn recorded_objects(&self) -> impl Iterator<Item = Result<Reached>> + '_ {
        self.objects().map(|object| {
            let recorded = match &object.sha256 {
                Some(sha256) => Recorded::Stored(digest(Some(sha256.clone()), "physical dependency digest")?),
                None => Recorded::SealAlone,
            };
            Ok(Reached { key: physical_key(object)?, recorded })
        })
    }

    pub fn objects(&self) -> impl Iterator<Item = &publication::PhysicalObject> {
        self.data.iter().chain(&self.metadata)
            .chain(self.sections.iter().filter_map(|section| section.object.as_ref()))
            .chain(self.auxiliary_objects())
    }

    /// The objects built over the file or its contents, whose reach follows the file. Every field is named here, so a new
    /// one does not compile until this function, or [`Self::objects`], says whether it holds an object.
    pub fn auxiliary_objects(&self) -> impl Iterator<Item = &publication::PhysicalObject> {
        let Self {
            data: _, metadata: _, sections: _, artefacts, unit_set, index_backfills,
            pair_sha256: _, trie_key: _, summary: _, run_index: _, unit_filter: _, unit_count: _, dir_commitment: _, cold_unit: _,
        } = self;
        artefacts.iter().filter_map(|artefact| artefact.object.as_ref())
            .chain(unit_set.iter())
            .chain(index_backfills.iter().flat_map(publication::IndexBackfill::objects))
    }

    fn check(&self) -> Result<()> {
        self.cold_compartment()?;
        self.check_objects_and_sections()?;
        self.check_unit_set()?;
        self.check_backfills_and_summary()
    }

    fn check_objects_and_sections(&self) -> Result<()> {
        for object in self.objects() {
            object.check_seal()?;
            // An unnamed object would be missing from the claims that keep it, and from what a root is known to reach.
            object_name(object).ok_or_else(|| missing("file object name"))?;
        }
        for artefact in &self.artefacts { artefact.check()?; }
        for section in &self.sections {
            section.object.as_ref().ok_or_else(|| missing("index section object"))?.checked_name("index section")?;
            digest(section.identity.clone(), "index section projection identity")?;
            section.generation.ok_or_else(|| missing("index section table generation"))?;
        }
        Ok(())
    }

    fn check_unit_set(&self) -> Result<()> {
        if !step::unit_set_cardinality_valid(self.unit_set.is_some(), self.unit_count) {
            return Err(invalid_publication("A unit set requires an object and a positive unit count"));
        }
        if let Some(object) = &self.unit_set { object.checked_name("unit set")?; }
        Ok(())
    }

    fn check_backfills_and_summary(&self) -> Result<()> {
        let mut keys = std::collections::BTreeSet::new();
        for backfill in &self.index_backfills {
            if !keys.insert(backfill.check()?) {
                return Err(invalid_publication("A file records two backfills of one projection and generation"));
            }
        }
        if let Some(summary) = &self.summary { summary.iid_prefixes()?; }
        Ok(())
    }
}

pub(super) fn object_name(object: &publication::PhysicalObject) -> Option<ObjectName> {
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
    fn checked_name(&self, what: &str) -> Result<ObjectName> {
        self.check_seal()?;
        self.length.ok_or_else(|| missing(&format!("{what} object length")))?;
        digest(self.sha256.clone(), &format!("{what} object digest"))?;
        self.name.clone().ok_or_else(|| missing(&format!("{what} object name")))?.try_into()
    }

    fn check_seal(&self) -> Result<()> {
        let Some(sealed) = &self.sealed else { return Ok(()); };
        let lineage = sealed.lineage.as_deref().ok_or_else(|| missing("sealed lineage"))?;
        let keyring = sealed.keyring.as_deref().ok_or_else(|| missing("sealed keyring"))?;
        let object = sealed.object.ok_or_else(|| missing("sealed object"))?;
        let pages = sealed.pages.ok_or_else(|| missing("sealed pages"))?;
        match step::seal_shape_verdict(lineage.len(), keyring.len(), object, pages, sealed.overlay.is_some()) {
            SealShapeVerdict::Valid => Ok(()),
            SealShapeVerdict::BadLineage => Err(invalid_publication("Publication sealed lineage is not 16 bytes")),
            SealShapeVerdict::BadKeyring => Err(invalid_publication("Publication sealed keyring is not 16 bytes")),
            SealShapeVerdict::BadObject => Err(invalid_publication("Publication sealed object is past a keyring's objects")),
            SealShapeVerdict::BadPages => Err(invalid_publication("Publication sealed pages are not within a keyring object's pages")),
            SealShapeVerdict::HasOverlay => Err(invalid_publication("A published object carries no page overlay: only a reader's view of one does")),
        }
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
    let name = ObjectName { space: rtdb_storage_encoding::object::ObjectSpace::from_bytes([0x42; 32]), seq: 42 };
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
            space: rtdb_storage_encoding::object::ObjectSpace::from_bytes(digest(wire.database_id, "object name database id")?),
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

/// What the catalog reads from a file's descriptor, with the position that its trie key names.
pub(super) fn file_identity(file: &publication::File) -> Result<(FileMeta, TrieKey)> {
    file.check()?;
    let key: TrieKey = file.trie_key.as_deref().ok_or_else(|| missing("output trie key"))?.parse()?;
    let level_usize = usize::try_from(key.level()).map_err(|_| invalid_publication("Publication output level exceeds the catalog's range"))?;
    let class = match step::file_class_of(level_usize, key.recency().is_some()) {
        FileClassTag::L0 => FileClass::L0,
        FileClassTag::Current => FileClass::Current,
        FileClassTag::Historical => FileClass::Historical,
    };
    let level = u32::try_from(key.level()).map_err(|_| invalid_publication("Publication output level exceeds the catalog's range"))?;
    Ok((FileMeta { object: ObjectRef::try_from(file)?, level, part: key.part().to_vec(), class }, key.position()))
}

/// One table's publication with the full descriptor of each output: the body of a log `Publish` record and of a
/// chained publication frame.
/// The wire form is the one source of truth; the kernel publication and each output's `FileMeta` are its projections,
/// computed once when the record is built, so replay hands the catalog the descriptors a kernel output alone cannot give.
#[derive(Clone, Debug, PartialEq)]
pub struct PublishRecord {
    wire: proto::Publication,
    cold: Option<ColdChange>,
    publication: Publication,
    files: Vec<LiveFile>,
    rows: Vec<Tally>,
    derivations: Vec<Derivation>,
    retirements: Vec<Retirement>,
    masked: Option<LedgerMark>,
}

/// What a rewrite was planned as. Its inputs, and what became of their rows, come from [`KeptRows`].
#[derive(Clone, Copy, Debug)]
pub struct Rewrite {
    pub table_oid: u32,
    pub base: Lsn,
    pub absorbs_erase: Option<Version>,
    pub horizon: Option<Timestamp>,
    pub retry_floor: Option<RetryFloor>,
    pub dropped_below: Option<DroppedBelow>,
}

/// The rows that `files` record that they hold, or `None` if one records no count.
pub fn recorded_rows(files: &[publication::File]) -> Option<u64> {
    files.iter().try_fold(0u64, |sum, file| sum.checked_add(recorded(file)?))
}

fn recorded(file: &publication::File) -> Option<u64> {
    u64::try_from(file.summary.as_ref()?.metadata.as_ref()?.row_count?).ok()
}

/// The rows a published file is held to. One that records no count is held to none, so no rewrite reads a row of it
/// unnoticed.
pub(crate) fn held_rows(file: &publication::File) -> u64 { recorded(file).unwrap_or(0) }

/// Whether a published file may hold an erase, by its own record. One that does not say may hold one. A page that an erase
/// patched since can hold one too, and no published file says so.
pub(crate) fn records_erase(file: &publication::File) -> bool {
    file.summary.as_ref().and_then(|summary| summary.may_hold_erase).unwrap_or(true)
}

impl TryFrom<&publication::RowAccount> for Tally {
    type Error = Anomaly;

    fn try_from(wire: &publication::RowAccount) -> Result<Self> {
        let publication::RowAccount { read, split, kept, capped, overwritten, expired, masked, marked, superseded, dropped } = *wire;
        let count = |rows: Option<u64>| rows.ok_or_else(|| missing("count of a source's rows"));
        Ok(Self {
            read: count(read)?, split: count(split)?, kept: count(kept)?, capped: count(capped)?,
            overwritten: count(overwritten)?, expired: count(expired)?, masked: count(masked)?, marked: count(marked)?,
            superseded: count(superseded)?, dropped: count(dropped)?,
        })
    }
}

impl From<Tally> for publication::RowAccount {
    fn from(tally: Tally) -> Self {
        let Tally { read, split, kept, capped, overwritten, expired, masked, marked, superseded, dropped } = tally;
        Self {
            read: Some(read), split: Some(split), kept: Some(kept), capped: Some(capped),
            overwritten: Some(overwritten), expired: Some(expired), masked: Some(masked), marked: Some(marked),
            superseded: Some(superseded), dropped: Some(dropped),
        }
    }
}

/// What became of the rows of each source of `wire`, whose projection is `publication`: its inputs, then its tail. A record
/// whose counts do not close is not a record. One that `moves` files as they are, or only adds or drops derived files,
/// reads no row and says so by carrying no count.
fn accounts(wire: &proto::Publication, publication: &Publication, moves: bool) -> Result<Vec<Tally>> {
    let sources = step::expected_source_count(moves, publication.inputs.len(), publication.tail.is_some());
    if wire.rows.len() != sources {
        return Err(invalid_publication(format!("A publication of {sources} counted sources carries {} counts", wire.rows.len())));
    }
    let rows = wire.rows.iter().map(Tally::try_from).collect::<Result<Vec<_>>>()?;
    let recorded = wire.outputs.iter().try_fold(0u64, |sum, file| sum.checked_add(held_rows(file)))
        .ok_or_else(|| invalid_publication("The rows of the outputs exceed the range of a count"))?;
    if !account::closes(&rows, recorded) {
        return Err(invalid_publication(format!("The outputs record {recorded} rows, which do not account for the sources: {rows:?}")));
    }
    // The log may end below a flushed tail, so no reason excuses a row there.
    if publication.tail.is_some() && !rows.last().is_none_or(|tail| account::agrees(tail, &Grants::none(), None)) {
        return Err(invalid_publication("A flush leaves out a row of its tail"));
    }
    check_rewrite_bounds(wire, moves, !publication.inputs.is_empty())?;
    Ok(rows)
}

fn check_rewrite_bounds(wire: &proto::Publication, moves: bool, has_inputs: bool) -> Result<()> {
    match step::rewrite_bounds_gate(wire.retry_floor.is_some(), wire.dropped_below.is_some(), moves, has_inputs) {
        RewriteBoundsGate::Allowed => Ok(()),
        RewriteBoundsGate::RetryFloorNotRewrite => Err(invalid_publication("Only a rewrite reclaims receipts")),
        RewriteBoundsGate::DroppedBelowNotRewrite => Err(invalid_publication("Only a rewrite leaves out the rows of a dropped table")),
    }
}

/// One live trie a derived publication extends, and the derived files it adds, each with the name of its object.
#[derive(Clone, Debug, PartialEq)]
pub struct Derivation {
    trie: ObjectName,
    artefacts: Vec<(ObjectName, publication::DerivedFile)>,
    index_backfill: Option<(([u8; 32], u64), publication::IndexBackfill)>,
}

impl Derivation {
    /// The data object of the trie the artefacts extend.
    pub fn trie(&self) -> ObjectName { self.trie }
    pub fn artefacts(&self) -> &[(ObjectName, publication::DerivedFile)] { &self.artefacts }

    pub(super) fn backfill(&self) -> Option<&(([u8; 32], u64), publication::IndexBackfill)> {
        self.index_backfill.as_ref()
    }

    pub fn object_names(&self) -> impl Iterator<Item = ObjectName> + '_ {
        self.artefacts.iter().map(|(name, _)| *name)
            .chain(self.index_backfill.iter().flat_map(|(_, backfill)| backfill.objects().filter_map(object_name)))
    }

    fn try_from_wire(wire: &publication::Derivation) -> Result<Self> {
        let trie = wire.trie.clone().ok_or_else(|| missing("derivation trie"))?.try_into()?;
        let artefacts = wire.artefacts.iter().map(|artefact| Ok((artefact.check()?, artefact.clone())))
            .collect::<Result<Vec<_>>>()?;
        let index_backfill = wire.index_backfill.as_ref().map(|backfill| -> Result<_> { Ok((backfill.check()?, backfill.clone())) })
            .transpose()?;
        if !step::derivation_shape_valid(artefacts.is_empty(), index_backfill.is_some()) {
            return Err(invalid_publication("A derivation requires intrinsic files or one index backfill"));
        }
        Ok(Self { trie, artefacts, index_backfill })
    }
}

/// What a derived publication drops from every live trie of its table: every derived file of one definition version,
/// or the one derived file stored under an object name, as when a merge replaces its input runs with its output.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Retirement {
    Version { kind: String, definition: rtdb_format_keys::table_keys::ArtefactId, version: u64 },
    File(ObjectName),
}

impl Retirement {
    /// Whether this retirement drops `file`.
    pub fn matches(&self, file: &publication::DerivedFile) -> bool {
        match self {
            Self::Version { kind, definition, version } => file.metadata.as_ref().is_some_and(|record| {
                record.kind() == kind && record.artefact_id() == *definition
                    && u64::try_from(record.definition_version()).ok() == Some(*version)
            }),
            Self::File(name) => file.object.as_ref().and_then(|object| object.name.clone())
                .and_then(|held| ObjectName::try_from(held).ok()) == Some(*name),
        }
    }

    /// A signed section is removed only by its exact object name.
    pub(super) fn matches_section(&self, section: &publication::IndexSection) -> bool {
        section.object.as_ref().is_some_and(|object| self.matches_object(object))
    }

    pub(super) fn matches_object(&self, object: &publication::PhysicalObject) -> bool {
        matches!(self, Self::File(name) if object_name(object) == Some(*name))
    }

    fn try_from_wire(wire: &publication::DerivedRetirement) -> Result<Self> {
        match (wire.file.clone(), &wire.kind, wire.definition_ordinal, &wire.encoding, wire.version) {
            (Some(file), None, None, None, None) => Ok(Self::File(file.try_into()?)),
            (None, Some(kind), Some(ordinal), Some(encoding), Some(version)) if !encoding.is_empty() =>
                Ok(Self::Version { kind: kind.clone(), definition: rtdb_format_keys::table_keys::ArtefactId::new(ordinal, encoding.clone()), version }),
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
            .map(|(trie, artefacts)| publication::Derivation { trie: Some(trie.into()), artefacts, index_backfill: None })
            .collect(),
        ..Default::default()
    })
}

/// Publishes all runs or one failure marker for a single live file and projection.
pub fn index_backfill(
    table_oid: u32, base: Version, trie: ObjectName, identity: [u8; 32], generation: u64,
    outcome: publication::index_backfill::Outcome,
) -> Result<PublishRecord> {
    PublishRecord::try_from(proto::Publication {
        table_oid: Some(table_oid),
        base: Some(base.0),
        derivations: vec![publication::Derivation {
            trie: Some(trie.into()),
            artefacts: Vec::new(),
            index_backfill: Some(publication::IndexBackfill {
                identity: Some(identity.to_vec()), generation: Some(generation), outcome: Some(outcome), planned: None,
            }),
        }],
        ..Default::default()
    })
}

impl publication::IndexBackfill {
    pub(super) fn same_section(&self, other: &Self) -> bool {
        self.identity == other.identity && self.generation == other.generation
    }

    fn outcome_kind(&self) -> BackfillOutcomeKind {
        use publication::index_backfill::Outcome;
        match &self.outcome {
            Some(Outcome::Runs(_)) => BackfillOutcomeKind::Runs,
            Some(Outcome::Failure(failure)) => if failure.row.is_some() { BackfillOutcomeKind::RowFailure } else { BackfillOutcomeKind::TransientFailure },
            None => BackfillOutcomeKind::Missing,
        }
    }

    /// Whether `later`, of the same section, takes the place of this outcome: runs that of a failure, and a failure that names a row
    /// that of one that can pass. So a record that is replayed never takes back what followed it.
    pub(super) fn yields_to(&self, later: &Self) -> bool {
        step::backfill_yields(self.outcome_kind(), later.outcome_kind())
    }

    pub(crate) fn key(&self) -> Result<([u8; 32], u64)> {
        Ok((digest(self.identity.clone(), "backfill projection identity")?,
            self.generation.ok_or_else(|| missing("backfill table generation"))?))
    }

    pub fn objects(&self) -> impl Iterator<Item = &publication::PhysicalObject> {
        use publication::index_backfill::Outcome;
        match &self.outcome {
            Some(Outcome::Runs(runs)) => runs.objects.as_slice(),
            Some(Outcome::Failure(failure)) => failure.marker.as_slice(),
            None => &[],
        }.iter()
    }

    pub fn planned_before(&self, issuer: [u8; 16], position: u64) -> bool {
        planned_before(self.planned.as_ref(), issuer, position)
    }

    fn check(&self) -> Result<([u8; 32], u64)> {
        self.check_outcome()?;
        let mut names = std::collections::BTreeSet::new();
        for object in self.objects() {
            if !names.insert(object.checked_name("index backfill")?) {
                return Err(invalid_publication("An index backfill names an object twice"));
            }
        }
        self.key()
    }

    fn check_outcome(&self) -> Result<()> {
        use publication::index_backfill::Outcome;
        let (non_empty_runs, has_marker, non_empty_code, row_len_ok) = match &self.outcome {
            Some(Outcome::Runs(runs)) => (!runs.objects.is_empty(), false, false, false),
            Some(Outcome::Failure(f)) => (false, f.marker.is_some(), !f.error_code().is_empty(), f.row.as_ref().is_none_or(|r| r.len() == 16)),
            None => (false, false, false, false),
        };
        if !step::backfill_outcome_valid(self.outcome_kind(), non_empty_runs, has_marker, non_empty_code, row_len_ok) {
            return Err(invalid_publication("An index backfill needs runs or a failure marker with a code and at most one row"));
        }
        Ok(())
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
            .map(|(trie, artefacts)| publication::Derivation { trie: Some(trie.into()), artefacts, index_backfill: None })
            .collect(),
        retirements: retirements.iter().map(Into::into).collect(),
        ..Default::default()
    })
}

/// The wire messages hold no floating-point field, so their equality is an equivalence.
impl Eq for PublishRecord {}

/// The published root that a change of a cold archive was planned at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlannedRoot {
    pub digest: [u8; 32],
    /// The log position of the root.
    pub through: Lsn,
    /// The version that it covers.
    pub frontier: Version,
}

/// What a change of `table`'s cold archive was planned over: the root, and the manifest that it writes or replaces.
#[derive(Clone, Copy, Debug)]
pub struct ColdPlan<'a> {
    pub database: [u8; 16],
    pub table: &'a rtdb_storage_encoding::id::TableRef,
    pub root: PlannedRoot,
    pub manifest_key: &'a rtdb_blob::key::ObjectKey,
    pub manifest: &'a crate::ColdManifest,
}

impl ColdPlan<'_> {
    fn row(&self) -> Result<ColdPlanRow> {
        Ok(ColdPlanRow {
            database: self.database.to_vec(), schema: self.table.schema.clone(), table: self.table.table.clone(),
            root: self.root.digest.to_vec(), through: self.root.through, frontier: self.root.frontier,
            manifest_key: self.manifest_key.to_string(), manifest: self.manifest.encode()?,
        })
    }
}

/// The database, the table and the root that a stored plan names.
fn planned_at(plan: &ColdPlanFields<'_>) -> Result<([u8; 16], rtdb_storage_encoding::id::TableRef, PlannedRoot)> {
    let named = |name: &Option<String>, what: &str| name.clone().filter(|name| !name.is_empty()).ok_or_else(|| missing(what));
    let database = plan.database.as_deref().and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| missing("cold database"))?;
    let root = PlannedRoot {
        digest: plan.root.as_deref().and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| missing("cold root"))?,
        through: plan.through.ok_or_else(|| missing("cold root position"))?,
        frontier: plan.frontier.ok_or_else(|| missing("cold frontier"))?,
    };
    Ok((database, rtdb_storage_encoding::id::TableRef::new(named(plan.schema, "cold schema")?, named(plan.table, "cold table")?), root))
}

/// Evidence checked once on construction and on every wire decode.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdReplacement {
    pub database: [u8; 16],
    pub table: rtdb_storage_encoding::id::TableRef,
    pub root: PlannedRoot,
    pub manifest: crate::ColdManifest,
    pub summary: crate::ColdManifestSummary,
    /// The proof that no run holds a row which an erase after the oldest admission among them named, through the erase that the
    /// manifest is settled through. Runs that were all admitted after that erase need none.
    asked: Option<ColdEraseSettlement>,
}

impl ColdReplacement {
    /// The erase through which every run was asked about each erase that followed its admission.
    pub fn asked_through(&self) -> Option<Version> { self.asked.as_ref().map(ColdEraseSettlement::through) }

    /// Refuses a proof that ends at another erase than the manifest is settled through, or that has a line at or before the
    /// oldest admission among the runs: it was not made for these runs.
    fn check_asked(asked: &ColdEraseSettlement, manifest: &crate::ColdManifest, settled: Version) -> Result<()> {
        let oldest = manifest.oldest_admission().ok_or_else(|| missing("cold input admission"))?;
        let first = asked.lines.first().map(|(position, _)| *position);
        if !step::cold_asked_valid(asked.through.0, settled.0, first, oldest.0) {
            return Err(invalid_publication("A cold replacement's erases are those after its oldest input, through its settlement"));
        }
        Ok(())
    }

    fn check_entry(run: &crate::ColdRunEntry) -> Result<()> {
        let source = run.source.as_ref().ok_or_else(|| missing("cold input descriptor"))?;
        let descriptor = publication::File::decode_descriptor_body(&source.descriptor)?;
        let trie = crate::CatalogTrie::published(&descriptor)?.with_first(run.first.ok_or_else(|| missing("cold first version"))?);
        let level = usize::try_from(trie.key.level()).map_err(|_| invalid_publication("Cold input is not a graduated historical run"))?;
        match step::cold_entry_eligible(
            trie.metadata_object().is_some(), trie.metadata_file_size.is_some(),
            trie.run_index.is_some(), trie.metadata_file.view.is_some(), level,
        ) {
            ColdEntryGate::Eligible => {}
            ColdEntryGate::MissingMetadata => return Err(missing("cold metadata identity and length")),
            ColdEntryGate::NotGraduatedHistorical => return Err(invalid_publication("Cold input is not a graduated historical run")),
        }
        let ceiling = cold_entry_ceiling(&trie)?;
        let (lo, hi) = cold_entry_system_bounds(&trie, ceiling);
        let mut expected = crate::ColdRunEntry::from_catalog_trie(
            &trie, lo, hi, lo.min(ceiling), ceiling, descriptor.cold_compartment()?, run.erase_settled_through,
        )?;
        expected.source = run.source.clone();
        if &expected != run { return Err(invalid_publication("Cold run differs from its source descriptor")); }
        Ok(())
    }

    fn check_ledgers(planned: &publication::PlannedMark, database: [u8; 16]) -> Result<()> {
        let mut previous: Option<&[u8]> = None;
        let mut own = false;
        for ledger in &planned.ledgers {
            let issuer = ledger.issuer.as_deref().filter(|id| id.len() == 16).ok_or_else(|| missing("cold ledger issuer"))?;
            if previous.is_some_and(|last| last >= issuer) {
                return Err(invalid_publication("Cold ledger issuers must be strictly increasing"));
            }
            own |= issuer == database.as_slice();
            previous = Some(issuer);
        }
        if !own { return Err(missing("database erase ledger")); }
        Ok(())
    }

    fn check_retirement_shape(manifest: &crate::ColdManifest, summary: &crate::ColdManifestSummary, p: &Publication) -> Result<()> {
        let inputs = p.inputs.iter().copied().map(rtdb_storage_encoding::object::published_object_key)
            .collect::<Result<std::collections::BTreeSet<_>>>()?;
        let keys_match = manifest.entries.iter().map(|run| run.data_key.as_str().to_owned()).collect::<std::collections::BTreeSet<_>>() == inputs;
        let erases_consistent = manifest.entries.iter().all(|run| run.erase_settled_through == summary.erase_settled_through
            && run.erase_settled_through.0 <= p.base.0);
        if !step::cold_replacement_shape_valid(
            p.tail.is_some(), p.outputs.is_empty(), p.horizon.is_some(), p.absorbs_erase.is_some(),
            inputs.len(), p.inputs.len(), manifest.entries.len(),
            manifest.referenced_objects()?.contains(&summary.manifest_key), keys_match, erases_consistent,
        ) {
            return Err(invalid_publication("Cold replacement is not an exact retirement of its manifest inputs"));
        }
        Ok(())
    }

    fn decode(cold: &publication::ColdReplacement, p: &Publication) -> Result<Self> {
        let ReplacementFields { plan, planned, asked } = fields::replacement(cold);
        let (database, table, root) = planned_at(&plan)?;
        Self::check_ledgers(planned.as_ref().ok_or_else(|| missing("cold erase basis"))?, database)?;
        let manifest = crate::ColdManifest::decode(plan.manifest.as_deref().ok_or_else(|| missing("cold manifest"))?)?;
        for run in &manifest.entries { Self::check_entry(run)?; }
        let key = publication_object_key(plan.manifest_key, "cold manifest key")?;
        let summary = manifest.summary(key)?;
        Self::check_retirement_shape(&manifest, &summary, p)?;
        let asked = asked.as_ref().map(ColdEraseSettlement::decode).transpose()?;
        if let Some(asked) = &asked { Self::check_asked(asked, &manifest, summary.erase_settled_through)?; }
        Ok(Self { database, table, root, manifest, summary, asked })
    }
}

/// The one change to a table's cold archive a publication may carry.
#[derive(Clone, Debug, PartialEq)]
enum ColdChange {
    Offload(ColdReplacement),
    Successor(ColdSuccessor),
}

/// The successor of one manifest of `table`'s cold archive, planned at the root `root`:
/// the same runs with exactly one [`ColdSuccession`]. `manifest` and `summary` are the predecessor the archive holds;
/// `successor`, derived here from it and the change, is what the archive holds after, stored under
/// `successor_summary.manifest_key`. Checked once on construction and on every wire decode; the ordering head checks that
/// `summary` is its archive's own, and the catalog decides the change against the table's latest erase.
#[derive(Clone, Debug, PartialEq)]
pub struct ColdSuccessor {
    pub database: [u8; 16],
    pub table: rtdb_storage_encoding::id::TableRef,
    pub root: PlannedRoot,
    pub manifest: crate::ColdManifest,
    pub summary: crate::ColdManifestSummary,
    pub successor: crate::ColdManifest,
    pub successor_summary: crate::ColdManifestSummary,
    pub change: ColdSuccession,
}

/// What a cold manifest's successor changes.
#[derive(Clone, Debug, PartialEq)]
pub enum ColdSuccession {
    /// One index section key's outcome recorded on the descriptor of each run that owed it (S3 in `spec/index.allium`):
    /// the key `(projection identity, generation)` every backfill carries.
    Sections { key: ([u8; 32], u64), backfills: Vec<publication::IndexBackfill> },
    /// Every run's erase settlement advanced to the table's latest erase (`spec/erasure.allium` `SettleColdErasure`).
    EraseSettled(ColdEraseSettlement),
}

/// The record that waits (`Logkeeper.Settlement`, `RTDB.Log.Settle.coldSpec`) for a cold manifest's erase settlement: its
/// runs are settled through `through`, the table's latest erase, by `lines`, one per erase of the database's ledger after
/// the predecessor's settlement through `through`, each proved at the keeper-witnessed time the erase job's audit settled
/// it. Only a record whose every line is proved exists; it is dated by the latest proof ([`Self::at`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdEraseSettlement {
    through: Version,
    lines: Vec<(u64, Timestamp)>,
    at: Timestamp,
}

impl ColdEraseSettlement {
    /// The one decision of a cold manifest's erase settlement (`RTDB.Log.Settle.coldSettle`): from `lines`, each an
    /// erase position with its proof time, `None` while owed, in strictly increasing position order and ending at
    /// `through` itself, the record settling through `through` once every line is proved, dated by the latest proof;
    /// `None` while any line is owed. Lines out of order or not ending at `through` refuse.
    pub fn settle(through: Version, lines: Vec<(u64, Option<Timestamp>)>) -> Result<Option<Self>> {
        if !lines.is_sorted_by(|(left, _), (right, _)| left < right) {
            return Err(invalid_publication("A cold erase settlement's lines are in strictly increasing position order"));
        }
        if lines.last().map(|(position, _)| *position) != Some(through.0) {
            return Err(invalid_publication("A cold erase settlement's last line is the erase it settles through"));
        }
        let Some(at) = rtdb_history::settle::record_at(lines.iter().map(|(_, at)| *at)) else { return Ok(None) };
        let proved: Option<Vec<_>> = lines.into_iter().map(|(position, at)| Some((position, at?))).collect();
        Ok(proved.map(|lines| Self { through, lines, at }))
    }

    pub fn through(&self) -> Version { self.through }

    pub fn lines(&self) -> &[(u64, Timestamp)] { &self.lines }

    /// The record's date: its latest line's proof, never earlier (`rtdb_history::settle::record_at`).
    pub fn at(&self) -> Timestamp { self.at }

    fn decode(wire: &publication::ColdEraseSettlement) -> Result<Self> {
        let through = Version(wire.through.ok_or_else(|| missing("cold erase settlement through"))?);
        let lines = wire.lines.iter().map(|line| Ok((
            line.position.ok_or_else(|| missing("cold erase settlement line position"))?,
            line.settled_micros.map(Timestamp),
        ))).collect::<Result<Vec<_>>>()?;
        Self::settle(through, lines)?
            .ok_or_else(|| invalid_publication("A cold erase settlement is written only once every line is proved"))
    }

    fn encode(&self) -> publication::ColdEraseSettlement {
        publication::ColdEraseSettlement {
            through: Some(self.through.0),
            lines: self.lines.iter().map(|(position, at)| publication::ErasureLine {
                position: Some(*position), settled_micros: Some(at.0),
            }).collect(),
        }
    }
}

impl ColdSuccessor {
    /// Every object the change adds: each section run or failure marker; a settlement adds none but the successor manifest.
    pub fn object_names(&self) -> impl Iterator<Item = ObjectName> + '_ {
        let backfills = match &self.change {
            ColdSuccession::Sections { backfills, .. } => backfills.as_slice(),
            ColdSuccession::EraseSettled(_) => &[],
        };
        backfills.iter().flat_map(publication::IndexBackfill::objects).filter_map(object_name)
    }

    /// The successor manifest's object, which every successor adds: what a refusal of the successor names.
    pub fn successor_object(&self) -> Result<ObjectName> {
        self.successor_summary.object()
    }

    /// The section key a sections successor records; `None` for an erase settlement.
    pub fn section_key(&self) -> Option<([u8; 32], u64)> {
        match &self.change {
            ColdSuccession::Sections { key, .. } => Some(*key),
            ColdSuccession::EraseSettled(_) => None,
        }
    }

    /// The erase settlement an erase-settled successor records; `None` for a sections successor.
    pub fn erase_settlement(&self) -> Option<&ColdEraseSettlement> {
        match &self.change {
            ColdSuccession::EraseSettled(settled) => Some(settled),
            ColdSuccession::Sections { .. } => None,
        }
    }

    fn decode(cold: &publication::ColdSuccessor, wire: &proto::Publication, p: &Publication) -> Result<Self> {
        let SuccessorFields { plan, successor_key, runs, settled } = fields::successor(cold);
        let (database, table, root) = planned_at(&plan)?;
        Self::check_no_other_changes(wire, p)?;
        let manifest_key = publication_object_key(plan.manifest_key, "cold successor manifest key")?;
        let successor_key = publication_object_key(successor_key, "cold successor key")?;
        let manifest = crate::ColdManifest::decode(plan.manifest.as_deref().ok_or_else(|| missing("cold successor manifest"))?)?;
        let summary = manifest.summary(manifest_key.clone())?;
        let (successor, change) = Self::decode_change(runs, settled.as_ref(), &manifest, &summary, &table)?;
        let successor_summary = successor.summary(successor_key.clone())?;
        Self::check_successor_post(&manifest, &manifest_key, &successor, &successor_key, &successor_summary, &change)?;
        Ok(Self { database, table, root, manifest, summary, successor, successor_summary, change })
    }

    fn check_no_other_changes(wire: &proto::Publication, p: &Publication) -> Result<()> {
        if has_data_fields(p) || !wire.derivations.is_empty() || !wire.retirements.is_empty() {
            return Err(invalid_publication("A cold manifest's successor carries no other catalog change"));
        }
        Ok(())
    }

    fn decode_change(
        runs: &[publication::ColdRunBackfill],
        settled: Option<&publication::ColdEraseSettlement>,
        manifest: &crate::ColdManifest,
        summary: &crate::ColdManifestSummary,
        table: &rtdb_storage_encoding::id::TableRef,
    ) -> Result<(crate::ColdManifest, ColdSuccession)> {
        match step::cold_successor_mode(runs.is_empty(), settled.is_some()) {
            ColdSuccessorMode::Sections => Self::decode_sections(runs, manifest, table),
            ColdSuccessorMode::EraseSettled => {
                let wire = settled.ok_or_else(|| missing("cold erase settlement"))?;
                let settled = ColdEraseSettlement::decode(wire)?;
                let first = settled.lines.first().map(|(position, _)| *position);
                if !step::cold_erase_advance_valid(settled.through.0, summary.erase_settled_through.0, first) {
                    return Err(invalid_publication("A cold erase settlement advances past the predecessor's, by the erases after it"));
                }
                Ok((manifest.with_erase_settled_through(settled.through), ColdSuccession::EraseSettled(settled)))
            }
            ColdSuccessorMode::Invalid => Err(invalid_publication("A cold manifest's successor carries exactly one of sections and an erase settlement")),
        }
    }

    fn check_successor_post(
        manifest: &crate::ColdManifest,
        manifest_key: &rtdb_blob::key::ObjectKey,
        successor: &crate::ColdManifest,
        successor_key: &rtdb_blob::key::ObjectKey,
        successor_summary: &crate::ColdManifestSummary,
        change: &ColdSuccession,
    ) -> Result<()> {
        if let ColdSuccession::EraseSettled(settled) = change
            && successor_summary.erase_settled_through != settled.through
        {
            return Err(invalid_publication("A cold erase settlement settles every run through its erase"));
        }
        if !step::cold_successor_fresh(
            successor_key == manifest_key,
            manifest.referenced_objects()?.contains(successor_key),
            successor.referenced_objects()?.contains(successor_key),
        ) {
            return Err(invalid_publication("A cold manifest's successor must be a fresh object"));
        }
        Ok(())
    }

    fn decode_sections(
        sections: &[publication::ColdRunBackfill], manifest: &crate::ColdManifest, table: &rtdb_storage_encoding::id::TableRef,
    ) -> Result<(crate::ColdManifest, ColdSuccession)> {
        let mut key = None;
        let mut runs = Vec::with_capacity(sections.len());
        let mut names = std::collections::BTreeSet::new();
        for run in sections {
            let (trie_key, backfill, view, held) = Self::decode_section_run(run, manifest, table, &mut names)?;
            if key.is_some_and(|k| k != held) {
                return Err(invalid_publication("A cold manifest's sections carry one projection and generation"));
            }
            key = Some(held);
            if runs.iter().any(|(named, _, _)| named == &trie_key) {
                return Err(invalid_publication("A cold manifest's sections name one run twice"));
            }
            runs.push((trie_key, backfill, view));
        }
        let key = key.ok_or_else(|| missing("cold sections run"))?;
        let successor = manifest.with_index_backfills(runs.iter().map(|(trie_key, backfill, view)| (trie_key, backfill, view)))?;
        let backfills = runs.into_iter().map(|(_, backfill, _)| backfill).collect();
        Ok((successor, ColdSuccession::Sections { key, backfills }))
    }

    fn decode_section_run(
        run: &publication::ColdRunBackfill,
        manifest: &crate::ColdManifest,
        table: &rtdb_storage_encoding::id::TableRef,
        names: &mut std::collections::BTreeSet<ObjectName>,
    ) -> Result<(rtdb_format_keys::table_keys::TrieKey, publication::IndexBackfill, rtdb_blob::key::ObjectKey, ([u8; 32], u64))> {
        let trie_key: rtdb_format_keys::table_keys::TrieKey =
            run.trie_key.as_deref().ok_or_else(|| missing("cold sections run trie key"))?.parse()?;
        let backfill = run.backfill.clone().ok_or_else(|| missing("cold sections run backfill"))?;
        let view = rtdb_blob::key::ObjectKey::new(run.view.clone().ok_or_else(|| missing("cold sections run view"))?)?;
        let held = backfill.check()?;
        let entry = manifest.entries.iter().find(|entry| entry.trie_key == trie_key)
            .ok_or_else(|| invalid_publication("A cold manifest's sections name a run the manifest does not hold"))?;
        let file = entry.source.as_ref().ok_or_else(|| missing("cold run source descriptor"))?.file()?;
        Self::check_section_fresh(&file, &backfill, table, held, names)?;
        Ok((trie_key, backfill, view, held))
    }

    fn check_section_fresh(
        file: &publication::File,
        backfill: &publication::IndexBackfill,
        table: &rtdb_storage_encoding::id::TableRef,
        held: ([u8; 32], u64),
        names: &mut std::collections::BTreeSet<ObjectName>,
    ) -> Result<()> {
        let section = rtdb_index::section::SectionKey { table: table.clone(), identity: held.0, generation: held.1 };
        if crate::CatalogTrie::published(file)?.index_sections().runs(&section).next().is_some() {
            return Err(invalid_publication("A cold manifest's sections add a section a run already carries"));
        }
        if backfill.objects().filter_map(object_name).any(|name| !names.insert(name) || file.object_names().any(|h| h == name)) {
            return Err(invalid_publication("A cold manifest's sections name an object twice"));
        }
        Ok(())
    }
}

impl PublishRecord {
    pub fn cold_replacement(&self) -> Option<&ColdReplacement> {
        match &self.cold {
            Some(ColdChange::Offload(cold)) => Some(cold),
            Some(ColdChange::Successor(_)) | None => None,
        }
    }

    /// The cold manifest this publication installs in its table's archive, by offload or by succession.
    pub fn installed_manifest(&self) -> Option<&crate::ColdManifestSummary> {
        match self.cold.as_ref()? {
            ColdChange::Offload(cold) => Some(&cold.summary),
            ColdChange::Successor(cold) => Some(&cold.successor_summary),
        }
    }

    pub fn cold_successor(&self) -> Option<&ColdSuccessor> {
        match &self.cold {
            Some(ColdChange::Successor(cold)) => Some(cold),
            Some(ColdChange::Offload(_)) | None => None,
        }
    }

    /// The successor of the manifest of `plan`, whose table is the `oid`, stored under `successor_key`, recording each of
    /// `runs`' index section outcome on the run its trie key names, derived through the metadata object its view names,
    /// planned over the catalog at `base`.
    pub fn cold_sections_of(
        table_oid: u32, base: Version, plan: ColdPlan<'_>, successor_key: &rtdb_blob::key::ObjectKey,
        runs: Vec<(rtdb_format_keys::table_keys::TrieKey, publication::IndexBackfill, rtdb_blob::key::ObjectKey)>,
    ) -> Result<Self> {
        let runs = runs.into_iter().map(|(trie_key, backfill, view)| publication::ColdRunBackfill {
            trie_key: Some(trie_key.to_string()), backfill: Some(backfill), view: Some(view.to_string()),
        }).collect();
        Self::cold_successor_of(table_oid, base, fields::successor_message(plan.row()?, successor_key.to_string(), runs, None))
    }

    /// The successor of the manifest of `plan`, whose table is the `oid`, stored under `successor_key`, settling every run's
    /// erasure through `settled`'s erase, planned over the catalog at `base`.
    pub fn cold_erase_settlement_of(
        table_oid: u32, base: Version, plan: ColdPlan<'_>, successor_key: &rtdb_blob::key::ObjectKey, settled: &ColdEraseSettlement,
    ) -> Result<Self> {
        let settled = Some(settled.encode());
        Self::cold_successor_of(table_oid, base, fields::successor_message(plan.row()?, successor_key.to_string(), Vec::new(), settled))
    }

    fn cold_successor_of(table_oid: u32, base: Version, successor: publication::ColdSuccessor) -> Result<Self> {
        Self::try_from(proto::Publication {
            table_oid: Some(table_oid),
            base: Some(base.0),
            cold_successor: Some(successor),
            ..Default::default()
        })
    }

    /// The record of an offload: `inputs` leave the live files as they are, for the runs of the manifest of `plan`,
    /// which was made under the erase ledgers `planned`. It writes no file and reads no row, so it is the one record with inputs
    /// that needs no [`KeptRows`]. An input older than the table's latest erase needs `asked`, the proof that it holds no row
    /// which an erase since then named.
    pub fn offload(
        table_oid: u32, base: Lsn, inputs: &[ObjectName], plan: ColdPlan<'_>, planned: publication::PlannedMark,
        asked: Option<&ColdEraseSettlement>,
    ) -> Result<Self> {
        Self::try_from(proto::Publication {
            table_oid: Some(table_oid),
            base: Some(base.0),
            inputs: inputs.iter().map(|name| (*name).into()).collect(),
            cold_replacement: Some(fields::replacement_message(plan.row()?, planned, asked.map(ColdEraseSettlement::encode))),
            ..Default::default()
        })
    }

    /// The record of a rewrite: `outputs` hold the rows that `kept` says were kept of the files it retires.
    pub fn rewrite(kept: KeptRows<ObjectName>, rewrite: Rewrite, outputs: Vec<publication::File>) -> Result<Self> {
        let Rewrite { table_oid, base, absorbs_erase, horizon, retry_floor, dropped_below } = rewrite;
        let (inputs, rows) = kept.into_parts();
        Self::try_from(fields::planned_over(proto::Publication {
            table_oid: Some(table_oid),
            inputs: inputs.into_iter().map(Into::into).collect(),
            outputs,
            rows: rows.into_iter().map(Into::into).collect(),
            ..Default::default()
        }, Bounds {
            base: Some(base), absorbs_erase, horizon, retry_floor, dropped_below, pruning_horizon: None,
        }))
    }

    /// The record of a flush: `output` holds every row of the versions `(lo, hi]` that `kept` names.
    pub fn flush(kept: KeptRows<(Version, Version)>, table_oid: u32, base: Lsn, output: publication::File) -> Result<Self> {
        let (tails, rows) = kept.into_parts();
        let [(lower, upper)] = tails[..] else {
            return Err(invalid_publication("A flush publishes one tail"));
        };
        Self::try_from(proto::Publication {
            table_oid: Some(table_oid),
            base: Some(base.0),
            tail: Some(publication::Tail { lower: Some(lower.0), upper: Some(upper.0) }),
            outputs: vec![output],
            rows: rows.into_iter().map(Into::into).collect(),
            ..Default::default()
        })
    }

    /// This flush, whose file was written a second time and holds the rows as `erase` leaves them. The second write counted
    /// its rows itself, so the record keeps that count and takes no other.
    pub fn absorbing(self, erase: Version) -> Result<Self> {
        if self.publication.tail.is_none() {
            return Err(invalid_publication("Only a flush absorbs an erase after it was built"));
        }
        let mut wire = self.wire;
        wire.absorbs_erase = Some(erase.0);
        Self::try_from(wire)
    }

    /// For a test: the record publishing `outputs` under `publication`, whose kernel outputs must be the descriptors' data
    /// objects, in order. It counts the rows the outputs record as those of its first source, and none of any other.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fixture(publication: &Publication, outputs: Vec<publication::File>) -> Result<Self> {
        let Publication { table_oid, base, inputs, tail, outputs: _, absorbs_erase, horizon } = publication;
        let mut held: u64 = outputs.iter().map(held_rows).sum();
        let rows = (0..inputs.len() + usize::from(tail.is_some())).map(|_| {
            let kept = std::mem::take(&mut held);
            Tally { read: kept, kept, ..Tally::default() }.into()
        }).collect();
        let record = Self::try_from(fields::planned_over(proto::Publication {
            rows,
            table_oid: Some(*table_oid),
            inputs: inputs.iter().map(|name| (*name).into()).collect(),
            tail: tail.map(|(lower, upper)| publication::Tail { lower: Some(lower.0), upper: Some(upper.0) }),
            outputs,
            ..Default::default()
        }, Bounds {
            base: Some(*base), absorbs_erase: *absorbs_erase, horizon: *horizon,
            dropped_below: None, pruning_horizon: None, retry_floor: None,
        }))?;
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

    /// What became of the rows of each input. The counts of a flush's tail are not among them: the process that froze the
    /// rows counted them.
    pub fn rewritten(&self) -> impl Iterator<Item = (ObjectName, &Tally)> { self.publication.inputs.iter().copied().zip(&self.rows) }

    /// The witnessed time at which this rewrite reclaimed expired receipts.
    pub fn retry_floor(&self) -> Option<RetryFloor> { fields::bounds(&self.wire).retry_floor }

    /// The version below which this rewrite left out every row, because a drop of the table hides them all.
    pub fn dropped_below(&self) -> Option<DroppedBelow> { fields::bounds(&self.wire).dropped_below }

    pub fn pruning_horizon(&self) -> Option<Timestamp> { fields::bounds(&self.wire).pruning_horizon }

    /// Validated files in output order.
    pub fn files(&self) -> &[LiveFile] { &self.files }

    /// Every object this publication adds to its table's catalog or archive: each output file's data, metadata and derived
    /// files, each derivation's derived files, and every section object a cold manifest's successor adds. The manifest it
    /// installs is [`Self::installed_manifest`], and the runs an offload moves there keep the objects they had.
    pub fn object_names(&self) -> impl Iterator<Item = ObjectName> + '_ {
        self.files.iter().flat_map(|file| file.descriptor().object_names().collect::<Vec<_>>())
            .chain(self.derivations.iter().flat_map(Derivation::object_names))
            .chain(self.cold_successor().into_iter().flat_map(ColdSuccessor::object_names))
    }

    /// [`Self::object_names`] and the manifest the publication installs: every object it is the first to name.
    pub fn added_objects(&self) -> Result<Vec<ObjectName>> {
        let mut added: Vec<_> = self.object_names().collect();
        if let Some(summary) = self.installed_manifest() { added.push(summary.object()?); }
        Ok(added)
    }

    /// The live tries a derived publication extends; empty for any other publication.
    pub fn derivations(&self) -> &[Derivation] { &self.derivations }

    /// One backfill publication carries one section identity and generation.
    pub fn index_backfill(&self) -> Option<([u8; 32], u64)> {
        self.derivations.iter().find_map(|derivation| derivation.backfill().map(|(key, _)| *key))
    }

    /// The definition versions whose derived files this publication drops, before it adds its derivations'.
    pub fn retirements(&self) -> &[Retirement] { &self.retirements }

    /// Whether this is a derived publication: one that only drops or adds derived files of live tries.
    pub fn is_derived(&self) -> bool { !self.derivations.is_empty() || !self.retirements.is_empty() }

    /// Whether this rewrites data files under an erase it absorbs, whose outputs carry the table's column sketches again.
    pub fn absorbs_erase_rewrite(&self) -> bool { self.publication.absorbs_erase.is_some() && !self.is_derived() }

    /// This derived record witnessing `erase`: its builder read every extended trie under the lineage erasure view
    /// that masks that erase, which the ordering writer checks before it appends the record.
    pub fn witnessing_erase(self, erase: Version) -> Result<Self> {
        if !self.is_derived() {
            return Err(invalid_publication("Only a derived publication takes an erase witness at its append"));
        }
        let mut wire = self.wire;
        wire.absorbs_erase = Some(erase.0);
        Self::try_from(wire)
    }

    /// The erase ledgers under which the files of this record were masked, as their writer read them. None where the record does
    /// not say, and then an erase of any age can lack its mask there.
    pub fn masked(&self) -> Option<&LedgerMark> { self.masked.as_ref() }

    /// This record and every derived file it adds marked as planned under `ledgers`, the newest entry of each erase
    /// ledger by issuer, in place of any mark it carried.
    pub fn planned_under(self, ledgers: &[([u8; 16], Option<u64>)]) -> Result<Self> {
        let planned = publication::PlannedMark {
            ledgers: ledgers.iter().map(|(issuer, newest)| publication::PlannedLedger { issuer: Some(issuer.to_vec()), newest: *newest }).collect(),
        };
        let mut wire = self.wire;
        check_cold_planned_mark(&wire, &planned)?;
        for derivation in &mut wire.derivations {
            for artefact in &mut derivation.artefacts {
                artefact.planned = Some(planned.clone());
            }
            if let Some(backfill) = &mut derivation.index_backfill {
                backfill.planned = Some(planned.clone());
            }
        }
        wire.masked = Some(planned);
        Self::try_from(wire)
    }

    /// Every object added to a live file records the erase ledgers its build read.
    pub fn check_planned(&self) -> Result<()> {
        for derivation in &self.derivations {
            if derivation_missing_planned(derivation) {
                return Err(invalid_publication(format!("Derivation of {:?} has no planned ledger mark", derivation.trie())));
            }
        }
        if self.cold_successor().is_some_and(cold_successor_missing_planned) {
            return Err(invalid_publication("A cold manifest's successor has a section with no planned ledger mark"));
        }
        Ok(())
    }
}

impl publication::DerivedFile {
    fn check(&self) -> Result<ObjectName> {
        let record = self.metadata.as_ref().ok_or_else(|| missing("derived file record"))?;
        if record.kind() != crate::derived::entity_history::DESCRIPTOR.id.as_str()
            || record.scope != Some(rtdb_format::trie::proto::ArtefactScope::Trie as i32)
            || !record.pack_members.is_empty()
        {
            return Err(invalid_publication("A derived file must be intrinsic entity-history for one trie"));
        }
        self.object.as_ref().ok_or_else(|| missing("derived file object"))?.checked_name("derived file")
    }

    /// Whether this build was planned before the entry at `position` of `issuer`'s erase ledger.
    pub fn planned_before(&self, issuer: [u8; 16], position: u64) -> bool {
        planned_before(self.planned.as_ref(), issuer, position)
    }
}

fn planned_before(planned: Option<&publication::PlannedMark>, issuer: [u8; 16], position: u64) -> bool {
    let newest = planned.and_then(|mark| mark.ledgers.iter()
        .find(|ledger| ledger.issuer.as_deref() == Some(issuer.as_slice())).and_then(|ledger| ledger.newest));
    newest.is_none_or(|newest| newest < position)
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
        check_derived_publication(&derivations, &retirements, &publication)?;
        let cold = decode_cold_change(&wire, &publication)?;
        let rows = accounts(&wire, &publication, cold.is_some() || !(derivations.is_empty() && retirements.is_empty()))?;
        let masked = wire.masked.as_ref().map(ledger_mark).transpose()?;
        Ok(Self { wire, cold, publication, files, rows, derivations, retirements, masked })
    }
}

fn check_derived_publication(derivations: &[Derivation], retirements: &[Retirement], publication: &Publication) -> Result<()> {
    let has_backfill = derivations.iter().any(|d| d.backfill().is_some());
    match step::derived_publication_gate(has_backfill, derivations.len(), retirements.len(), has_data_fields_ignoring_erase(publication)) {
        DerivedPubGate::Allowed => {}
        DerivedPubGate::InvalidBackfillCardinality => return Err(invalid_publication("An index backfill must cover exactly one file and projection")),
        DerivedPubGate::MixedWithDataFields => return Err(invalid_publication("A derived publication has inputs, a tail, outputs or a data rewrite field")),
    }
    check_derived_uniqueness(derivations, retirements)
}

fn check_derived_uniqueness(derivations: &[Derivation], retirements: &[Retirement]) -> Result<()> {
    let mut tries = std::collections::BTreeSet::new();
    if let Some(derivation) = derivations.iter().find(|d| !tries.insert(d.trie)) {
        return Err(invalid_publication(format!("A derived publication extends {:?} twice", derivation.trie)));
    }
    let mut names = std::collections::BTreeSet::new();
    if derivations.iter().flat_map(Derivation::object_names).any(|name| !names.insert(name)) {
        return Err(invalid_publication("A publication names a new derived object more than once"));
    }
    check_retirement_conflicts(derivations, retirements)
}

fn check_retirement_conflicts(derivations: &[Derivation], retirements: &[Retirement]) -> Result<()> {
    let mut retired = std::collections::BTreeSet::new();
    if retirements.iter().any(|r| !retired.insert(r)) {
        return Err(invalid_publication("A derived publication retires one definition version or file twice"));
    }
    if derivations.iter().flat_map(Derivation::artefacts).any(|(_, file)| retirements.iter().any(|r| r.matches(file))) {
        return Err(invalid_publication("A derived publication adds a derived file it retires"));
    }
    Ok(())
}

fn decode_cold_change(wire: &proto::Publication, publication: &Publication) -> Result<Option<ColdChange>> {
    let mode = step::cold_change_mode(wire.cold_replacement.is_some(), wire.cold_successor.is_some());
    if !step::cold_budget_valid(!matches!(mode, ColdChangeMode::None), wire.encoded_len(), 1024 * 1024) {
        return Err(invalid_publication("Cold publication exceeds the single-record budget"));
    }
    match mode {
        ColdChangeMode::None => Ok(None),
        ColdChangeMode::Offload => Ok(Some(ColdChange::Offload(ColdReplacement::decode(wire.cold_replacement.as_ref().ok_or_else(|| missing("cold replacement"))?, publication)?))),
        ColdChangeMode::Successor => Ok(Some(ColdChange::Successor(ColdSuccessor::decode(wire.cold_successor.as_ref().ok_or_else(|| missing("cold successor"))?, wire, publication)?))),
        ColdChangeMode::Conflict => Err(invalid_publication("A publication both offloads and succeeds a cold manifest")),
    }
}

fn check_cold_planned_mark(wire: &proto::Publication, planned: &publication::PlannedMark) -> Result<()> {
    if let Some(cold) = &wire.cold_replacement && cold.planned.as_ref() != Some(planned) {
        return Err(invalid_publication("Cold offload was built under another ledger mark"));
    }
    // A cold manifest's successor is stored before it is published, so its backfills carry their mark already.
    if let Some(cold) = &wire.cold_successor
        && cold.runs.iter().any(|run| run.backfill.as_ref().and_then(|backfill| backfill.planned.as_ref()) != Some(planned))
    {
        return Err(invalid_publication("A cold manifest's successor was built under another ledger mark"));
    }
    Ok(())
}

fn derivation_missing_planned(derivation: &Derivation) -> bool {
    derivation.artefacts().iter().any(|(_, file)| file.planned.is_none())
        || derivation.backfill().is_some_and(|(_, backfill)| backfill.planned.is_none())
}

fn cold_successor_missing_planned(cold: &ColdSuccessor) -> bool {
    matches!(&cold.change, ColdSuccession::Sections { backfills, .. } if backfills.iter().any(|b| b.planned.is_none()))
}

fn has_data_fields_ignoring_erase(p: &Publication) -> bool {
    !p.inputs.is_empty() || p.tail.is_some() || !p.outputs.is_empty() || p.horizon.is_some()
}

fn has_data_fields(p: &Publication) -> bool {
    has_data_fields_ignoring_erase(p) || p.absorbs_erase.is_some()
}

fn publication_object_key(field: &Option<String>, what: &str) -> Result<rtdb_blob::key::ObjectKey> {
    let key = rtdb_blob::key::ObjectKey::new(field.clone().ok_or_else(|| missing(what))?)?;
    key.as_str().parse::<rtdb_storage_encoding::object::PhysicalObjectName>()
        .map_err(|_| invalid_publication("A cold manifest must name a publication object"))?;
    Ok(key)
}

fn cold_entry_ceiling(trie: &crate::CatalogTrie) -> Result<Timestamp> {
    trie.key.recency().filter(|date| date.year() >= 0)
        .and_then(|date| date.epoch_day().checked_mul(86_400_000_000)).map(Timestamp)
        .ok_or_else(|| missing("cold recency partition"))
}

fn cold_entry_system_bounds(trie: &crate::CatalogTrie, ceiling: Timestamp) -> (Timestamp, Timestamp) {
    trie.metadata.as_ref().and_then(|meta| meta.temporal_metadata.as_ref())
        .and_then(|tm| tm.min_system_from.zip(tm.max_system_from)).filter(|(lo, hi)| lo <= hi)
        .map_or((Timestamp(0), ceiling), |(lo, hi)| (Timestamp(lo), Timestamp(hi)))
}

/// The mark that a record states: each issuer once, in ascending order.
fn ledger_mark(stated: &publication::PlannedMark) -> Result<LedgerMark> {
    let mark = stated.ledgers.iter().map(|ledger| -> Result<([u8; 16], Option<u64>)> {
        let issuer = ledger.issuer.as_deref().ok_or_else(|| missing("masked ledger issuer"))?;
        let issuer = issuer.try_into().map_err(|_| invalid_publication("A masked ledger names no database"))?;
        Ok((issuer, ledger.newest))
    }).collect::<Result<Vec<_>>>()?;
    if !mark.is_sorted_by(|(before, _), (after, _)| before < after) {
        return Err(invalid_publication("The masked ledgers of a publication are not in ascending order"));
    }
    Ok(LedgerMark(mark))
}

impl TryFrom<&proto::Publication> for Publication {
    type Error = Anomaly;

    fn try_from(wire: &proto::Publication) -> Result<Self> {
        let Bounds { base, absorbs_erase, horizon, pruning_horizon, dropped_below: _, retry_floor: _ } = fields::bounds(wire);
        if !step::pruning_horizon_valid(pruning_horizon.is_some(), horizon.is_some(), wire.tail.is_some(), !wire.inputs.is_empty()) {
            return Err(invalid_publication("A pruning horizon requires a nonempty rewrite with no second horizon or flush tail"));
        }
        let table_oid = wire.table_oid.filter(|oid| *oid > 0).ok_or_else(|| missing("publication table oid"))?;
        let tail = wire.tail.as_ref().map(|tail| -> Result<_> {
            let lower = Version(tail.lower.ok_or_else(|| missing("publication tail lower bound"))?);
            let upper = Version(tail.upper.ok_or_else(|| missing("publication tail upper bound"))?);
            if !step::tail_bounds_valid(lower.0, upper.0) {
                return Err(invalid_publication("Publication tail is empty or reversed"));
            }
            Ok((lower, upper))
        }).transpose()?;
        Ok(Self {
            table_oid,
            base: base.ok_or_else(|| missing("publication base"))?,
            inputs: wire.inputs.iter().cloned().map(ObjectName::try_from).collect::<Result<_>>()?,
            tail,
            outputs: wire.outputs.iter().map(ObjectRef::try_from).collect::<Result<_>>()?,
            absorbs_erase,
            horizon: horizon.or(pruning_horizon),
        })
    }
}

fn physical_key(object: &publication::PhysicalObject) -> Result<rtdb_blob::key::ObjectKey> {
    let name = object.name.clone().ok_or_else(|| missing("physical dependency name"))?;
    Ok(rtdb_blob::key::ObjectKey::new(rtdb_storage_encoding::object::published_object_key(name.try_into()?)?)?)
}

fn digest(bytes: Option<Vec<u8>>, field: &str) -> Result<Digest> {
    bytes.ok_or_else(|| missing(field))?.try_into()
        .map_err(|_| invalid_publication(format!("Publication {field} is not 32 bytes")))
}

fn missing(field: &str) -> Anomaly {
    invalid_publication(format!("Publication is missing its {field}"))
}

fn invalid_publication(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_PUBLICATION, message)
}

fn invalid_descriptor(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_unit_store::errors::PUBLICATION_DESCRIPTOR, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::id::Iid;

    #[test]
    fn a_cold_erase_settlement_waits_for_every_line_and_is_dated_by_the_latest() {
        let owed = vec![(3, Some(Timestamp(40))), (5, None), (7, Some(Timestamp(10)))];
        assert_eq!(ColdEraseSettlement::settle(Version(7), owed).unwrap(), None);
        let proved = vec![(3, Some(Timestamp(40))), (5, Some(Timestamp(90))), (7, Some(Timestamp(10)))];
        let settled = ColdEraseSettlement::settle(Version(7), proved).unwrap().unwrap();
        assert_eq!(settled.through(), Version(7));
        assert_eq!(settled.at(), Timestamp(90));
        assert_eq!(ColdEraseSettlement::decode(&settled.encode()).unwrap(), settled);
    }

    #[test]
    fn a_cold_erase_settlement_refuses_unordered_lines_and_a_last_line_short_of_through() {
        assert!(ColdEraseSettlement::settle(Version(7), vec![(5, Some(Timestamp(1))), (3, Some(Timestamp(1))), (7, Some(Timestamp(1)))]).is_err());
        assert!(ColdEraseSettlement::settle(Version(7), vec![(3, Some(Timestamp(1))), (3, Some(Timestamp(1))), (7, Some(Timestamp(1)))]).is_err());
        assert!(ColdEraseSettlement::settle(Version(7), vec![(3, Some(Timestamp(1)))]).is_err());
        assert!(ColdEraseSettlement::settle(Version(7), Vec::new()).is_err());
    }

    #[test]
    fn a_cold_erase_settlement_wire_with_an_owed_line_refuses() {
        let wire = publication::ColdEraseSettlement {
            through: Some(7),
            lines: vec![publication::ErasureLine { position: Some(7), settled_micros: None }],
        };
        assert!(ColdEraseSettlement::decode(&wire).is_err());
    }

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

    fn name(seq: u64) -> ObjectName { ObjectName { space: rtdb_storage_encoding::object::ObjectSpace::from_bytes([3; 32]), seq } }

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

    #[test]
    fn a_file_with_an_unnamed_object_is_refused_rather_than_named_in_part() {
        let whole = descriptor(7, TrieKey::l0(rtdb_storage_encoding::coord::Version(4)).unwrap());
        assert_eq!(whole.object_names().collect::<Vec<_>>(), [name(7), name(107)]);
        let mut unnamed = whole.clone();
        unnamed.metadata.as_mut().unwrap().name = None;
        let mut short = whole.clone();
        short.metadata.as_mut().unwrap().name.as_mut().unwrap().sequence = None;
        assert!(crate::LiveFile::new(whole).is_ok());
        for file in [unnamed, short] {
            assert_eq!(file.object_names().count(), 1);
            assert!(crate::LiveFile::new(file).is_err());
        }
    }

    fn outputs() -> Vec<publication::File> {
        let recency = rtdb_storage_encoding::calendar::CivilDate::from_epoch_day(19_000).unwrap();
        vec![
            descriptor(7, TrieKey::new(1, None, vec![], rtdb_storage_encoding::coord::Version(4)).unwrap()),
            descriptor(8, TrieKey::new(2, Some(recency), vec![3, 0], rtdb_storage_encoding::coord::Version(4)).unwrap()),
        ]
    }

    fn kernel_publication() -> Publication {
        Publication {
            table_oid: 7,
            base: Lsn(4),
            inputs: vec![name(1), name(2)],
            tail: Some((Version(4), Version(9))),
            outputs: outputs().iter().map(|file| ObjectRef::try_from(file).unwrap()).collect(),
            absorbs_erase: None, horizon: None,
        }
    }

    #[test]
    fn publish_record_round_trips_its_descriptors_and_projects_their_file_meta() {
        let record = PublishRecord::fixture(&kernel_publication(), outputs()).unwrap();
        let encoded = proto::Publication::from(&record).encode_to_vec();
        let decoded = PublishRecord::try_from(proto::Publication::decode(encoded.as_slice()).unwrap()).unwrap();
        assert_eq!(decoded, record);
        assert_eq!(decoded.wire().outputs, outputs());
        let publication = decoded.publication();
        assert_eq!(*publication, kernel_publication());
        assert_eq!(decoded.files().iter().map(LiveFile::meta).map(|file| (file.object, file.level, file.part.clone(), file.class)).collect::<Vec<_>>(), vec![
            (publication.outputs[0], 1, vec![], FileClass::Current),
            (publication.outputs[1], 2, vec![3, 0], FileClass::Historical),
        ]);
    }

    #[test]
    fn publication_horizon_round_trips_absence_and_exact_time() {
        let mut publication = kernel_publication();
        for horizon in [None, Some(Timestamp(0)), Some(Timestamp(-1)), Some(Timestamp(73))] {
            publication.horizon = horizon;
            let record = PublishRecord::fixture(&publication, outputs()).unwrap();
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

    fn counted(seq: u64, rows: i64) -> publication::File {
        publication::File {
            summary: Some(publication::Summary {
                metadata: Some(rtdb_format::trie::proto::TrieMetadata { row_count: Some(rows), ..Default::default() }), ..Default::default()
            }),
            ..descriptor(seq, TrieKey::new(1, None, vec![], rtdb_storage_encoding::coord::Version(4)).unwrap())
        }
    }

    fn rewrite_of(tallies: Vec<Tally>, recorded: i64) -> proto::Publication {
        let publication = Publication { tail: None,
            outputs: vec![ObjectRef::try_from(&counted(7, recorded)).unwrap()], ..kernel_publication() };
        let mut wire = PublishRecord::fixture(&publication, vec![counted(7, recorded)]).unwrap().wire;
        wire.rows = tallies.into_iter().map(Into::into).collect();
        wire
    }

    #[test]
    fn publication_bounds_keep_zero_distinct_from_absence_on_the_wire() {
        let sent = Bounds {
            base: Some(Lsn(0)), absorbs_erase: None, dropped_below: Some(DroppedBelow(Version(0))),
            horizon: Some(Timestamp(-1)), pruning_horizon: None, retry_floor: Some(RetryFloor(Timestamp(0))),
        };
        let wire = fields::planned_over(proto::Publication {
            absorbs_erase: Some(19), pruning_horizon: Some(23), table_oid: Some(7), ..Default::default()
        }, sent);
        let read = proto::Publication::decode(wire.encode_to_vec().as_slice()).unwrap();
        assert_eq!((read.table_oid, read.base, read.absorbs_erase, read.dropped_below), (Some(7), Some(0), None, Some(0)));
        assert_eq!((read.horizon, read.pruning_horizon, read.retry_floor), (Some(-1), None, Some(0)));
        let got = fields::bounds(&read);
        assert_eq!((got.base, got.absorbs_erase, got.dropped_below), (sent.base, sent.absorbs_erase, sent.dropped_below));
        assert_eq!((got.horizon, got.pruning_horizon, got.retry_floor), (sent.horizon, sent.pruning_horizon, sent.retry_floor));
    }

    #[test]
    fn a_record_whose_rows_do_not_close_is_not_a_record() {
        let left = Tally { read: 5, kept: 3, superseded: 2, ..Tally::default() };
        let kept = Tally { read: 4, kept: 4, ..Tally::default() };
        let record = PublishRecord::try_from(rewrite_of(vec![left, kept], 7)).unwrap();
        assert_eq!(record.rewritten().collect::<Vec<_>>(), [(name(1), &left), (name(2), &kept)]);
        assert!(PublishRecord::try_from(rewrite_of(vec![left, kept], 6)).is_err(), "a kept row that no file records");
        assert!(PublishRecord::try_from(rewrite_of(vec![left, Tally { read: 5, ..kept }], 7)).is_err(), "a row with no fate");
        assert!(PublishRecord::try_from(rewrite_of(vec![left], 3)).is_err(), "an input with no count");
        let mut short = rewrite_of(vec![left, kept], 7);
        short.rows[0].superseded = None;
        assert!(PublishRecord::try_from(short).is_err(), "a count left out is not zero");
    }

    #[test]
    fn a_flushed_tail_has_no_reason_to_leave_out_a_row() {
        let publication = Publication { inputs: vec![],
            outputs: vec![ObjectRef::try_from(&counted(7, 3)).unwrap()], ..kernel_publication() };
        let wire = PublishRecord::fixture(&publication, vec![counted(7, 3)]).unwrap().wire;
        let left = Tally { read: 4, kept: 3, superseded: 1, ..Tally::default() };
        assert!(PublishRecord::try_from(proto::Publication { rows: vec![left.into()], ..wire.clone() }).is_err());
        let absorbed = PublishRecord::try_from(wire.clone()).unwrap().absorbing(Version(5)).unwrap();
        assert_eq!((absorbed.publication().absorbs_erase, &absorbed.wire().rows), (Some(Version(5)), &wire.rows));
        assert!(PublishRecord::try_from(rewrite_of(vec![Tally { read: 1, kept: 1, ..Tally::default() }, Tally::default()], 1)).unwrap()
            .absorbing(Version(5)).is_err());
    }

    #[test]
    fn publish_record_refuses_outputs_its_descriptors_do_not_name() {
        let mut reordered = outputs();
        reordered.reverse();
        assert!(PublishRecord::fixture(&kernel_publication(), reordered).is_err());
        assert!(PublishRecord::fixture(&kernel_publication(), outputs()[..1].to_vec()).is_err());
    }

    #[test]
    fn publish_record_refuses_a_missing_field_an_empty_tail_or_a_keyless_output() {
        let wire = proto::Publication::from(&PublishRecord::fixture(&kernel_publication(), outputs()).unwrap());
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
            metadata: Some(rtdb_format::trie::proto::ArtefactRecord { kind: Some("entity-history".into()), definition_ordinal: Some(16_390), encoding: Some("f3".into()), definition_version: Some(1),
                scope: Some(rtdb_format::trie::proto::ArtefactScope::Trie as i32), ..Default::default() }),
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
        assert!(PublishRecord::fixture(&publication, files.clone()).is_ok());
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
            assert!(PublishRecord::fixture(&publication, candidates).is_err());

            let mut candidates = files.clone();
            candidates[0].metadata.as_mut().unwrap().sealed = Some(invalid.clone());
            assert!(PublishRecord::fixture(&publication, candidates).is_err());

            let mut derived = derived.clone();
            derived.object.as_mut().unwrap().sealed = Some(invalid);
            let mut candidates = files.clone();
            candidates[0].artefacts[0] = derived.clone();
            assert!(publication::File::decode_descriptor_body(&candidates[0].descriptor_body()).is_err());
            assert!(PublishRecord::fixture(&publication, candidates).is_err());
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

        let mut with_file = descriptor(7, TrieKey::l0(rtdb_storage_encoding::coord::Version(1)).unwrap());
        with_file.artefacts.push(derived_file(40));
        assert_eq!(with_file.object_names().collect::<Vec<_>>(), vec![name(7), name(107), name(40)]);
    }

    #[test]
    fn a_retirement_round_trips_and_refuses_outputs_a_repeated_version_or_a_file_of_a_version_it_retires() {
        let table = 7;
        let geo = |version| Retirement::Version { kind: "entity-history".into(), definition: rtdb_format_keys::table_keys::ArtefactId::new(16_390, "f3"), version };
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
            ..publication::DerivedRetirement::from(&Retirement::Version { kind: "entity-history".into(), definition: rtdb_format_keys::table_keys::ArtefactId::new(16_390, "f3"), version: 1 }) };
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
        for kind in ["spatial", "search", "unit.set", "index.sidecar-sections"] {
            let mut legacy = derived_file(40);
            legacy.metadata.as_mut().unwrap().kind = Some(kind.to_owned());
            assert!(derived_publication(table, Version(6), vec![(name(7), vec![legacy.clone()])]).is_err());
            let mut file = descriptor(7, TrieKey::l0(Version(1)).unwrap());
            file.artefacts.push(legacy);
            assert!(publication::File::decode_descriptor_body(&file.descriptor_body()).is_err());
        }
        let mut unnamed = derived_file(40);
        unnamed.object.as_mut().unwrap().name = None;
        assert!(derived_publication(table, Version(6), vec![(name(7), vec![unnamed])]).is_err());
    }

    #[test]
    fn a_unit_set_round_trips_as_part_of_the_file_and_its_reach() {
        let mut file = descriptor(7, TrieKey::l0(Version(1)).unwrap());
        file.unit_set = derived_file(40).object;
        file.unit_count = Some(2);
        let decoded = publication::File::decode_descriptor_body(&file.descriptor_body()).unwrap();
        assert_eq!(decoded, file);
        assert!(decoded.artefacts.is_empty());
        assert_eq!(decoded.object_names().collect::<Vec<_>>(), [name(7), name(107), name(40)]);
        assert!(file_meta(&publication::File { unit_count: None, ..file }).is_err());
    }

    #[test]
    fn prepared_backfill_keeps_the_builders_ledger_when_the_writer_witnesses_an_erase() {
        let runs = publication::index_backfill::Outcome::Runs(publication::IndexRuns {
            objects: vec![derived_file(40).object.unwrap()],
        });
        let record = index_backfill(7, Version(6), name(7), [5; 32], 1, runs).unwrap();
        let mark = rtdb_fold_core::erasure::LedgerMark(vec![([3; 16], Some(5))]);
        let request = crate::PublicationRequest::prepare(record, mark.clone()).unwrap();
        request.record().check_planned().unwrap();
        let (witnessed, held) = request.witnessing_erase(Version(4)).unwrap().into_parts();
        assert_eq!(held, mark);
        assert_eq!(witnessed.publication().absorbs_erase, Some(Version(4)));
        let (_, backfill) = witnessed.derivations()[0].backfill().unwrap();
        assert!(!backfill.planned_before([3; 16], 5));
        assert!(backfill.planned_before([3; 16], 6));
    }

    #[test]
    fn a_record_says_under_which_erases_its_files_were_masked() {
        let record = crate::derived_publication(1, Version(6), vec![(name(7), vec![derived_file(40)])]).unwrap();
        assert_eq!(record.masked(), None, "a record without a mark states none");
        let ledgers = [([3; 16], Some(5)), ([4; 16], None)];
        let record = record.planned_under(&ledgers).unwrap();
        let decoded = PublishRecord::try_from(proto::Publication::decode(record.wire().encode_to_vec().as_slice()).unwrap()).unwrap();
        assert_eq!(decoded.masked(), Some(&LedgerMark(ledgers.to_vec())));

        let stated = |change: &dyn Fn(&mut publication::PlannedMark)| {
            let mut wire = record.wire().clone();
            change(wire.masked.as_mut().unwrap());
            PublishRecord::try_from(wire)
        };
        assert!(stated(&|mark| mark.ledgers.reverse()).is_err());
        assert!(stated(&|mark| mark.ledgers[1].issuer = Some(vec![3; 16])).is_err(), "one ledger twice");
        assert!(stated(&|mark| mark.ledgers[0].issuer = None).is_err());
        assert!(stated(&|mark| mark.ledgers[0].issuer = Some(vec![3; 15])).is_err());
    }

    #[test]
    fn an_index_backfill_round_trips_and_requires_a_complete_typed_outcome() {
        use publication::index_backfill::Outcome;
        let object = derived_file(40).object.unwrap();
        let runs = Outcome::Runs(publication::IndexRuns { objects: vec![object.clone()] });
        let record = index_backfill(7, Version(6), name(7), [5; 32], u64::MAX, runs).unwrap();
        assert!(record.check_planned().is_err());
        let record = record.planned_under(&[([3; 16], Some(5))]).unwrap();
        assert!(record.check_planned().is_ok());
        let decoded = PublishRecord::try_from(proto::Publication::decode(record.wire().encode_to_vec().as_slice()).unwrap()).unwrap();
        assert_eq!(decoded, record);
        assert_eq!(decoded.index_backfill(), Some(([5; 32], u64::MAX)));
        assert_eq!(decoded.derivations()[0].object_names().collect::<Vec<_>>(), [name(40)]);

        for outcome in [
            Outcome::Runs(publication::IndexRuns { objects: vec![] }),
            Outcome::Runs(publication::IndexRuns { objects: vec![object.clone(), object.clone()] }),
            Outcome::Failure(publication::IndexBuildFailure { marker: Some(object), error_code: None, row: None }),
        ] {
            assert!(index_backfill(7, Version(6), name(7), [5; 32], 1, outcome).is_err());
        }
        let mut mixed = record.wire().clone();
        mixed.derivations[0].artefacts.push(derived_file(41));
        assert!(PublishRecord::try_from(mixed).is_err());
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
