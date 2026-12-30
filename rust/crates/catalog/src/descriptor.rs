//! A published file and the checked wire records that describe its objects.

use std::sync::Arc;

use prost::Message;
use rtdb_format::{IID_PREFIX_BYTES, IidPrefixRange, trie::{FileClass, FileMeta}};
use rtdb_format_keys::table_keys::TrieKey;
use rtdb_keys::names::{LineageId, UnitSeal};
use rtdb_storage_encoding::{coord::Version, hash::Digest, object::{ObjectName, ObjectRef}};
use rtdb_unit_contract::recovery_point::{Reached, Recorded};
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest as _, Sha256};

use crate::proto::publication;
use crate::publish_record_step::{self as step, BackfillOutcomeKind, FileClassTag, SealShapeVerdict};

/// A live file: the descriptor it was published with, and the catalog's view of it, projected from that descriptor.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveFile {
    meta: FileMeta,
    position: rtdb_format_keys::table_keys::TrieKey,
    descriptor: Arc<publication::File>,
}

impl LiveFile {
    pub fn new(descriptor: publication::File) -> Result<Self> {
        let (meta, position) = file_identity(&descriptor)?;
        Ok(Self { meta, position, descriptor: Arc::new(descriptor) })
    }
    pub fn meta(&self) -> &FileMeta { &self.meta }
    pub fn through(&self) -> Version { self.position.through() }
    /// Where the file stands in its table ([`rtdb_format_keys::table_keys::TrieKey::position`]).
    pub fn position(&self) -> &rtdb_format_keys::table_keys::TrieKey { &self.position }
    pub(super) fn descriptor_mut(&mut self) -> &mut publication::File { Arc::make_mut(&mut self.descriptor) }
    pub fn descriptor(&self) -> &Arc<publication::File> { &self.descriptor }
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
    pub fn physical_keys(&self) -> impl Iterator<Item = Result<rtdb_unit_contract::key::ObjectKey>> + '_ {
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
fn file_identity(file: &publication::File) -> Result<(FileMeta, TrieKey)> {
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

    pub(super) fn check(&self) -> Result<([u8; 32], u64)> {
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

impl publication::DerivedFile {
    pub(super) fn check(&self) -> Result<ObjectName> {
        let record = self.metadata.as_ref().ok_or_else(|| missing("derived file record"))?;
        if record.kind() != crate::artefact_kind::ENTITY_HISTORY.as_str()
            || record.scope != Some(rtdb_format::trie::proto::ArtefactScope::Trie as i32)
            || !record.pack_members.is_empty()
        {
            return Err(invalid_publication("A derived file must be intrinsic entity-history for one trie"));
        }
        self.object.as_ref().ok_or_else(|| missing("derived file object"))?.checked_name("derived file")
    }
}

fn physical_key(object: &publication::PhysicalObject) -> Result<rtdb_unit_contract::key::ObjectKey> {
    let name = object.name.clone().ok_or_else(|| missing("physical dependency name"))?;
    Ok(rtdb_unit_contract::key::ObjectKey::new(rtdb_storage_encoding::object::published_object_key(name.try_into()?)?)?)
}

fn digest(bytes: Option<Vec<u8>>, field: &str) -> Result<Digest> {
    bytes.ok_or_else(|| missing(field))?.try_into()
        .map_err(|_| invalid_publication(format!("Publication {field} is not 32 bytes")))
}

pub(super) fn missing(field: &str) -> Anomaly {
    invalid_publication(format!("Publication is missing its {field}"))
}

pub(super) fn invalid_publication(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_PUBLICATION, message)
}

fn invalid_descriptor(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_unit_contract::errors::PUBLICATION_DESCRIPTOR, error.to_string())
}
