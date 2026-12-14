use std::{collections::{BTreeMap, BTreeSet}, ops::Bound::{Excluded, Included}, sync::Arc};

use serde::{Deserialize, Serialize};
use rtdb_value::calendar::CivilDate;
use rtdb_format::{IidPrefixRange, run_index::RunIndexRef, trie::proto as trie_pb};
use crate::proto as catalog_pb;
use rtdb_format::table_keys::{ArtefactId, BRANCH_FACTOR, PartGroup, TableSlug, TrieKey};
use rtdb_value::object::published_object_key;
use rtdb_store::ExpectedObject;
use rtdb_blob::key::ObjectKey;
use rtdb_value::object::ObjectName;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp};
use rtdb_value::cell::{Cell, CellMask};

mod naming;

mod membership;

pub type TrieState = membership::TrieState<()>;

/// A fork at a cut below its basis root: the events of every file the catalog admitted at or before `at`, the root's
/// position, are visible only at or below the cut's `(system_time, position)` in the parent's log.
/// A file the database id admitted later is its own and uncapped; its compaction applies the cap while reading the
/// capped inputs, so an output is never capped.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkCap {
    /// The basis root's log position for a fork, or the `Restored` record's version for a restore. It is compared with
    /// versions (file admissions, `ForkMaterialized`), so it stays untyped until a split stream gives a fork's cap the
    /// root's frontier (engine audit A10); at one aligned stream they are equal.
    pub at: u64,
    /// The version of the cut, in the parent's line (engine audit A10).
    pub position: u64,
    pub system_time: Timestamp,
}

impl ForkCap {
    pub fn includes(self, time: Timestamp, position: Option<u64>) -> bool {
        (time, position.unwrap_or(0)) <= (self.system_time, self.position)
    }

    /// An ancestral erase still applies through a fork or restore.
    pub fn hides(self, header: &rtdb_value::time::EventHeader) -> bool {
        let position = header.position.and_then(|position| u64::try_from(position.transaction.0).ok());
        header.op != rtdb_value::time::EventOp::Erase && !self.includes(header.system_from, position)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct CatalogTrie {
    pub key: TrieKey,
    pub data_file_size: i64,
    pub metadata: Option<trie_pb::TrieMetadata>,
    pub state: TrieState,
    /// Files derived from this trie's data file; a published trie may hold several of one definition version, told apart
    /// by their object names.
    pub artefacts: Vec<trie_pb::ArtefactRecord>,
    pub metadata_file_size: Option<u64>,
    pub run_index: Option<RunIndexRef>,
    pub objects: TrieObjects,
    /// The lowest position whose rows the file holds, as the bounded catalog records it; with `key.through()`, the
    /// file's position range. `None` for a trie the catalog did not record one for, which covers every position below
    /// its `through`.
    pub first: Option<Version>,
    /// For a fork ancestor's file, the fork's cap: its events above this cut belong to no state of the fork, and
    /// every read and merge skips them, its erases apart.
    pub fork_cap: Option<ForkCap>,
    /// For a masked file, the cells its catalog reads it at (SHARD-v2 R60 P1 §5): its events at any other cell, erases
    /// included, belong to another file's state, and every read, index lookup and compaction input skips them. `None` for
    /// a file read whole, as every file of a database never placed is.
    pub owned: Option<Arc<CellMask>>,
    /// The `iid` prefixes the file's published summary records, `None` when it records none.
    pub iids: Option<IidPrefixRange>,
}

/// The index sections a published file carries beside its rows (wave 46 I1): the position of the last row it holds,
/// and the section of each index of its table, by projection identity and table generation.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TrieSections {
    pub last_written: Option<u64>,
    pub sections: Vec<(([u8; 32], u64), PublishedObject)>,
    failures: Vec<(([u8; 32], u64), Arc<str>)>,
}

impl TrieSections {
    /// The section of `key`'s index and generation.
    pub fn runs<'a>(
        &'a self, key: &rtdb_index::section::SectionKey,
    ) -> impl Iterator<Item = &'a PublishedObject> + use<'a> {
        let key = (key.identity, key.generation);
        self.sections.iter().filter(move |(held, _)| *held == key).map(|(_, object)| object)
    }

    pub fn failure(&self, key: &rtdb_index::section::SectionKey) -> Option<&Arc<str>> {
        self.failures.iter().find(|(held, _)| *held == (key.identity, key.generation)).map(|(_, code)| code)
    }

    fn of(descriptor: &catalog_pb::publication::File) -> Result<Self> {
        let mut sections = descriptor.sections.iter().map(|section| {
            let identity = section.identity.as_deref().and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
                .ok_or_else(|| invalid("A published index section has no projection identity"))?;
            let generation = section.generation.ok_or_else(|| invalid("A published index section has no generation"))?;
            Ok(((identity, generation), PublishedObject::of(&section.object, "index section")?))
        }).collect::<Result<Vec<_>>>()?;
        let mut failures = Vec::new();
        for backfill in &descriptor.index_backfills {
            use catalog_pb::publication::index_backfill::Outcome;
            let key = backfill.key()?;
            match &backfill.outcome {
                Some(Outcome::Runs(runs)) => {
                    for run in &runs.objects {
                        sections.push((key, PublishedObject::from_wire(run, "index backfill run")?));
                    }
                }
                Some(Outcome::Failure(failure)) if !failure.error_code().is_empty() => {
                    failures.push((key, Arc::from(failure.error_code())));
                }
                _ => return Err(invalid("A published index backfill has no outcome")),
            }
        }
        let last_written = descriptor.summary.as_ref().and_then(|summary| summary.positions.as_ref()).and_then(|positions| positions.last);
        Ok(Self { last_written, sections, failures })
    }
}

/// The sections of a file that carries none: one of the block-numbered catalog, whose rows predate every index.
static NO_SECTIONS: TrieSections = TrieSections { last_written: None, sections: Vec::new(), failures: Vec::new() };

/// Where a trie's data, metadata and derived files are stored.
#[derive(Clone, Debug, PartialEq)]
pub enum TrieObjects {
    /// Under the table's slug, named by the trie key: the tries of the block-numbered catalog.
    Keyed,
    /// Under the object names of the descriptor the trie was published with; each derived file is identified by its name.
    Published {
        data: PublishedObject,
        metadata: PublishedObject,
        owner_view: rtdb_format::derived::OwnerView,
        derived: Vec<(trie_pb::ArtefactRecord, PublishedObject)>,
        sections: TrieSections,
        unit_filter: Option<Arc<[u8]>>,
        /// The sealed object holding the file's exact unit set (SHARD-v2 §5.1 K11), `None` for a file that has none yet.
        unit_set: Option<crate::PublishedUnitSet>,
    },
}

/// One object a published trie's descriptor names: its name, the key a reader reads it under, and what the descriptor
/// records of its stored bytes.
#[derive(Clone, Debug, PartialEq)]
pub struct PublishedObject {
    pub name: ObjectName,
    /// The object's own key, or the key of its page view where a reader's view of the descriptor overlays pages of it.
    pub key: ObjectKey,
    /// Typed page view when a reader's view overlays patched pages onto the base unit.
    pub view: Option<rtdb_unit_store::page_view::PageView>,
    /// The digest of the object's stored bytes and its length, when the descriptor records the digest; never for a page
    /// view, whose bytes no stored digest covers.
    pub expected: Option<ExpectedObject>,
}

impl PublishedObject {
    pub fn source(&self) -> rtdb_unit_store::page_view::UnitSource<'_> {
        match &self.view {
            Some(view) => rtdb_unit_store::page_view::UnitSource::View(view),
            None => rtdb_unit_store::page_view::UnitSource::Unit(&self.key),
        }
    }

    fn of(object: &Option<catalog_pb::publication::PhysicalObject>, what: &str) -> Result<Self> {
        let object = object.as_ref().ok_or_else(|| invalid(format!("A published file has no {what} object")))?;
        Self::from_wire(object, what)
    }

    fn from_wire(object: &catalog_pb::publication::PhysicalObject, what: &str) -> Result<Self> {
        let name: ObjectName = object.name.clone().ok_or_else(|| invalid(format!("A published file has no {what} object")))?.try_into()?;
        let sha256 = object.sha256.as_deref().map(<[u8; 32]>::try_from).transpose()
            .map_err(|_| invalid(format!("A published file's {what} digest is not 32 bytes")))?;
        let key = object_key(published_object_key(name)?)?;
        match object.sealed.as_ref().and_then(|sealed| sealed.overlay.as_ref()) {
            Some(overlay) => {
                let view = crate::page_view::page_view(key, overlay)
                    .map_err(|error| invalid(format!("A published file's {what} overlay is malformed: {error}")))?;
                let view_key = view.key()
                    .map_err(|error| invalid(format!("A published file's {what} overlay is malformed: {error}")))?;
                Ok(Self { name, key: view_key, view: Some(view), expected: None })
            }
            None => Ok(Self { name, key, view: None, expected: sha256.map(|sha256| ExpectedObject { sha256, length: object.length }) }),
        }
    }
}

impl CatalogTrie {
    pub fn notification(key: TrieKey, data_file_size: i64, metadata: Option<trie_pb::TrieMetadata>) -> Result<Self> {
        if data_file_size < 0 { return Err(invalid("Trie file size is negative")); }
        Ok(Self { key, data_file_size, metadata, state: TrieState::Nascent, artefacts: Vec::new(),
            metadata_file_size: None, run_index: None, objects: TrieObjects::Keyed, first: None, fork_cap: None, owned: None, iids: None })
    }

    /// The scan view of a file the bounded catalog holds live, from the descriptor it was published with: its files are
    /// read under the descriptor's object names, and its derived files are its artefacts.
    pub fn published(descriptor: &catalog_pb::publication::File) -> Result<Self> {
        let key: TrieKey = descriptor.trie_key.as_deref().ok_or_else(|| invalid("A published file has no trie key"))?.parse()?;
        let length = |object: &Option<catalog_pb::publication::PhysicalObject>| object.as_ref().and_then(|object| object.length);
        let data_file_size = length(&descriptor.data).ok_or_else(|| invalid("A published file has no data length"))?;
        let data_file_size = i64::try_from(data_file_size).map_err(|_| invalid("A published file's data length exceeds the trie size range"))?;
        let metadata_file_size = length(&descriptor.metadata).filter(|size| *size > 0);
        let run_index = descriptor.run_index.as_ref().map(RunIndexRef::from);
        if let Some(index) = &run_index {
            let size = metadata_file_size.ok_or_else(|| invalid("A published file with a run index has no metadata length"))?;
            index.validate_length(size)?;
        }
        let artefacts = descriptor.artefacts.iter();
        let unit_set = match (&descriptor.unit_set, descriptor.unit_count) {
            (Some(object), Some(count)) if count > 0 => Some(crate::PublishedUnitSet {
                object: PublishedObject::from_wire(object, "unit set")?, count,
            }),
            (None, None) => None,
            _ => return Err(invalid("A unit set requires an object and a positive unit count")),
        };
        let derived = artefacts.clone().map(|file| {
            let record = file.metadata.clone().ok_or_else(|| invalid("A published derived file has no artefact record"))?;
            Ok((record, PublishedObject::of(&file.object, "derived")?))
        }).collect::<Result<Vec<_>>>()?;
        let metadata = PublishedObject::of(&descriptor.metadata, "metadata")?;
        let owner_view = match &metadata.view {
            Some(_) => rtdb_format::derived::OwnerView::Patched { metadata_key: metadata.key.to_string() },
            None => rtdb_format::derived::OwnerView::Stored,
        };
        let objects = TrieObjects::Published {
            data: PublishedObject::of(&descriptor.data, "data")?, metadata, owner_view, derived,
            sections: TrieSections::of(descriptor)?,
            unit_filter: descriptor.unit_filter.as_deref().map(Arc::from), unit_set,
        };
        let iids = descriptor.summary.as_ref().map(catalog_pb::publication::Summary::iid_prefixes).transpose()?.flatten();
        Ok(Self { key, data_file_size, metadata: descriptor.summary.as_ref().and_then(|summary| summary.metadata.clone()),
            state: TrieState::Live, artefacts: artefacts.filter_map(|file| file.metadata.clone()).collect(),
            metadata_file_size, run_index, objects, first: None, fork_cap: None, owned: None, iids })
    }

    /// This trie with the lowest position whose rows it holds.
    pub fn with_first(mut self, first: Version) -> Self {
        self.first = Some(first);
        self
    }

    /// Marks the physical metadata replacement selected by the authenticated successor walk.
    pub fn with_followed_metadata(mut self) -> Self {
        if let TrieObjects::Published { metadata, owner_view, .. } = &mut self.objects {
            *owner_view = rtdb_format::derived::OwnerView::Patched { metadata_key: metadata.key.to_string() };
        }
        self
    }

    /// The index sections this file carries.
    pub fn index_sections(&self) -> &TrieSections {
        match &self.objects {
            TrieObjects::Published { sections, .. } => sections,
            TrieObjects::Keyed => &NO_SECTIONS,
        }
    }

    /// The sealed object holding this file's exact set of unit fingerprints, `None` for a file with none: one whose rows hold no
    /// unit, whose Bloom filter is then exact, or whose set was lost. A removal pass treats a file it cannot read a set of as
    /// holding any unit its filter hits.
    pub fn unit_set(&self) -> Option<&crate::PublishedUnitSet> {
        match &self.objects {
            TrieObjects::Keyed => None,
            TrieObjects::Published { unit_set, .. } => unit_set.as_ref(),
        }
    }

    pub fn may_contain_units(&self, table: &rtdb_value::id::TableRef, units: impl IntoIterator<Item = rtdb_value::unit_digest::UnitDigest>) -> Result<bool> {
        let filter = match &self.objects {
            TrieObjects::Keyed => None,
            TrieObjects::Published { unit_filter, .. } => unit_filter.as_deref(),
        };
        super::unit_filter::require_held_unit_evidence(table, filter)?;
        super::unit_filter::may_contain_units(filter, units)
    }

    /// This trie read under a fork's cap.
    pub fn with_fork_cap(mut self, cap: Option<ForkCap>) -> Self {
        self.fork_cap = cap;
        self
    }

    /// This trie read at the cells `owned`, `None` for its whole span (SHARD-v2 R60 P1 §5).
    pub fn with_owned(mut self, owned: Option<CellMask>) -> Self {
        self.owned = owned.map(Arc::new);
        self
    }

    /// Whether a read of this trie skips `header`: an assertion above the fork's cap, whose erases still reach the fork,
    /// or any event of a row at a cell outside the file's mask, its erases included, since that cell's rows are another
    /// file's (SHARD-v2 R60 P1 §5).
    pub fn hides(&self, header: &rtdb_value::time::EventHeader) -> bool {
        self.fork_cap.is_some_and(|cap| cap.hides(header)) || !self.owns(&header.iid)
    }

    /// Whether the file's catalog reads the row `iid` from it: always for a file read whole.
    pub fn owns(&self, iid: &rtdb_value::id::Iid) -> bool {
        self.owned.as_ref().is_none_or(|owned| owned.holds(Cell::At(iid.cell())))
    }

    /// Whether the file's published statistics answer for its rows (SHARD-v2 R60 P1 §5): not for a masked file, whose
    /// page, leaf, `FileMeta` and descriptor statistics (row counts, min and max, temporal summaries, sketches, text
    /// statistics) count rows outside its mask. They may still prune, since a bound over more rows bounds fewer.
    pub fn answers_from_metadata(&self) -> bool { self.owned.is_none() }

    /// Whether the file may hold rows of a position in the nonempty interval `(after, upper]`.
    pub fn covers(&self, after: Version, upper: Version) -> bool {
        after < upper && self.key.through() > after && self.first.is_none_or(|first| first <= upper)
    }

    /// The store key of this trie's data file.
    pub fn data_key(&self, slug: &TableSlug) -> Result<ObjectKey> {
        match &self.objects {
            TrieObjects::Keyed => object_key(slug.data_key(&self.key)),
            TrieObjects::Published { data, .. } => Ok(data.key.clone()),
        }
    }

    /// The store key of this trie's metadata file.
    pub fn metadata_key(&self, slug: &TableSlug) -> Result<ObjectKey> {
        match &self.objects {
            TrieObjects::Keyed => object_key(slug.metadata_key(&self.key)),
            TrieObjects::Published { metadata, .. } => Ok(metadata.key.clone()),
        }
    }

    /// The store key of the file `record` describes, derived from this trie.
    /// A published trie resolves the record it holds, not its definition version, which several of its files may share.
    pub fn artefact_key(&self, slug: &TableSlug, record: &trie_pb::ArtefactRecord) -> Result<ObjectKey> {
        match &self.objects {
            TrieObjects::Keyed => object_key(rtdb_format::table_keys::recorded_artefact_key(slug, &self.key, record)?),
            TrieObjects::Published { derived, .. } => {
                let (_, object) = derived.iter().find(|(held, _)| held == record)
                    .ok_or_else(|| invalid("The trie was published without the derived file a record names"))?;
                Ok(object.key.clone())
            }
        }
    }

    /// Each file a published trie's descriptor derives from it, with its record; none for a keyed trie.
    pub fn derived_files(&self) -> &[(trie_pb::ArtefactRecord, PublishedObject)] {
        match &self.objects {
            TrieObjects::Keyed => &[],
            TrieObjects::Published { derived, .. } => derived,
        }
    }

    /// What the descriptor records of the data file's stored bytes; `None` for a keyed trie or one recorded without it.
    pub fn data_object(&self) -> Option<ExpectedObject> {
        match &self.objects {
            TrieObjects::Keyed => None,
            TrieObjects::Published { data, .. } => data.expected,
        }
    }

    /// What the descriptor records of the metadata file's stored bytes, as [`CatalogTrie::data_object`].
    pub fn metadata_object(&self) -> Option<ExpectedObject> {
        match &self.objects {
            TrieObjects::Keyed => None,
            TrieObjects::Published { metadata, .. } => metadata.expected,
        }
    }

    /// What the descriptor records of the stored bytes of the derived file `record` describes, as
    /// [`CatalogTrie::data_object`].
    pub fn artefact_object(&self, record: &trie_pb::ArtefactRecord) -> Option<ExpectedObject> {
        self.derived_files().iter().find(|(held, _)| held == record).and_then(|(_, object)| object.expected)
    }

    pub fn to_proto(&self, table: &TableRef) -> catalog_pb::TrieDetails {
        let state = match self.state {
            TrieState::Nascent => 0, TrieState::Live => 1,
            TrieState::Garbage { .. } => 2,
        };
        catalog_pb::TrieDetails {
            table_name: Some(table.schema_and_table()), trie_key: Some(self.key.to_string()),
            data_file_size: Some(self.data_file_size), trie_metadata: self.metadata.clone(),
            trie_state: Some(state), garbage_as_of: None, artefacts: self.artefacts.clone(),
            metadata_file_size: self.metadata_file_size, run_index: self.run_index.map(Into::into),
        }
    }

    pub fn artefact(&self, kind: &str, id: &ArtefactId, definition_version: i64) -> Option<&trie_pb::ArtefactRecord> {
        self.artefacts.iter().find(|record| same_artefact(record, kind, id, definition_version))
    }

    /// The intrinsic derived artefact matching `descriptor` (same `KindId` and `FormatGeneration`), if recorded.
    pub fn intrinsic_artefact(&self, descriptor: crate::derived::KindDescriptor) -> Option<&trie_pb::ArtefactRecord> {
        self.artefacts.iter().find(|record| {
            record.kind() == descriptor.id.as_str()
                && record.typed_format_generation() == Some(descriptor.format)
        })
    }

    /// The resolved [`OwnerView`] of this trie in the reading database's catalog (X8''', X8'''').
    pub fn owner_view(&self) -> rtdb_format::derived::OwnerView {
        match &self.objects {
            TrieObjects::Keyed => rtdb_format::derived::OwnerView::Stored,
            TrieObjects::Published { owner_view, .. } => owner_view.clone(),
        }
    }

    /// Whether this trie holds a derived record covering `(kind, origin, format)` over its current resolved view.
    pub fn covers_derived(
        &self,
        kind: rtdb_format::derived::KindId,
        origin: rtdb_format::derived::DerivedOrigin,
        format: rtdb_format::derived::FormatGeneration,
    ) -> bool {
        self.covering_derived(kind, origin, format).is_some()
    }

    /// The derived record covering `(kind, origin, format)` over this trie's current resolved view, if it holds one.
    pub fn covering_derived(
        &self,
        kind: rtdb_format::derived::KindId,
        origin: rtdb_format::derived::DerivedOrigin,
        format: rtdb_format::derived::FormatGeneration,
    ) -> Option<&trie_pb::ArtefactRecord> {
        let resolved = self.owner_view();
        self.artefacts.iter().find(|record| {
            record.kind() == kind.as_str()
                && record.typed_format_generation() == Some(format)
                && record.typed_owner_view() == resolved
                && match origin {
                    rtdb_format::derived::DerivedOrigin::Intrinsic => {
                        record.definition_ordinal() == rtdb_format::table_keys::BUILT_IN_ARTEFACT_ORDINAL
                    }
                    rtdb_format::derived::DerivedOrigin::Declared { generation } => {
                        record.definition_version() == generation as i64
                    }
                }
        })
    }

    fn garbage(&mut self) { self.state = TrieState::Garbage { as_of: () }; self.metadata = None; }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Shard { pub level: i64, pub recency: Option<CivilDate>, pub part: Vec<u8> }

impl Shard {
    pub fn of(key: &TrieKey) -> Self { Self { level: key.level(), recency: key.recency(), part: key.part().to_vec() } }
    fn root(level: i64, recency: Option<CivilDate>) -> Self { Self { level, recency, part: Vec::new() } }
}

#[derive(Clone, Debug)]
struct ShardValue { max_through: Option<Version>, tries: imbl::OrdMap<Version, CatalogTrie> }
impl Default for ShardValue {
    fn default() -> Self { Self { max_through: None, tries: imbl::OrdMap::new() } }
}
impl ShardValue {
    fn insert(&mut self, trie: CatalogTrie) {
        self.max_through = self.max_through.max(Some(trie.key.through()));
        self.tries.insert(trie.key.through(), trie);
    }
    fn promote(&mut self, block: Version) {
        if let Some(trie) = self.tries.get_mut(&block) {
            if trie.state == TrieState::Nascent { trie.state = TrieState::Live; }
        }
    }
    fn supersede(&mut self, block: Version, partial_limit: Option<i64>) {
        let covered: Vec<_> = self.tries.range(..=block).filter_map(|(block, trie)| {
            (trie.state == TrieState::Live && partial_limit.is_none_or(|limit| trie.data_file_size < limit)).then_some(*block)
        }).collect();
        for block in covered { self.tries[&block].garbage(); }
    }
    fn retire(&mut self) {
        let serving: Vec<_> = self.tries.iter().filter_map(|(block, trie)| {
            matches!(trie.state, TrieState::Live | TrieState::Nascent).then_some(*block)
        }).collect();
        for block in serving { self.tries[&block].garbage(); }
    }
}

#[derive(Clone, Debug, Default)]
struct TableTries {
    shards: BTreeMap<Shard, ShardValue>,
    l1h_recencies: BTreeMap<Version, BTreeSet<CivilDate>>,
    /// When the table's relation was retired: every trie it holds or later receives is garbage from then on.
    retired: Option<Timestamp>,
    /// How many of the files [`TrieCatalog::with_live_tries`] installed are read under a fork's cap.
    capped: usize,
}

impl TableTries {
    fn shard_with_floor(&mut self, shard: Shard, block: Version) -> &mut ShardValue {
        self.shards.entry(shard).or_insert_with(|| ShardValue { max_through: Some(block), ..ShardValue::default() })
    }
    fn cover_l0(&mut self, block: Version) {
        // Compaction stops primary scans using these tries. Their immutable
        // descriptors still certify the original input to derived indexes.
        self.shard_with_floor(Shard::root(0, None), block).supersede(block, None);
    }
    /// Supersedes every trie the table holds with no successor.
    fn retire(&mut self, as_of: Timestamp) {
        self.retired.get_or_insert(as_of);
        for shard in self.shards.values_mut() { shard.retire(); }
        self.l1h_recencies.clear();
    }
    fn apply(&mut self, mut trie: CatalogTrie, file_size_target: i64) -> Result<()> {
        let shard = Shard::of(&trie.key);
        let block = trie.key.through();
        if self.shards.get(&shard).is_some_and(|state| state.max_through >= Some(block)) { return Ok(()); }
        if self.retired.is_some() {
            trie.garbage();
            self.shards.entry(shard).or_default().insert(trie);
            return Ok(());
        }
        match (shard.level, shard.recency) {
            (0, _) => { trie.state = TrieState::Live; self.shards.entry(shard).or_default().insert(trie); }
            (1, Some(recency)) => {
                let current = Shard { level: 1, recency: None, part: shard.part.clone() };
                trie.state = if self.shards.get(&current).is_some_and(|state| state.tries.range(block..).any(|(_, trie)| trie.state == TrieState::Live)) {
                    TrieState::Live
                } else { TrieState::Nascent };
                if trie.state == TrieState::Nascent && shard.part.is_empty() {
                    self.l1h_recencies.entry(block).or_default().insert(recency);
                }
                self.shards.entry(shard).or_default().insert(trie);
            }
            (1, None) => {
                if let Some(recencies) = self.l1h_recencies.remove(&block) {
                    for recency in recencies {
                        if let Some(state) = self.shards.get_mut(&Shard::root(1, Some(recency))) { state.promote(block); }
                    }
                }
                let state = self.shard_with_floor(Shard::root(1, None), block);
                state.supersede(block, Some(file_size_target));
                trie.state = TrieState::Live;
                state.insert(trie);
                self.cover_l0(block);
            }
            (2, Some(recency)) => {
                let state = self.shard_with_floor(shard, block);
                state.supersede(block, Some(file_size_target));
                trie.state = TrieState::Live;
                state.insert(trie);
                self.shard_with_floor(Shard::root(1, Some(recency)), block).supersede(block, None);
            }
            _ => {
                let mut parent_part = shard.part.clone();
                if parent_part.pop().is_none() { return Err(invalid("Tiered trie has no IID partition")); }
                trie.state = TrieState::Nascent;
                self.shards.entry(shard.clone()).or_default().insert(trie);
                let siblings: [Shard; BRANCH_FACTOR as usize] = std::array::from_fn(|bucket| {
                    let mut part = parent_part.clone();
                    part.push(bucket as u8);
                    Shard { level: shard.level, recency: shard.recency, part }
                });
                let members = siblings.each_ref().map(|key| {
                    let member = self.shards.get(key)?.tries.get(&block)?;
                    let usable = matches!(member.state, TrieState::Nascent | TrieState::Live);
                    Some((member.key.through().0 as i64, usable))
                });
                if crate::tiered_publication::can_publish(members, block.0 as i64) {
                    for sibling in siblings {
                        if let Some(value) = self.shards.get_mut(&sibling) { value.promote(block); }
                    }
                    self.shard_with_floor(Shard { level: shard.level - 1, recency: shard.recency, part: parent_part }, block)
                        .supersede(block, None);
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct TrieCatalog {
    tables: imbl::OrdMap<TableRef, Arc<TableTries>>,
    file_size_target: i64,
    naming_epoch: u64,
}

/// The files of one view read under a fork's cap, per table: while a view holds any, an access path that answers from
/// a file's metadata or a derived index, rather than resolving its events, stands aside for the scans that read it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RestoringIndexes(BTreeMap<TableRef, usize>);

impl RestoringIndexes {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }
    /// The capped files left across every table.
    pub fn remaining(&self) -> usize { self.0.values().sum() }
    /// The capped files left in `table`.
    pub fn table(&self, table: &TableRef) -> usize { self.0.get(table).copied().unwrap_or(0) }
    /// Each table with capped files left, and how many.
    pub fn tables(&self) -> impl Iterator<Item = (&TableRef, usize)> { self.0.iter().map(|(table, capped)| (table, *capped)) }
}

impl Default for TrieCatalog {
    fn default() -> Self { Self { tables: imbl::OrdMap::new(), file_size_target: 100 * 1024 * 1024, naming_epoch: 0 } }
}

impl TrieCatalog {
    pub fn new(file_size_target: i64) -> Result<Self> {
        if file_size_target <= 0 { return Err(invalid("Trie file size target must be positive")); }
        Ok(Self { tables: imbl::OrdMap::new(), file_size_target, naming_epoch: 0 })
    }
    fn table_or_default(&mut self, table: TableRef) -> &mut TableTries {
        Arc::make_mut(self.tables.entry(table).or_default())
    }
    fn table_mut(&mut self, table: &TableRef) -> Option<&mut TableTries> {
        self.tables.get_mut(table).map(Arc::make_mut)
    }
    pub fn without_split_table(&self, table: &TableRef) -> Self {
        let mut next = self.clone();
        next.tables.remove(table);
        next
    }

    pub fn tables(&self) -> impl Iterator<Item = &TableRef> { self.tables.keys() }
    pub fn holds(&self, table: &TableRef) -> bool { self.tables.contains_key(table) }

    /// Whether any file in this view is read under a fork's cap.
    pub fn fork_capped(&self) -> bool { self.tables.values().any(|tries| tries.capped > 0) }

    /// The files in this view read under a fork's cap, per table.
    pub fn restoring_indexes(&self) -> RestoringIndexes {
        RestoringIndexes(self.tables.iter().filter(|(_, tries)| tries.capped > 0).map(|(table, tries)| (table.clone(), tries.capped)).collect())
    }

    /// The view with `table`'s entry replaced by exactly `tries`, each live.
    /// No supersession runs: the bounded catalog has already decided which files are live.
    /// Refuses two files at one shard and block index, which this view cannot tell apart.
    pub fn with_live_tries(&self, table: TableRef, tries: impl IntoIterator<Item = CatalogTrie>, _as_of: Timestamp) -> Result<Self> {
        let mut state = TableTries::default();
        let mut tries: Vec<_> = tries.into_iter().collect();
        tries.sort_by(|left, right| left.key.cmp(&right.key));
        state.capped = tries.iter().filter(|trie| trie.fork_cap.is_some()).count();
        for mut trie in tries {
            trie.state = TrieState::Live;
            let shard = state.shards.entry(Shard::of(&trie.key)).or_default();
            if shard.tries.contains_key(&trie.key.through()) {
                return Err(invalid(format!("Two live files share the trie position of {}", trie.key)));
            }
            shard.insert(trie);
        }
        let mut next = self.clone();
        next.tables.insert(table, Arc::new(state));
        Ok(next)
    }

    /// The view of only the tables `keep` admits.
    pub fn retaining(&self, keep: impl Fn(&TableRef) -> bool) -> Self {
        let tables = self.tables.iter().filter(|(table, _)| keep(table)).map(|(table, tries)| (table.clone(), Arc::clone(tries))).collect();
        Self { tables, file_size_target: self.file_size_target, naming_epoch: self.naming_epoch }
    }

    pub fn file_size_target(&self) -> i64 { self.file_size_target }
    /// The highest tail position a trie of `shard` holds, if any.
    pub fn max_through(&self, table: &TableRef, shard: &Shard) -> Option<Version> {
        self.tables.get(table).and_then(|table| table.shards.get(shard)).and_then(|state| state.max_through)
    }
    pub fn l0_max_through(&self, table: &TableRef) -> Option<Version> { self.max_through(table, &Shard::root(0, None)) }
    /// The adopted source tries whose tails end after `after` and through `through`, in order, including ones covered by
    /// primary compaction.
    /// Positions start at 1, so `Version(0)` as `after` takes every trie through `through`.
    pub fn l0_source(
        &self,
        table: &TableRef,
        after: Version,
        through: Version,
    ) -> impl Iterator<Item = &CatalogTrie> {
        self.tables.get(table)
            .and_then(|table| table.shards.get(&Shard::root(0, None)))
            .filter(|_| after < through)
            .into_iter()
            .flat_map(move |source| source.tries.range((Excluded(after), Included(through))).map(|(_, trie)| trie))
    }
    pub fn iter_tries(&self, table: &TableRef) -> impl Iterator<Item = &CatalogTrie> {
        self.tables.get(table).into_iter().flat_map(|table| table.shards.values()).flat_map(|shard| shard.tries.values())
    }
    pub fn all_tries(&self, table: &TableRef) -> Vec<&CatalogTrie> {
        let mut result: Vec<_> = self.tables.get(table).into_iter().flat_map(|table| table.shards.values()).flat_map(|shard| shard.tries.values()).collect();
        result.sort_by(|left, right| left.key.scan_precedence().cmp(&right.key.scan_precedence()));
        result
    }
    pub fn current_tries(&self, table: &TableRef) -> Vec<&CatalogTrie> {
        let inventory: Vec<_> = self.all_tries(table).into_iter().map(|trie| (trie, trie.state)).collect();
        membership::select_live(&inventory)
    }
    /// The entry the catalog holds for `key`, live, nascent or garbage.
    pub fn trie(&self, table: &TableRef, key: &TrieKey) -> Option<&CatalogTrie> {
        self.tables.get(table)?.shards.get(&Shard::of(key))?.tries.get(&key.through()).filter(|trie| &trie.key == key)
    }
    /// The entries the catalog holds for a partition group's members, in bucket order; a member it does not hold is left out.
    pub fn group_members(&self, table: &TableRef, group: &PartGroup) -> Vec<&CatalogTrie> {
        group.members().iter().filter_map(|key| self.trie(table, key)).collect()
    }
    pub fn has_current_tries(&self, table: &TableRef) -> bool {
        self.iter_tries(table).any(|trie| trie.state == TrieState::Live)
    }
    pub fn live_and_nascent_tries(&self, table: &TableRef) -> Vec<&CatalogTrie> {
        self.all_tries(table).into_iter().filter(|trie| !matches!(trie.state, TrieState::Garbage { .. })).collect()
    }
    /// When the table's relation was retired, if it was.
    pub fn retired_as_of(&self, table: &TableRef) -> Option<Timestamp> {
        self.tables.get(table).and_then(|state| state.retired)
    }

    pub fn with_cataloged_retirements<'a>(
        &self,
        retirements: impl IntoIterator<Item = (&'a TableRef, Timestamp)>,
    ) -> Self {
        let mut next = self.clone();
        for (table, as_of) in retirements {
            next.tables.insert(table.clone(), Arc::new(TableTries { retired: Some(as_of), ..TableTries::default() }));
        }
        next
    }

    /// Supersedes every trie of each retired table with no successor, and makes each trie the table later receives garbage on arrival (trie-cat.allium: RetireTable).
    /// A table the catalog does not hold yet is recorded too, so its first flushed tries arrive as garbage.
    /// A table already retired keeps its first retirement time.
    pub fn with_retired_tables(&self, tables: impl IntoIterator<Item = TableRef>, as_of: Timestamp) -> Self {
        let mut next = self.clone();
        for table in tables { next.table_or_default(table).retire(as_of); }
        next
    }

    pub fn with_tries(&self, table: TableRef, tries: impl IntoIterator<Item = CatalogTrie>, _as_of: Timestamp) -> Result<Self> {
        let mut next = self.clone();
        let state = next.table_or_default(table);
        for trie in tries {
            state.apply(trie, self.file_size_target)?;
        }
        Ok(next)
    }
    pub fn without_tries(&self, table: &TableRef, keys: &BTreeSet<TrieKey>) -> Self {
        let mut next = self.clone();
        if let Some(table) = next.table_mut(table) {
            for key in keys {
                if key.level() == 0 { continue; }
                if let Some(shard) = table.shards.get_mut(&Shard::of(key)) {
                    if shard.tries.get(&key.through()).is_some_and(|trie| trie.key == *key && matches!(trie.state, TrieState::Garbage { .. })) {
                        shard.tries.remove(&key.through());
                    }
                }
            }
        }
        next
    }
    /// Keeps the first record for each definition version, except when a live trie replaces its obsolete group's record with its own.
    pub fn with_artefacts(&self, table: &TableRef, entries: impl IntoIterator<Item = (TrieKey, trie_pb::ArtefactRecord)>) -> Self {
        self.with_artefacts_at(table, entries, Timestamp(0))
    }

    pub fn with_artefacts_at(&self, table: &TableRef, entries: impl IntoIterator<Item = (TrieKey, trie_pb::ArtefactRecord)>, _as_of: Timestamp) -> Self {
        let mut next = self.clone();
        if let Some(state) = next.table_mut(table) {
            for (key, record) in entries {
                let Ok(owner) = rtdb_format::table_keys::artefact_owner(&key, &record) else { continue; };
                let Some(trie) = state.shards.get_mut(&Shard::of(&key)).and_then(|shard| shard.tries.get_mut(&key.through())).filter(|trie| trie.key == key) else { continue };
                let (kind, id, version) = (record.kind(), record.artefact_id(), record.definition_version());
                let held = trie.artefacts.iter_mut().find(|held| same_artefact(held, kind, &id, version));
                match held {
                    None => trie.artefacts.push(record),
                    Some(held) if trie.state == TrieState::Live && held.scope() == trie_pb::ArtefactScope::Trie
                        && matches!(owner, rtdb_format::table_keys::ArtefactOwner::Pack(_)) => *held = record,
                    Some(held) if trie.state == TrieState::Live && held.scope() == trie_pb::ArtefactScope::Pack
                        && record.scope() == trie_pb::ArtefactScope::Trie
                        && rtdb_format::table_keys::artefact_owner(&key, held).is_ok_and(|owner| owner.tries().iter().any(|member| {
                            self.trie(table, member).is_none_or(|trie| matches!(trie.state, TrieState::Garbage { .. }))
                        })) => *held = record,
                    Some(held) if held.scope() == trie_pb::ArtefactScope::PartGroup
                        && record.scope() == trie_pb::ArtefactScope::Trie
                        && trie.state == TrieState::Live
                        && key.part_group().is_some_and(|group| group.members().iter().any(|member| {
                            self.trie(table, member).is_none_or(|trie| matches!(trie.state, TrieState::Garbage { .. }))
                        })) => *held = record,
                    Some(_) => {}
                }
            }
        }
        next
    }
    /// A record matches an entry on kind, artefact id and definition version alone.
    pub fn without_artefacts(&self, table: &TableRef, entries: impl IntoIterator<Item = (TrieKey, trie_pb::ArtefactRecord)>) -> Self {
        self.without_artefacts_at(table, entries, None)
    }

    pub fn without_artefacts_at(&self, table: &TableRef, entries: impl IntoIterator<Item = (TrieKey, trie_pb::ArtefactRecord)>,
        _position: Option<rtdb_value::position::ReplicaPosition>) -> Self {
        let mut next = self.clone();
        if let Some(state) = next.table_mut(table) {
            for (key, record) in entries {
                let Some(trie) = state.shards.get_mut(&Shard::of(&key)).and_then(|shard| shard.tries.get_mut(&key.through())).filter(|trie| trie.key == key) else { continue };
                trie.artefacts.retain(|held| !same_artefact(held, record.kind(), &record.artefact_id(), record.definition_version()));
            }
        }
        next
    }
}

fn object_key(key: String) -> Result<ObjectKey> {
    ObjectKey::new(key).map_err(|error| Anomaly::from_code(crate::errors::TRIE_OBJECT_KEY, error.to_string()))
}

fn same_artefact(record: &trie_pb::ArtefactRecord, kind: &str, id: &ArtefactId, definition_version: i64) -> bool {
    record.kind() == kind && record.names(id) && record.definition_version() == definition_version
}

fn invalid(message: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_TRIE_CATALOG, message.to_string()) }

#[cfg(test)]
mod published_tests {
    use rtdb_value::object::PhysicalObjectName;
    use rtdb_value::object::ObjectName;

    use super::*;

    fn name(sequence: u64) -> ObjectName {
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        PhysicalObjectName { sequence, ..producer }.history_name()
    }

    fn object(sequence: u64) -> Option<catalog_pb::publication::PhysicalObject> {
        Some(catalog_pb::publication::PhysicalObject { sealed: None, name: Some(name(sequence).into()), sha256: Some(vec![1; 32]), length: Some(8), version: None })
    }

    fn record(kind: &str) -> trie_pb::ArtefactRecord {
        trie_pb::ArtefactRecord { kind: Some(kind.into()), definition_ordinal: Some(16_390), encoding: Some("history".into()), definition_version: Some(1), ..Default::default() }
    }

    #[test]
    fn a_published_trie_reads_its_files_under_the_descriptor_object_names() {
        let descriptor = catalog_pb::publication::File {
            data: object(1), metadata: object(2),
            trie_key: Some(TrieKey::l0(Version(4)).unwrap().to_string()),
            artefacts: vec![catalog_pb::publication::DerivedFile { object: object(3), metadata: Some(record("entity-history")), planned: None }],
            ..Default::default()
        };
        let trie = CatalogTrie::published(&descriptor).unwrap();
        let slug = TableSlug::recorded("docs").unwrap();
        let key = |sequence| ObjectKey::new(published_object_key(name(sequence)).unwrap()).unwrap();
        assert_eq!(trie.data_key(&slug).unwrap(), key(1));
        assert_eq!(trie.metadata_key(&slug).unwrap(), key(2));
        assert_eq!(trie.artefacts, vec![record("entity-history")]);
        assert_eq!(trie.artefact_key(&slug, &record("entity-history")).unwrap(), key(3));
        let expected = Some(ExpectedObject { sha256: [1; 32], length: Some(8) });
        assert_eq!((trie.data_object(), trie.metadata_object(), trie.artefact_object(&record("entity-history"))), (expected, expected, expected));
        assert!(trie.artefact_key(&slug, &record("search")).is_err(), "a record the descriptor did not publish names no file");
        assert!(CatalogTrie::published(&catalog_pb::publication::File { metadata: None, ..descriptor }).is_err());
    }

    #[test]
    fn intrinsic_artefact_matches_by_kind_and_format_generation() {
        let descriptor = crate::derived::entity_history::DESCRIPTOR;
        let current = trie_pb::ArtefactRecord {
            kind: Some(descriptor.id.to_string()),
            format_generation: Some(descriptor.format.get()),
            ..Default::default()
        };
        let stale = trie_pb::ArtefactRecord {
            kind: Some(descriptor.id.to_string()),
            format_generation: Some(descriptor.format.get() + 1),
            ..Default::default()
        };
        let descriptor_file = catalog_pb::publication::File {
            data: object(1), metadata: object(2),
            trie_key: Some(TrieKey::l0(Version(4)).unwrap().to_string()),
            artefacts: vec![
                catalog_pb::publication::DerivedFile { object: object(3), metadata: Some(stale), planned: None },
                catalog_pb::publication::DerivedFile { object: object(4), metadata: Some(current.clone()), planned: None },
            ],
            ..Default::default()
        };
        let trie = CatalogTrie::published(&descriptor_file).unwrap();
        assert_eq!(trie.intrinsic_artefact(descriptor), Some(&current));
    }
}

#[cfg(test)]
mod restoring_tests {
    use super::*;

    fn tries(capped: &[bool]) -> Vec<CatalogTrie> {
        capped.iter().zip(1..).map(|(capped, through)| {
            CatalogTrie::notification(TrieKey::l0(Version(through)).unwrap(), 0, None).unwrap().with_fork_cap(capped.then_some(ForkCap { at: through, position: 1, system_time: Timestamp(5) }))
        }).collect()
    }

    #[test]
    fn the_restoring_status_counts_each_tables_capped_files_until_a_rewrite_replaces_them() {
        let (docs, other, plain) = (TableRef::new("public", "docs"), TableRef::new("public", "other"), TableRef::new("public", "plain"));
        let view = TrieCatalog::default()
            .with_live_tries(docs.clone(), tries(&[true, true, false]), Timestamp(10)).unwrap()
            .with_live_tries(other.clone(), tries(&[true]), Timestamp(10)).unwrap()
            .with_live_tries(plain.clone(), tries(&[false]), Timestamp(10)).unwrap();
        let restoring = view.restoring_indexes();
        assert_eq!((restoring.table(&docs), restoring.table(&other), restoring.table(&plain), restoring.remaining()), (2, 1, 0, 3));
        assert_eq!(restoring.tables().map(|(table, _)| table.clone()).collect::<Vec<_>>(), [docs.clone(), other.clone()]);
        assert!(view.retaining(|table| *table == docs).fork_capped(), "a view keeps the counts of the tables it retains");

        let view = view.with_live_tries(docs.clone(), tries(&[false, false]), Timestamp(11)).unwrap();
        assert_eq!(view.restoring_indexes().remaining(), 1);
        let view = view.with_live_tries(other, tries(&[false]), Timestamp(11)).unwrap();
        assert!(view.restoring_indexes().is_empty() && !view.fork_capped());
    }
}

impl TryFrom<&catalog_pb::TrieDetails> for CatalogTrie {
    type Error = Anomaly;

    fn try_from(value: &catalog_pb::TrieDetails) -> Result<Self> {
        let key = value.trie_key.as_deref().ok_or_else(|| invalid("Trie details have no trie key"))?.parse()?;
        let state = match value.trie_state.ok_or_else(|| invalid("Trie details have no trie state"))? {
            0 => TrieState::Nascent,
            1 => TrieState::Live,
            2 => TrieState::Garbage { as_of: () },
            state => return Err(invalid(format!("Unknown trie state {state}"))),
        };
        let data_file_size = value.data_file_size.ok_or_else(|| invalid("Trie details have no data file size"))?;
        if data_file_size < 0 { return Err(invalid("Trie file size is negative")); }
        let metadata_file_size = value.metadata_file_size.filter(|size| *size > 0);
        let run_index = value.run_index.as_ref().map(RunIndexRef::from);
        if let Some(index) = &run_index {
            let size = metadata_file_size.ok_or_else(|| invalid("Trie details with a run index have no metadata length"))?;
            index.validate_length(size)?;
        }
        Ok(Self {
            key, data_file_size, metadata: value.trie_metadata.clone(), state, artefacts: value.artefacts.clone(),
            metadata_file_size, run_index, objects: TrieObjects::Keyed, first: None, fork_cap: None, owned: None, iids: None,
        })
    }
}

#[cfg(test)]
mod decode_tests {
    use super::*;

    fn valid_details() -> catalog_pb::TrieDetails {
        catalog_pb::TrieDetails {
            trie_key: Some(TrieKey::l0(Version(4)).unwrap().to_string()),
            trie_state: Some(1),
            data_file_size: Some(64),
            ..Default::default()
        }
    }

    #[test]
    fn trie_details_decode_refuses_absent_required_fields() {
        assert!(CatalogTrie::try_from(&valid_details()).is_ok());

        let mut missing_key = valid_details();
        missing_key.trie_key = None;
        assert!(CatalogTrie::try_from(&missing_key).is_err());

        let mut missing_state = valid_details();
        missing_state.trie_state = None;
        assert!(CatalogTrie::try_from(&missing_state).is_err());

        let mut missing_size = valid_details();
        missing_size.data_file_size = None;
        assert!(CatalogTrie::try_from(&missing_size).is_err());

        let mut missing_metadata_size = valid_details();
        missing_metadata_size.run_index = Some(trie_pb::RunIndex { prefix_length: Some(32) });
        assert!(CatalogTrie::try_from(&missing_metadata_size).is_err());
    }
}
