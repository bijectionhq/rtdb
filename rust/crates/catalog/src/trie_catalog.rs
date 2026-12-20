use std::{collections::{BTreeMap, btree_map::Entry}, sync::Arc};

use serde::{Deserialize, Serialize};
use rtdb_format::{IidPrefixRange, run_index::RunIndexRef, trie::proto as trie_pb};
use crate::proto as catalog_pb;
use rtdb_format::{derived::OwnerView, table_keys::TrieKey};
use rtdb_value::object::published_object_key;
use rtdb_store::ExpectedObject;
use rtdb_blob::key::ObjectKey;
use rtdb_value::object::ObjectName;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp};
use rtdb_domain::cell::{CellMask};
use rtdb_value::cell::{Cell};

/// A fork at a cut below its basis root (or at a bitemporal `(valid_time, system_time)` coordinate): the events of
/// every file the catalog admitted at or before `at`, the root's position, are visible only at or below the cut's
/// `(system_time, position)` in the parent's log and within `valid_time` when present.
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
    /// Optional valid-time upper bound (inclusive) for bitemporal forks: inherited parent events whose valid interval
    /// lies strictly after `valid_time` are hidden, and straddling intervals are clipped to `[MIN, valid_time]`.
    #[serde(default)]
    pub valid_time: Option<Timestamp>,
}

impl ForkCap {
    pub fn includes(self, time: Timestamp, position: Option<u64>) -> bool {
        (time, position.unwrap_or(0)) <= (self.system_time, self.position)
    }

    /// The valid-time window `[Timestamp::MIN, valid_time]` admitted by this cap, if bitemporally capped.
    pub fn valid_cap_interval(self) -> Option<rtdb_value::time::Interval> {
        let valid_time = self.valid_time?;
        rtdb_value::time::Interval::between(Timestamp::MIN, valid_time).ok()
    }

    /// Whether an inherited event with `valid_time` overlaps this fork's valid-time cap.
    pub fn includes_valid(self, valid_time: rtdb_value::time::Interval) -> bool {
        match self.valid_cap_interval() {
            Some(cap) => valid_time.intersects(cap),
            None => true,
        }
    }

    /// Clips an inherited event's valid interval to this fork's valid-time cap, returning `None` if disjoint.
    pub fn clip_valid_time(self, valid_time: rtdb_value::time::Interval) -> Option<rtdb_value::time::Interval> {
        match self.valid_cap_interval() {
            Some(cap) => valid_time.intersection(cap),
            None => Some(valid_time),
        }
    }

    /// Clips an inherited event header against this cap's `(valid_time, system_time)` coordinates, returning `None`
    /// when hidden. Ancestral erases pass through unclipped.
    pub fn clip_header(self, mut header: rtdb_value::time::EventHeader) -> Option<rtdb_value::time::EventHeader> {
        if self.hides(&header) {
            return None;
        }
        if header.op != rtdb_value::time::EventOp::Erase {
            header.valid_time = self.clip_valid_time(header.valid_time)?;
        }
        Some(header)
    }

    /// Clips an inherited stored event against this cap's `(valid_time, system_time)` coordinates, returning `None`
    /// when hidden. Ancestral erases pass through unclipped.
    pub fn clip_event(self, mut event: rtdb_format::event::StoredEvent) -> Option<rtdb_format::event::StoredEvent> {
        let header = event.header();
        if self.hides(&header) {
            return None;
        }
        if header.op != rtdb_value::time::EventOp::Erase {
            event.valid_time = self.clip_valid_time(event.valid_time)?;
        }
        Some(event)
    }

    /// Clips an inherited page event against this cap's `(valid_time, system_time)` coordinates, returning `None`
    /// when hidden. Ancestral erases pass through unclipped.
    pub fn clip_page_event(self, mut event: rtdb_format::event::PageEvent) -> Option<rtdb_format::event::PageEvent> {
        let header = rtdb_format::event::EncodedEvent::header(&event);
        if self.hides(&header) {
            return None;
        }
        if header.op != rtdb_value::time::EventOp::Erase {
            event.valid_time = self.clip_valid_time(event.valid_time)?;
        }
        Some(event)
    }

    /// An ancestral erase still applies through a fork or restore.
    pub fn hides(self, header: &rtdb_value::time::EventHeader) -> bool {
        let position = header.position.and_then(|position| u64::try_from(position.transaction.0).ok());
        header.op != rtdb_value::time::EventOp::Erase
            && (!self.includes(header.system_from, position) || !self.includes_valid(header.valid_time))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct CatalogTrie {
    pub key: TrieKey,
    pub data_file_size: i64,
    pub data_format: Option<rtdb_format::DataFormat>,
    pub metadata: Option<trie_pb::TrieMetadata>,
    pub metadata_file_size: Option<u64>,
    pub run_index: Option<RunIndexRef>,
    pub data: PublishedObject,
    pub metadata_file: PublishedObject,
    owner_view: OwnerView,
    derived: Vec<(trie_pb::ArtefactRecord, PublishedObject)>,
    sections: TrieSections,
    unit_filter: Option<Arc<[u8]>>,
    unit_set: Option<crate::PublishedUnitSet>,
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

impl crate::PublishedUnitSet {
    /// The exact unit set `descriptor` names, `None` where it names none.
    pub(crate) fn of(descriptor: &catalog_pb::publication::File) -> Result<Option<Self>> {
        match (&descriptor.unit_set, descriptor.unit_count) {
            (Some(object), Some(count)) if count > 0 => Ok(Some(Self { object: PublishedObject::from_wire(object, "unit set")?, count })),
            (None, None) => Ok(None),
            _ => Err(invalid("A unit set requires an object and a positive unit count")),
        }
    }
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
        let unit_set = crate::PublishedUnitSet::of(descriptor)?;
        let derived = descriptor.artefacts.iter().map(|file| {
            let record = file.metadata.clone().ok_or_else(|| invalid("A published derived file has no artefact record"))?;
            Ok((record, PublishedObject::of(&file.object, "derived")?))
        }).collect::<Result<Vec<_>>>()?;
        let data = PublishedObject::of(&descriptor.data, "data")?;
        let metadata_file = PublishedObject::of(&descriptor.metadata, "metadata")?;
        let owner_view = match &metadata_file.view {
            Some(_) => OwnerView::Patched { metadata_key: metadata_file.key.to_string() },
            None => OwnerView::Stored,
        };
        let sections = TrieSections::of(descriptor)?;
        let unit_filter = descriptor.unit_filter.as_deref().map(Arc::from);
        let iids = descriptor.summary.as_ref().map(catalog_pb::publication::Summary::iid_prefixes).transpose()?.flatten();
        let metadata = descriptor.summary.as_ref().and_then(|summary| summary.metadata.clone());
        let data_format = metadata.as_ref().and_then(|meta| meta.data_format).map(|tag| {
            use trie_pb::trie_metadata::Encoding;
            match Encoding::try_from(tag) {
                Ok(Encoding::ArrowIpc) => Ok(rtdb_format::DataFormat::ArrowIpc),
                Ok(Encoding::Parquet) => Ok(rtdb_format::DataFormat::Parquet),
                Err(_) => Err(invalid("Unknown published data format")),
            }
        }).transpose()?;
        Ok(Self {
            key, data_file_size, data_format, metadata,
            metadata_file_size, run_index, data, metadata_file, owner_view, derived, sections, unit_filter, unit_set,
            first: None, fork_cap: None, owned: None, iids,
        })
    }

    /// Materializes a [`crate::ColdRunEntry`] from a loaded [`crate::ColdManifest`] into a scan-ready [`CatalogTrie`],
    /// reading its data through its source descriptor's page view, where the descriptor overlays one, and applying
    /// `fork_cap`.
    pub fn from_cold_entry(
        entry: &crate::cold_manifest::ColdRunEntry,
        fork_cap: Option<ForkCap>,
    ) -> Result<Self> {
        entry.validate()?;
        let data_file_size = i64::try_from(entry.byte_len)
            .map_err(|_| invalid("A cold run's data length exceeds the trie size range"))?;
        let data_name = crate::cold_manifest::ColdRunEntry::synthetic_object_name(
            &entry.data_key,
            entry.trie_key.through().0,
        );
        let (view, data_format) = match &entry.source {
            Some(source) => {
                let trie = Self::published(&source.file()?)?;
                (trie.data.view, trie.data_format)
            }
            None => (None, None),
        };
        let (data_key, data_view, data_expected) = match view {
            Some(view) => {
                let view_key = view
                    .key()
                    .map_err(|error| invalid(format!("A cold run's page view is malformed: {error}")))?;
                (view_key, Some(view), None)
            }
            None => (
                entry.data_key.clone(),
                None,
                entry.data_sha256.map(|sha256| ExpectedObject { sha256, length: Some(entry.byte_len) }),
            ),
        };
        let data = PublishedObject {
            name: data_name,
            key: data_key,
            view: data_view,
            expected: data_expected,
        };
        let meta_name = crate::cold_manifest::ColdRunEntry::synthetic_object_name(
            &entry.meta_key,
            entry.trie_key.through().0,
        );
        let metadata_file = PublishedObject {
            name: meta_name,
            key: entry.meta_key.clone(),
            view: None,
            expected: entry.meta_sha256.map(|sha256| ExpectedObject {
                sha256,
                length: entry.meta_byte_len,
            }),
        };
        Ok(Self {
            key: entry.trie_key.clone(),
            data_file_size,
            data_format,
            metadata: None,
            metadata_file_size: entry.meta_byte_len.filter(|size| *size > 0),
            run_index: None,
            data,
            metadata_file,
            owner_view: OwnerView::Stored,
            derived: Vec::new(),
            sections: TrieSections::default(),
            unit_filter: None,
            unit_set: None,
            first: entry.first,
            fork_cap,
            owned: None,
            iids: entry.iids,
        })
    }

    /// This trie with the lowest position whose rows it holds.
    pub fn with_first(mut self, first: Version) -> Self {
        self.first = Some(first);
        self
    }

    /// Marks the physical metadata replacement selected by the authenticated successor walk.
    pub fn with_followed_metadata(mut self) -> Self {
        self.owner_view = OwnerView::Patched { metadata_key: self.metadata_file.key.to_string() };
        self
    }

    /// The index sections this file carries.
    pub fn index_sections(&self) -> &TrieSections { &self.sections }

    /// The sealed object holding this file's exact set of unit fingerprints.
    /// A removal pass treats a file it cannot read a set of as holding any unit its filter hits.
    pub fn unit_set(&self) -> Option<&crate::PublishedUnitSet> { self.unit_set.as_ref() }

    pub fn may_contain_units(&self, table: &TableRef, units: impl IntoIterator<Item = rtdb_value::unit_digest::UnitDigest>) -> Result<bool> {
        let filter = self.unit_filter.as_deref();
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

    /// Clips `header` under this trie's ownership mask and bitemporal fork cap, returning `None` if hidden.
    pub fn clip_header(&self, header: rtdb_value::time::EventHeader) -> Option<rtdb_value::time::EventHeader> {
        if !self.owns(&header.iid) {
            return None;
        }
        match self.fork_cap {
            Some(cap) => cap.clip_header(header),
            None => Some(header),
        }
    }

    /// Clips `event` under this trie's ownership mask and bitemporal fork cap, returning `None` if hidden.
    pub fn clip_event(&self, event: rtdb_format::event::StoredEvent) -> Option<rtdb_format::event::StoredEvent> {
        if !self.owns(&event.iid) {
            return None;
        }
        match self.fork_cap {
            Some(cap) => cap.clip_event(event),
            None => Some(event),
        }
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
    pub fn data_key(&self) -> ObjectKey { self.data.key.clone() }

    /// The store key of this trie's metadata file.
    pub fn metadata_key(&self) -> ObjectKey { self.metadata_file.key.clone() }

    /// Each file the descriptor derives from this trie, with its record.
    pub fn derived_files(&self) -> &[(trie_pb::ArtefactRecord, PublishedObject)] { &self.derived }

    /// What the descriptor records of the data file's stored bytes.
    pub fn data_object(&self) -> Option<ExpectedObject> { self.data.expected }

    /// What the descriptor records of the metadata file's stored bytes.
    pub fn metadata_object(&self) -> Option<ExpectedObject> { self.metadata_file.expected }

    /// The intrinsic derived file matching the descriptor by kind and format generation.
    pub fn intrinsic_artefact(&self, descriptor: crate::derived::KindDescriptor) -> Option<&(trie_pb::ArtefactRecord, PublishedObject)> {
        self.derived.iter().find(|(record, _)| {
            record.kind() == descriptor.id.as_str()
                && record.typed_format_generation() == Some(descriptor.format)
        })
    }

    /// The resolved owner view of this trie in the reading database's catalog.
    pub fn owner_view(&self) -> OwnerView { self.owner_view.clone() }

    /// Whether this trie holds a derived record covering `(kind, origin, format)` over its current resolved view.
    pub fn covers_derived(
        &self,
        kind: rtdb_format::derived::KindId,
        origin: rtdb_format::derived::DerivedOrigin,
        format: rtdb_format::derived::FormatGeneration,
    ) -> bool {
        self.derived.iter().any(|(record, _)| {
            record.kind() == kind.as_str()
                && record.typed_format_generation() == Some(format)
                && record.typed_owner_view() == self.owner_view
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
}

#[derive(Clone, Debug, Default)]
struct TableTries {
    /// Indexed by level, recency, partition and through version, independent of naming epoch.
    tries: BTreeMap<TrieKey, CatalogTrie>,
    retired: Option<Timestamp>,
    capped: usize,
    /// Compact cold-manifest archive root for historical runs offloaded out of `tries`.
    cold: crate::cold_manifest::ColdArchiveRoot,
}

#[derive(Clone, Debug, Default)]
pub struct TrieCatalog {
    tables: imbl::OrdMap<TableRef, Arc<TableTries>>,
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

impl TrieCatalog {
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

    /// The view with the table's entry replaced by the live files selected by the bounded catalog.
    /// Preserves any existing cold archive root for `table`.
    /// Refuses two files at the same trie position.
    pub fn with_live_tries(&self, table: TableRef, tries: impl IntoIterator<Item = CatalogTrie>) -> Result<Self> {
        let existing_cold = self.tables.get(&table).map(|existing| existing.cold.clone()).unwrap_or_default();
        let mut state = TableTries { cold: existing_cold, ..TableTries::default() };
        for trie in tries {
            let position = trie.key.clone().with_epoch(0);
            match state.tries.entry(position) {
                Entry::Vacant(slot) => {
                    state.capped += usize::from(trie.fork_cap.is_some());
                    slot.insert(trie);
                }
                Entry::Occupied(_) => return Err(invalid(format!("Two live files share the trie position of {}", trie.key))),
            }
        }
        let mut next = self.clone();
        next.tables.insert(table, Arc::new(state));
        Ok(next)
    }

    /// Returns the compact cold archive root of `table`, if it has any cold manifests.
    pub fn cold_archive(&self, table: &TableRef) -> Option<&crate::cold_manifest::ColdArchiveRoot> {
        self.tables.get(table).map(|state| &state.cold).filter(|cold| !cold.is_empty())
    }

    /// Iterates every table that holds at least one cold manifest summary.
    pub fn cold_archives(&self) -> impl Iterator<Item = (&TableRef, &crate::cold_manifest::ColdArchiveRoot)> {
        self.tables.iter().filter_map(|(table, state)| (!state.cold.is_empty()).then_some((table, &state.cold)))
    }

    /// Whether `table` holds any cold manifest summaries.
    pub fn has_cold_archive(&self, table: &TableRef) -> bool {
        self.cold_archive(table).is_some()
    }

    /// Replaces `table`'s [`crate::ColdArchiveRoot`] while keeping its hot tries intact.
    pub fn with_cold_archive(
        &self,
        table: TableRef,
        cold: crate::cold_manifest::ColdArchiveRoot,
    ) -> Result<Self> {
        cold.validate()?;
        let mut next = self.clone();
        let mut state = next.tables.get(&table).map(|existing| (**existing).clone()).unwrap_or_default();
        state.cold = cold;
        if state.tries.is_empty() && state.retired.is_none() && state.cold.is_empty() {
            next.tables.remove(&table);
        } else {
            next.tables.insert(table, Arc::new(state));
        }
        Ok(next)
    }

    /// Synchronizes cold archive roots across all tables from `archives`, preserving hot tries and retirements.
    pub fn with_cold_archives(
        &self,
        archives: &BTreeMap<TableRef, crate::cold_manifest::ColdArchiveRoot>,
    ) -> Result<Self> {
        for cold in archives.values() {
            cold.validate()?;
        }
        let mut next = self.clone();
        let existing_tables: Vec<TableRef> = next.tables.keys().cloned().collect();
        for table in existing_tables {
            if !archives.contains_key(&table) && next.tables.get(&table).is_some_and(|state| !state.cold.is_empty()) {
                let mut state = (**next.tables.get(&table).expect("table exists")).clone();
                state.cold = crate::cold_manifest::ColdArchiveRoot::default();
                if state.tries.is_empty() && state.retired.is_none() {
                    next.tables.remove(&table);
                } else {
                    next.tables.insert(table, Arc::new(state));
                }
            }
        }
        for (table, cold) in archives {
            if cold.is_empty() {
                continue;
            }
            if next.tables.get(table).is_some_and(|state| state.cold == *cold) {
                continue;
            }
            let mut state = next.tables.get(table).map(|existing| (**existing).clone()).unwrap_or_default();
            state.cold = cold.clone();
            next.tables.insert(table.clone(), Arc::new(state));
        }
        Ok(next)
    }

    /// Zero-copy fork inheritance of every table's [`crate::ColdArchiveRoot`] summary pointers from `parent`.
    pub fn inherit_cold_archives_from(&self, parent: &TrieCatalog) -> Self {
        let mut next = self.clone();
        for (table, cold) in parent.cold_archives() {
            let mut state = next.tables.get(table).map(|existing| (**existing).clone()).unwrap_or_default();
            state.cold = cold.clone();
            next.tables.insert(table.clone(), Arc::new(state));
        }
        next
    }

    /// Atomically offloads aged historical (`r<date>`, level > 0) runs out of `table`'s hot `CatalogTrie`
    /// into an immutable [`crate::ColdManifest`] and records its summary in `ColdArchiveRoot`.
    pub fn offload_to_cold_manifest(
        &self,
        table: &TableRef,
        runs: Vec<crate::cold_manifest::ColdRunEntry>,
        manifest_key: ObjectKey,
    ) -> Result<crate::cold_manifest::ColdOffloadOutcome> {
        let manifest = crate::cold_manifest::ColdManifest::new(runs)?;
        let Some(existing) = self.tables.get(table) else {
            return Err(Anomaly::from_code(
                crate::errors::COLD_MANIFEST,
                format!("Cannot offload cold runs for table {table}: table has no hot tries"),
            ));
        };
        let mut state = (**existing).clone();
        for entry in &manifest.entries {
            if entry.trie_key.level() <= 0 || entry.trie_key.recency().is_none() {
                return Err(Anomaly::from_code(
                    crate::errors::COLD_MANIFEST,
                    format!("Only aged historical r<date> runs may offload to cold manifests: {}", entry.trie_key),
                ));
            }
            let position = entry.trie_key.clone().with_epoch(0);
            let Some(removed) = state.tries.remove(&position) else {
                return Err(Anomaly::from_code(
                    crate::errors::COLD_MANIFEST,
                    format!("Hot trie {} is not live in table {table}", entry.trie_key),
                ));
            };
            if removed.key != entry.trie_key {
                return Err(Anomaly::from_code(
                    crate::errors::COLD_MANIFEST,
                    format!(
                        "Hot trie epoch mismatch for {}: expected {}, found {}",
                        table, entry.trie_key, removed.key,
                    ),
                ));
            }
            if removed.fork_cap.is_some() {
                state.capped = state.capped.saturating_sub(1);
            }
        }
        let summary = manifest.summary(manifest_key)?;
        state.cold.push_summary(summary.clone())?;
        let mut next = self.clone();
        next.tables.insert(table.clone(), Arc::new(state));
        Ok(crate::cold_manifest::ColdOffloadOutcome {
            catalog: next,
            manifest,
            summary,
        })
    }

    /// Atomically replaces one [`crate::ColdManifestSummary`] in `table`'s [`crate::ColdArchiveRoot`] by its successor's.
    pub fn replace_cold_manifest(
        &self,
        table: &TableRef,
        old_manifest_key: &ObjectKey,
        new_summary: crate::cold_manifest::ColdManifestSummary,
    ) -> Result<Self> {
        let Some(existing) = self.tables.get(table) else {
            return Err(Anomaly::from_code(
                crate::errors::COLD_MANIFEST,
                format!("Table {table} has no cold archive to replace manifest {old_manifest_key}"),
            ));
        };
        let mut state = (**existing).clone();
        state.cold.replace_summary(old_manifest_key, new_summary)?;
        let mut next = self.clone();
        next.tables.insert(table.clone(), Arc::new(state));
        Ok(next)
    }

    /// O(1) crypto-shredding catalog transition removing compartment-aligned cold manifest summaries
    /// matching `(compartment_unit, erase_cut)` once their `keyhome` unit key is retired.
    pub fn retire_compartment_runs(
        &self,
        table: &TableRef,
        compartment_unit: rtdb_value::unit_digest::UnitDigest,
        erase_cut: Version,
    ) -> (Self, crate::cold_manifest::CompartmentRetirement) {
        let Some(existing) = self.tables.get(table) else {
            return (self.clone(), crate::cold_manifest::CompartmentRetirement::default());
        };
        let mut state = (**existing).clone();
        let retirement = state.cold.retire_compartment(compartment_unit, erase_cut);
        if retirement.retired_manifests.is_empty() {
            return (self.clone(), retirement);
        }
        let mut next = self.clone();
        if state.tries.is_empty() && state.retired.is_none() && state.cold.is_empty() {
            next.tables.remove(table);
        } else {
            next.tables.insert(table.clone(), Arc::new(state));
        }
        (next, retirement)
    }

    /// The view of only the tables the predicate admits.
    pub fn retaining(&self, keep: impl Fn(&TableRef) -> bool) -> Self {
        let tables = self.tables.iter().filter(|(table, _)| keep(table)).map(|(table, tries)| (table.clone(), Arc::clone(tries))).collect();
        Self { tables }
    }

    pub fn iter_tries(&self, table: &TableRef) -> impl Iterator<Item = &CatalogTrie> {
        self.tables.get(table).into_iter().flat_map(|table| table.tries.values())
    }

    pub fn current_tries(&self, table: &TableRef) -> Vec<&CatalogTrie> {
        let mut tries: Vec<_> = self.iter_tries(table).collect();
        tries.sort_by(|left, right| left.key.scan_precedence().cmp(&right.key.scan_precedence()));
        tries
    }

    pub fn trie(&self, table: &TableRef, key: &TrieKey) -> Option<&CatalogTrie> {
        self.tables.get(table)?.tries.get(&key.clone().with_epoch(0)).filter(|trie| &trie.key == key)
    }

    pub fn has_current_tries(&self, table: &TableRef) -> bool {
        self.tables.get(table).is_some_and(|table| !table.tries.is_empty())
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
}

fn object_key(key: String) -> Result<ObjectKey> {
    ObjectKey::new(key).map_err(|error| Anomaly::from_code(crate::errors::TRIE_OBJECT_KEY, error.to_string()))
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

    pub(super) fn object(sequence: u64) -> Option<catalog_pb::publication::PhysicalObject> {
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
        let key = |sequence| ObjectKey::new(published_object_key(name(sequence)).unwrap()).unwrap();
        assert_eq!(trie.data_key(), key(1));
        assert_eq!(trie.metadata_key(), key(2));
        let [(recorded, derived)] = trie.derived_files() else { panic!("one derived file") };
        assert_eq!(*recorded, record("entity-history"));
        assert_eq!(derived.key, key(3));
        let expected = Some(ExpectedObject { sha256: [1; 32], length: Some(8) });
        assert_eq!((trie.data_object(), trie.metadata_object(), derived.expected), (expected, expected, expected));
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
        assert_eq!(trie.intrinsic_artefact(descriptor).map(|(record, _)| record), Some(&current));
    }
}

#[cfg(test)]
mod restoring_tests {
    use super::*;

    fn tries(capped: &[bool]) -> Vec<CatalogTrie> {
        capped.iter().zip(1..).map(|(capped, through)| {
            let descriptor = catalog_pb::publication::File {
                data: published_tests::object(through),
                metadata: published_tests::object(through + 100),
                trie_key: Some(TrieKey::l0(Version(through)).unwrap().to_string()),
                ..Default::default()
            };
            CatalogTrie::published(&descriptor).unwrap()
                .with_fork_cap(capped.then_some(ForkCap { at: through, position: 1, system_time: Timestamp(5), valid_time: None }))
        }).collect()
    }

    #[test]
    fn bitemporal_fork_cap_hides_and_clips_parent_events_on_both_axes_while_preserving_erases() {
        use rtdb_value::{id::Iid, position::TxId, time::{EventHeader, EventOp, EventPosition, Interval}};

        let cap = ForkCap { at: 10, position: 5, system_time: Timestamp(100), valid_time: Some(Timestamp(500)) };
        let header = |sys, pos, vt_lo, vt_hi, op| EventHeader {
            position: Some(EventPosition { transaction: TxId(pos), ordinal: 0 }),
            iid: Iid([1; 16]),
            system_from: Timestamp(sys),
            commit_position: 0,
            valid_time: Interval::from_micros(vt_lo, vt_hi).unwrap(),
            op,
        };

        // Inside both axes -> visible and unclipped.
        let past = header(90, 4, 100, 300, EventOp::Put);
        assert!(!cap.hides(&past));
        assert_eq!(cap.clip_header(past).unwrap().valid_time, Interval::from_micros(100, 300).unwrap());

        // Straddling valid_time -> visible, clipped to [100, 501).
        let straddling = header(100, 5, 100, 900, EventOp::Put);
        assert!(!cap.hides(&straddling));
        assert_eq!(cap.clip_header(straddling).unwrap().valid_time, Interval::from_micros(100, 501).unwrap());

        // Strictly past valid_time -> hidden even if system_time is within cap.
        let future_valid = header(50, 2, 501, 800, EventOp::Put);
        assert!(cap.hides(&future_valid));
        assert!(cap.clip_header(future_valid).is_none());

        // Strictly past system_time -> hidden even if valid_time is within cap.
        let future_sys = header(101, 6, 100, 300, EventOp::Put);
        assert!(cap.hides(&future_sys));
        assert!(cap.clip_header(future_sys).is_none());

        // Ancestral erases always pass through both axes unclipped.
        let erase = header(200, 9, 600, 900, EventOp::Erase);
        assert!(!cap.hides(&erase));
        assert_eq!(cap.clip_header(erase).unwrap().valid_time, Interval::from_micros(600, 900).unwrap());
    }

    #[test]
    fn the_restoring_status_counts_each_tables_capped_files_until_a_rewrite_replaces_them() {
        let (docs, other, plain) = (TableRef::new("public", "docs"), TableRef::new("public", "other"), TableRef::new("public", "plain"));
        let view = TrieCatalog::default()
            .with_live_tries(docs.clone(), tries(&[true, true, false])).unwrap()
            .with_live_tries(other.clone(), tries(&[true])).unwrap()
            .with_live_tries(plain.clone(), tries(&[false])).unwrap();
        let restoring = view.restoring_indexes();
        assert_eq!((restoring.table(&docs), restoring.table(&other), restoring.table(&plain), restoring.remaining()), (2, 1, 0, 3));
        assert_eq!(restoring.tables().map(|(table, _)| table.clone()).collect::<Vec<_>>(), [docs.clone(), other.clone()]);
        assert!(view.retaining(|table| *table == docs).fork_capped(), "a view keeps the counts of the tables it retains");

        let view = view.with_live_tries(docs.clone(), tries(&[false, false])).unwrap();
        assert_eq!(view.restoring_indexes().remaining(), 1);
        let view = view.with_live_tries(other, tries(&[false])).unwrap();
        assert!(view.restoring_indexes().is_empty() && !view.fork_capped());
    }
}
