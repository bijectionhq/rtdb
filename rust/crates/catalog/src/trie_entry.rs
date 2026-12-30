use std::sync::Arc;

use rtdb_format::{IidPrefixRange, run_index::RunIndexRef, trie::proto as trie_pb};
use crate::{fork_cap::ForkCap, proto as catalog_pb, trie_catalog_step};
use rtdb_format_keys::{derived::OwnerView, table_keys::TrieKey};
use crate::{PublishedObject, published_object::invalid};
#[cfg(test)]
use crate::TrieCatalog;
#[cfg(test)]
use rtdb_storage_encoding::object::published_object_key;
use rtdb_store::ExpectedObject;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_storage_encoding::{coord::Version, id::Iid};
use rtdb_value::{error::Result, timestamp::Timestamp};
#[cfg(test)]
use rtdb_storage_encoding::id::TableRef;

impl ForkCap {
    /// The valid-time window `[Timestamp::MIN, valid_time]` admitted by this cap, if bitemporally capped.
    pub fn valid_cap_interval(self) -> Option<rtdb_value::time::Interval> {
        let valid_time = self.valid_time?;
        rtdb_value::time::Interval::between(Timestamp::MIN, valid_time).ok()
    }

    /// The valid time this cap leaves an inherited row, or `None` where it hides the row ([`Self::leaves`]).
    #[allow(clippy::expect_used, reason = "`leaves` answers ordered bounds, and an error taken for `None` would hide a row.")]
    fn left_of(self, header: &rtdb_storage_encoding::time::EventHeader) -> Option<rtdb_value::time::Interval> {
        let position = header.position.and_then(|position| u64::try_from(position.transaction.0).ok());
        let erase = header.op == rtdb_storage_encoding::time::EventOp::Erase;
        let valid = header.valid_time;
        let (lower, upper) = self.leaves(erase, header.system_from, position, valid.lower().0, valid.upper().0)?;
        Some(rtdb_value::time::Interval::from_micros(lower, upper).expect("a clipped interval keeps its order"))
    }

    /// Clips an inherited event header against this cap's `(valid_time, system_time)` coordinates, returning `None`
    /// when hidden. Ancestral erases pass through unclipped.
    pub fn clip_header(self, mut header: rtdb_storage_encoding::time::EventHeader) -> Option<rtdb_storage_encoding::time::EventHeader> {
        header.valid_time = self.left_of(&header)?;
        Some(header)
    }

    /// Clips an inherited stored event against this cap's `(valid_time, system_time)` coordinates, returning `None`
    /// when hidden. Ancestral erases pass through unclipped.
    pub fn clip_event(self, mut event: rtdb_format::event::StoredEvent) -> Option<rtdb_format::event::StoredEvent> {
        event.valid_time = self.left_of(&event.header())?;
        Some(event)
    }

    /// Clips an inherited page event against this cap's `(valid_time, system_time)` coordinates, returning `None`
    /// when hidden. Ancestral erases pass through unclipped.
    pub fn clip_page_event(self, mut event: rtdb_format::event::PageEvent) -> Option<rtdb_format::event::PageEvent> {
        event.valid_time = self.left_of(&rtdb_format::event::EncodedEvent::header(&event))?;
        Some(event)
    }

    /// An ancestral erase still applies through a fork or restore.
    pub fn hides(self, header: &rtdb_storage_encoding::time::EventHeader) -> bool { self.left_of(header).is_none() }
}

#[derive(Clone, Debug, PartialEq)]
pub struct CatalogTrie {
    pub key: TrieKey,
    pub data_file_size: i64,
    pub data_format: Option<rtdb_format_keys::DataFormat>,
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
    /// The `iid` prefixes the file's published summary records, `None` when it records none.
    pub iids: Option<IidPrefixRange>,
    /// The erases whose patches this view reads the file through.
    patched_by: crate::PatchedBy,
}

/// The index sections a published file carries beside its rows (wave 46 I1): the position of the last row it holds,
/// and the section of each index of its table, by projection identity and table generation.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TrieSections {
    pub last_written: Option<u64>,
    pub sections: Vec<(([u8; 32], u64), PublishedObject)>,
    failures: Vec<(([u8; 32], u64), SectionFailure)>,
}

/// Why a section of a file could not be built.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SectionFailure {
    pub code: Arc<str>,
    /// The row whose entries cannot be made. Without it the failure can pass, and the section waits.
    pub row: Option<Iid>,
}

impl TrieSections {
    /// The section of `key`'s index and generation.
    pub fn runs<'a>(
        &'a self, key: &rtdb_index::section::SectionKey,
    ) -> impl Iterator<Item = &'a PublishedObject> + use<'a> {
        let key = (key.identity, key.generation);
        self.sections.iter().filter(move |(held, _)| *held == key).map(|(_, object)| object)
    }

    pub fn failure(&self, key: &rtdb_index::section::SectionKey) -> Option<&SectionFailure> {
        self.failures.iter().find(|(held, _)| *held == (key.identity, key.generation)).map(|(_, failure)| failure)
    }

    fn of(descriptor: &catalog_pb::publication::File) -> Result<Self> {
        let mut sections = descriptor.sections.iter().map(Self::parse_section).collect::<Result<Vec<_>>>()?;
        let mut failures = Vec::new();
        for backfill in &descriptor.index_backfills {
            Self::append_backfill(backfill, &mut sections, &mut failures)?;
        }
        let last_written = descriptor.summary.as_ref().and_then(|summary| summary.positions.as_ref()).and_then(|positions| positions.last);
        Ok(Self { last_written, sections, failures })
    }

    fn parse_section(section: &catalog_pb::publication::IndexSection) -> Result<(([u8; 32], u64), PublishedObject)> {
        let identity = section.identity.as_deref()
            .filter(|bytes| trie_catalog_step::section_identity_len_valid(bytes.len()))
            .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
            .ok_or_else(|| invalid("A published index section has no projection identity"))?;
        let generation = section.generation.ok_or_else(|| invalid("A published index section has no generation"))?;
        Ok(((identity, generation), PublishedObject::of(&section.object, "index section")?))
    }

    fn append_backfill(
        backfill: &catalog_pb::publication::IndexBackfill,
        sections: &mut Vec<(([u8; 32], u64), PublishedObject)>,
        failures: &mut Vec<(([u8; 32], u64), SectionFailure)>,
    ) -> Result<()> {
        use catalog_pb::publication::index_backfill::Outcome;
        let key = backfill.key()?;
        match &backfill.outcome {
            Some(Outcome::Runs(runs)) => {
                for run in &runs.objects {
                    sections.push((key, PublishedObject::from_wire(run, "index backfill run")?));
                }
                Ok(())
            }
            Some(Outcome::Failure(failure)) if !failure.error_code().is_empty() => {
                let row = failure.row.as_deref().map(|row| row.try_into().map(Iid)).transpose()
                    .map_err(|_| invalid("A failed index section names no row"))?;
                failures.push((key, SectionFailure { code: Arc::from(failure.error_code()), row }));
                Ok(())
            }
            _ => Err(invalid("A published index backfill has no outcome")),
        }
    }
}

impl crate::PublishedUnitSet {
    /// The exact unit set `descriptor` names, `None` where it names none.
    pub(crate) fn of(descriptor: &catalog_pb::publication::File) -> Result<Option<Self>> {
        match trie_catalog_step::unit_set_fields_valid(descriptor.unit_set.is_some(), descriptor.unit_count) {
            trie_catalog_step::UnitSetVerdict::Present => {
                let Some(object) = &descriptor.unit_set else { return Err(invalid("A unit set requires an object and a positive unit count")); };
                let Some(count) = descriptor.unit_count else { return Err(invalid("A unit set requires an object and a positive unit count")); };
                Ok(Some(Self { object: PublishedObject::from_wire(object, "unit set")?, count }))
            }
            trie_catalog_step::UnitSetVerdict::Absent => Ok(None),
            trie_catalog_step::UnitSetVerdict::Invalid => Err(invalid("A unit set requires an object and a positive unit count")),
        }
    }
}

impl CatalogTrie {
    /// The scan view of a file the bounded catalog holds live, from the descriptor it was published with: its files are
    /// read under the descriptor's object names, and its derived files are its artefacts.
    pub fn published(descriptor: &catalog_pb::publication::File) -> Result<Self> {
        let key: TrieKey = descriptor.trie_key.as_deref().ok_or_else(|| invalid("A published file has no trie key"))?.parse()?;
        let data_file_size = descriptor.data.as_ref().and_then(|object| object.length)
            .ok_or_else(|| invalid("A published file has no data length"))?;
        let data_file_size = trie_catalog_step::data_size_i64(data_file_size)
            .ok_or_else(|| invalid("A published file's data length exceeds the trie size range"))?;
        let metadata_file_size = descriptor.metadata.as_ref().and_then(|object| object.length)
            .and_then(trie_catalog_step::positive_metadata_size);
        let run_index = Self::published_run_index(descriptor, metadata_file_size)?;
        let unit_set = crate::PublishedUnitSet::of(descriptor)?;
        let derived = Self::published_derived(descriptor)?;
        let data = PublishedObject::of(&descriptor.data, "data")?;
        let metadata_file = PublishedObject::of(&descriptor.metadata, "metadata")?;
        let owner_view = owner_view_of(&metadata_file);
        let sections = TrieSections::of(descriptor)?;
        let unit_filter = descriptor.unit_filter.as_deref().map(Arc::from);
        let iids = descriptor.summary.as_ref().map(catalog_pb::publication::Summary::iid_prefixes).transpose()?.flatten();
        let metadata = descriptor.summary.as_ref().and_then(|summary| summary.metadata.clone());
        let data_format = published_data_format(metadata.as_ref())?;
        Ok(Self {
            key, data_file_size, data_format, metadata,
            metadata_file_size, run_index, data, metadata_file, owner_view, derived, sections, unit_filter, unit_set,
            first: None, fork_cap: None, iids, patched_by: crate::PatchedBy::new(),
        })
    }

    fn published_run_index(
        descriptor: &catalog_pb::publication::File,
        metadata_file_size: Option<u64>,
    ) -> Result<Option<RunIndexRef>> {
        let run_index = descriptor.run_index.as_ref().map(RunIndexRef::from);
        if let Some(index) = &run_index {
            let size = metadata_file_size.ok_or_else(|| invalid("A published file with a run index has no metadata length"))?;
            index.validate_length(size)?;
        }
        Ok(run_index)
    }

    fn published_derived(
        descriptor: &catalog_pb::publication::File,
    ) -> Result<Vec<(trie_pb::ArtefactRecord, PublishedObject)>> {
        descriptor.artefacts.iter().map(|file| {
            let record = file.metadata.clone().ok_or_else(|| invalid("A published derived file has no artefact record"))?;
            Ok((record, PublishedObject::of(&file.object, "derived")?))
        }).collect()
    }

    pub(super) fn cold(
        entry: &crate::cold_run::ColdRunEntry,
        fork_cap: Option<ForkCap>,
        data_file_size: i64,
        data_format: Option<rtdb_format_keys::DataFormat>,
        data: PublishedObject,
        metadata_file: PublishedObject,
    ) -> Self {
        Self {
            key: entry.trie_key.clone(),
            data_file_size,
            data_format,
            metadata: None,
            metadata_file_size: entry.meta_byte_len.and_then(trie_catalog_step::positive_metadata_size),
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
            iids: entry.iids,
            patched_by: crate::PatchedBy::new(),
        }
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

    /// This trie as the successor walk opened it, through the patches of the erases `patched_by`.
    pub fn with_patched_by(mut self, patched_by: crate::PatchedBy) -> Self {
        self.patched_by = patched_by;
        self
    }

    /// The erases whose patches this view reads the file through.
    pub fn patched_by(&self) -> &crate::PatchedBy { &self.patched_by }

    /// The index sections this file carries.
    pub fn index_sections(&self) -> &TrieSections { &self.sections }

    /// The sealed object holding this file's exact set of unit fingerprints.
    /// A removal pass treats a file it cannot read a set of as holding any unit its filter hits.
    pub fn unit_set(&self) -> Option<&crate::PublishedUnitSet> { self.unit_set.as_ref() }

    pub(crate) fn unit_filter(&self) -> Option<&[u8]> { self.unit_filter.as_deref() }

    /// [`TrieKey::may_hold_at`] for this file as it is read. A cap hides versions that closed rows of the file, and the date
    /// counts them, so a file under a cap may hold a current version whatever its date.
    pub fn may_hold_at(&self, floor: Timestamp) -> bool {
        trie_catalog_step::may_hold_under_cap(self.fork_cap.is_some(), self.key.may_hold_at(floor))
    }

    /// [`TrieKey::current_until`] for this file as it is read: unknown under a cap.
    pub fn bounding_recency(&self) -> Option<Timestamp> {
        trie_catalog_step::cap_allows_key_bounds(self.fork_cap.is_some()).then(|| self.key.current_until())
    }

    /// The last position whose rows this file holds in the history that reads it. Unknown for a file that a fork or a
    /// restore reads under a cap: its key counts the positions of another history.
    pub fn written_through(&self) -> Option<Version> {
        trie_catalog_step::cap_allows_key_bounds(self.fork_cap.is_some()).then(|| self.key.through())
    }

    /// This trie read under a fork's cap.
    pub fn with_fork_cap(mut self, cap: Option<ForkCap>) -> Self {
        self.fork_cap = cap;
        self
    }

    /// Whether a read of this trie skips `header`: an assertion above the fork's cap, whose erases still reach the fork.
    pub fn hides(&self, header: &rtdb_storage_encoding::time::EventHeader) -> bool { self.fork_cap.is_some_and(|cap| cap.hides(header)) }

    /// Clips `header` under this trie's bitemporal fork cap, returning `None` if hidden.
    pub fn clip_header(&self, header: rtdb_storage_encoding::time::EventHeader) -> Option<rtdb_storage_encoding::time::EventHeader> {
        match self.fork_cap {
            Some(cap) => cap.clip_header(header),
            None => Some(header),
        }
    }

    /// Clips `event` under this trie's bitemporal fork cap, returning `None` if hidden.
    pub fn clip_event(&self, event: rtdb_format::event::StoredEvent) -> Option<rtdb_format::event::StoredEvent> {
        match self.fork_cap {
            Some(cap) => cap.clip_event(event),
            None => Some(event),
        }
    }

    /// Whether the file may hold rows of a position in the nonempty interval `(after, upper]`.
    pub fn covers(&self, after: Version, upper: Version) -> bool {
        trie_catalog_step::trie_covers_interval(after.0, upper.0, self.key.through().0, self.first.map(|v| v.0))
    }

    /// The store key of this trie's data file.
    pub fn data_key(&self) -> ObjectKey { self.data.key.clone() }

    /// The store key of this trie's metadata file.
    pub fn metadata_key(&self) -> ObjectKey { self.metadata_file.key.clone() }

    /// Whether this trie reads the stored file or page view `file`.
    pub fn reads(&self, file: &str) -> bool {
        [&self.data, &self.metadata_file].into_iter().chain(self.derived.iter().map(|(_, object)| object)).any(|object| object.key.as_str() == file)
    }

    /// Each file the descriptor derives from this trie, with its record.
    pub fn derived_files(&self) -> &[(trie_pb::ArtefactRecord, PublishedObject)] { &self.derived }

    /// What the descriptor records of the data file's stored bytes.
    pub fn data_object(&self) -> Option<ExpectedObject> { self.data.expected }

    /// What the descriptor records of the metadata file's stored bytes.
    pub fn metadata_object(&self) -> Option<ExpectedObject> { self.metadata_file.expected }

    /// The intrinsic derived file matching the descriptor by kind and format generation.
    pub fn intrinsic_artefact(&self, descriptor: crate::artefact_kind::KindDescriptor) -> Option<&(trie_pb::ArtefactRecord, PublishedObject)> {
        self.derived.iter().find(|(record, _)| {
            trie_catalog_step::artefact_matches_intrinsic(
                record.kind() == descriptor.id.as_str(),
                record.typed_format_generation() == Some(descriptor.format),
            )
        })
    }

    /// The resolved owner view of this trie in the reading database's catalog.
    pub fn owner_view(&self) -> OwnerView { self.owner_view.clone() }

    /// Whether this trie holds a derived record covering `(kind, origin, format)` over its current resolved view.
    pub fn covers_derived(
        &self,
        kind: rtdb_schema_vocab::index_declaration::KindId,
        origin: rtdb_format_keys::derived::DerivedOrigin,
        format: rtdb_format_keys::derived::FormatGeneration,
    ) -> bool {
        self.derived.iter().any(|(record, _)| {
            let origin_eq = match origin {
                rtdb_format_keys::derived::DerivedOrigin::Intrinsic => {
                    record.definition_ordinal() == rtdb_format_keys::table_keys::BUILT_IN_ARTEFACT_ORDINAL
                }
                rtdb_format_keys::derived::DerivedOrigin::Declared { generation } => {
                    record.definition_version() == generation as i64
                }
            };
            trie_catalog_step::derived_covers_record(
                record.kind() == kind.as_str(),
                record.typed_format_generation() == Some(format),
                record.typed_owner_view() == self.owner_view,
                origin_eq,
            )
        })
    }
}

fn owner_view_of(metadata_file: &PublishedObject) -> OwnerView {
    match &metadata_file.view {
        Some(_) => OwnerView::Patched { metadata_key: metadata_file.key.to_string() },
        None => OwnerView::Stored,
    }
}

fn published_data_format(metadata: Option<&trie_pb::TrieMetadata>) -> Result<Option<rtdb_format_keys::DataFormat>> {
    metadata.and_then(|meta| meta.data_format).map(|tag| {
        use trie_pb::trie_metadata::Encoding;
        match Encoding::try_from(tag) {
            Ok(Encoding::ArrowIpc) => Ok(rtdb_format_keys::DataFormat::ArrowIpc),
            Ok(Encoding::Parquet) => Ok(rtdb_format_keys::DataFormat::Parquet),
            Err(_) => Err(invalid("Unknown published data format")),
        }
    }).transpose()
}

#[cfg(test)]
mod published_tests {
    use rtdb_storage_encoding::object::PhysicalObjectName;
    use rtdb_storage_encoding::object::ObjectName;

    use super::*;

    fn name(sequence: u64) -> ObjectName {
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        PhysicalObjectName { sequence, ..producer }.history_name()
    }

    pub(super) fn object(sequence: u64) -> Option<catalog_pb::publication::PhysicalObject> {
        Some(catalog_pb::publication::PhysicalObject { sealed: None, name: Some(name(sequence).into()), sha256: Some(vec![1; 32]), length: Some(8), version: None })
    }

    fn record(kind: &str) -> trie_pb::ArtefactRecord {
        trie_pb::ArtefactRecord { kind: Some(kind.into()), definition_ordinal: Some(16_390), encoding: Some("history".into()), definition_version: Some(1), scope: Some(trie_pb::ArtefactScope::Trie as i32), ..Default::default() }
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
            scope: Some(trie_pb::ArtefactScope::Trie as i32),
            ..Default::default()
        };
        let stale = trie_pb::ArtefactRecord {
            kind: Some(descriptor.id.to_string()),
            format_generation: Some(descriptor.format.get() + 1),
            scope: Some(trie_pb::ArtefactScope::Trie as i32),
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
        use rtdb_storage_encoding::{id::Iid, position::TxId, time::{EventHeader, EventOp, EventPosition}};
        use rtdb_value::time::Interval;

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
