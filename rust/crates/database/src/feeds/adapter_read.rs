//! Durable sections and row histories pinned for the passive typed engine.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use async_trait::async_trait;
use crate::{
    delivery::{AnswerRead, DeliveryGrant},
    ordered_reads::{IndexSections, OrderedRanges, OrderedSeek},
    read_capture::CapturedHead,
    read_files::{DatabaseFiles, ReadBudget},
    visibility::visibility_at,
};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_tx::typed::{cells, derive::{RoutedDerivation, TypedDerivation, version_of}};
use rtdb_typed::{
    index::{projection::VersionId, router::CommittedRouter, section::SectionKey},
    model::{Defined, TableName, held_table},
    query::{Query, Shape},
    read::{self, AdapterOrigin, AdapterRow, AdapterWork, KeyIndex, SectionSource, Seek, TypedAnswer, unknown_table},
    seek::Index,
};
use rtdb_value::{
    coord::{Cut as Basis, TimedCut as Cut},
    error::{Anomaly, Result},
    id::{EntityId, TableRef, TypedRange},
    index_key::KeyRange,
    labels::{ReaderScope, RowAccess},
    ordered::StructFields,
    time::Interval,
    value::Value,
};
use tokio_util::sync::CancellationToken;

use crate::feeds::{AdapterChanges, AdapterChangesRequest};

/// The answer of each query at one cut, with the census register in force there, and when asked for, the SHA-256 of
/// the stored frame committed at the cut's position (none at position zero, whose anchor is the genesis).
/// `work` is read off the same view as the answers, for each table read.
#[derive(Debug)]
pub struct AdapterRows {
    pub cut: Cut,
    pub incarnation: u64,
    /// One owner can supply complete ordered commit evidence for this cut.
    pub local_sections: bool,
    pub register: rtdb_format::census::CensusRegister,
    pub answers: Vec<TypedAnswer>,
    pub frame_digest: Option<[u8; 32]>,
    pub exact_seal: Option<rtdb_log::writer_seal::WriterSeal>,
    pub work: BTreeMap<TableRef, AdapterWork>,
    /// Holds the read's memory admission through response projection.
    pub memory: Arc<ReadBudget>,
}

/// Answers `queries` at the head, or at the applied position `at` within the history window.
pub async fn read_typed(head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], at: Option<u64>, scope: &ReaderScope) -> Result<AdapterRows> {
    let cut = crate::ordered_reads::adapter_read_cut(head, storage, at).await?;
    let register = match at {
        Some(position) => head.census_register_at(position).clone(),
        None => head.census_register().clone(),
    };
    read_typed_at(head, storage, queries, cut, register, scope).await
}

fn whole() -> Result<TypedRange> {
    TypedRange::between(&EntityId::Binary(Vec::new()), None)
}

/// The binary ids in `[lo, hi)`, an empty `hi` unbounded above.
fn byte_range((lo, hi): KeyRange) -> Result<TypedRange> {
    let end = (!hi.is_empty()).then(|| EntityId::Binary(hi));
    TypedRange::between(&EntityId::Binary(lo), end.as_ref())
}

/// Seeks each of `ranges` of `table` in key order.
async fn seek_ranges(
    captured: &OrderedRanges<'_>, table: &TableRef, ranges: Vec<KeyRange>, admission: &mut ReadBudget,
) -> Result<crate::ordered_reads::OrderedHistories> {
    let ranges = ranges.into_iter().map(byte_range).collect::<Result<Vec<_>>>()?;
    let seeks: Vec<_> = ranges.iter().map(|range| OrderedSeek { range, reverse: false, wanted: None }).collect();
    captured.seek(table, &seeks, admission).await
}

pub(crate) async fn read_typed_at(
    head: &CapturedHead, storage: &DatabaseFiles, queries: &[Query], cut: Cut,
    register: rtdb_format::census::CensusRegister, scope: &ReaderScope,
) -> Result<AdapterRows> {
    let registry = cells::definitions();
    let names: BTreeSet<TableName> = queries.iter().map(|query| query.predicate.table.clone()).collect();
    let visible_table = |name: &TableName| {
        scope.for_table(visibility_at(head, &name.table_ref(), cut.system_time).is_some()) != RowAccess::Hidden
    };
    let mut opened: BTreeSet<TableRef> = names.iter().filter(|name| visible_table(name)).map(TableName::table_ref).collect();
    opened.extend(queries.iter()
        .filter(|query| visible_table(&query.predicate.table)
            && (!query.predicate.families.is_empty() || (query.predicate.every_place()
                && (read::is_section_query(query) || matches!(query.shape, Shape::Rows { .. } | Shape::Count | Shape::Aggregate { .. })))))
        .map(|query| Index::Places.of(&query.predicate.table)));
    opened.insert(registry.clone());
    let captured = OrderedRanges::open(head, storage, cut, &opened).await?;
    let mut admission = storage.read_budget()?;
    let definitions = registered(&captured, &mut admission).await?;
    let mut source = DurableSections {
        head, storage, cut, scope, range: captured, units: None,
        derivation: TypedDerivation { definitions: definitions.clone() },
    };
    let result = read::answer(
        &mut source, &mut admission, &definitions, queries, cut, scope,
        head.erasure_fingerprint(), head.incarnation_at(head.cut().basis.position()),
    ).await?;
    Ok(AdapterRows {
        cut, incarnation: head.incarnation_at(cut.basis.position()), local_sections: head.shard_placement().is_absent(),
        register, answers: result.answers, frame_digest: None, exact_seal: None, work: result.work,
        memory: Arc::new(admission),
    })
}

struct DurableSections<'a> {
    head: &'a CapturedHead,
    storage: &'a DatabaseFiles,
    cut: Cut,
    scope: &'a ReaderScope,
    range: OrderedRanges<'a>,
    units: Option<OrderedRanges<'a>>,
    derivation: TypedDerivation,
}

impl SectionSource for DurableSections<'_> {
    type Budget = ReadBudget;
    type Sections = IndexSections;

    fn text_statistics(
        &self, key: &SectionKey, place: &[u8], terms: &[&[u8]], access: rtdb_value::labels::RowAccess<'_>, limit: usize,
    ) -> std::result::Result<Option<rtdb_typed::text::epochs::PublishedStatistics>, rtdb_typed::text::epochs::PartitionLimit> {
        self.range.text_statistics(key, place, terms, access, limit)
    }

    fn kept_erased_count(&self, key: &SectionKey, place: &[u8], valid_until: rtdb_value::timestamp::Timestamp) -> Result<u64> {
        self.range.kept_erased_count(key, place, valid_until)
    }

    fn kept_erased_places<'a>(&'a self, key: &'a SectionKey) -> impl Iterator<Item = &'a [u8]> {
        self.range.kept_erased_places(key)
    }

    fn generation(&self, table: &TableRef) -> u64 { self.range.generation(table) }

    fn visibility_column(&self, table: &TableRef) -> Option<&str> {
        visibility_at(self.head, table, self.cut.system_time).map(|visibility| visibility.column.as_str())
    }

    async fn prepare_units(&mut self, tables: &BTreeSet<TableRef>) -> Result<()> {
        self.units = if tables.is_empty() { None }
            else { Some(OrderedRanges::open(self.head, self.storage, self.cut, tables).await?) };
        Ok(())
    }

    async fn keys(&self, index: KeyIndex, table: &TableName, ranges: Vec<KeyRange>, budget: &mut ReadBudget)
        -> Result<Seek<Vec<u8>>>
    {
        let captured = match index {
            KeyIndex::Places => &self.range,
            KeyIndex::Units => self.units.as_ref().expect("the typed reader opens the unit indexes it seeks"),
        };
        let table = index.table(table);
        let found = seek_ranges(captured, &table, ranges, budget).await?;
        let entries = found.entries.into_iter().flatten()
            .filter(|(_, history)| index == KeyIndex::Places || captured.visible(&table, history).is_some())
            .filter_map(|(id, _)| match id { EntityId::Binary(bytes) => Some(bytes), _ => None })
            .collect();
        Ok(Seek { entries, pages: found.pages, versions: found.versions })
    }

    async fn rows(&self, def: &Defined, ranges: Vec<KeyRange>, budget: &mut ReadBudget)
        -> Result<Seek<Vec<(VersionId, AdapterRow)>>>
    {
        let table = def.def.table.table_ref();
        let found = seek_ranges(&self.range, &table, ranges, budget).await?;
        let visibility = visibility_at(self.head, &table, self.cut.system_time);
        let access = self.scope.for_table(visibility.is_some());
        let visible = |cells: &StructFields<Value>| access.admits(visibility.and_then(|column| column.label(cells)));
        let mut entries = Vec::with_capacity(found.entries.len());
        for group in found.entries {
            let mut rows = Vec::new();
            for (id, events) in group {
                rows.extend(row_versions(&self.range, self.cut, def, &id, &events, visible).await?);
            }
            entries.push(rows);
        }
        Ok(Seek { entries, pages: found.pages, versions: found.versions })
    }

    async fn sections(&self, key: &SectionKey, range: &KeyRange, routers: &[CommittedRouter], budget: &mut ReadBudget)
        -> Result<IndexSections>
    {
        if routers.is_empty() {
            self.range.index_sections(key, range, &self.derivation, budget).await
        } else {
            let definitions = self.derivation.definitions.iter().filter(|(name, _)| name.table_ref() == key.table)
                .map(|(name, def)| (name.clone(), def.clone())).collect();
            let derivation = RoutedDerivation { base: TypedDerivation { definitions }, routers: routers.to_vec() };
            self.range.index_sections(key, range, &derivation, budget).await
        }
    }

    async fn routers(&self, budget: &mut ReadBudget) -> Result<Vec<CommittedRouter>> {
        self.range.vector_routers(budget).await
    }
}

/// The typed version slices this captured cut sees, before any query-specific filter or projection.
async fn row_versions(
    captured: &OrderedRanges<'_>, cut: Cut, defined: &Defined, id: &EntityId, events: &[StoredEvent],
    visible: impl Fn(&StructFields<Value>) -> bool,
) -> Result<Vec<(VersionId, AdapterRow)>> {
    let EntityId::Binary(id) = id else { return Err(not_typed(&defined.def.table)) };
    let table = defined.def.table.table_ref();
    let own = cut.basis.database_id();
    let mut covered = Vec::new();
    let mut rows = Vec::new();
    for event in captured.history(&table, events) {
        let stored = match &event.operation {
            StoredOperation::Put(stored) => Some(stored),
            StoredOperation::Delete | StoredOperation::Redacted => None,
            StoredOperation::Erase => break,
        };
        let (lo, hi) = (event.valid_time.lower().0, event.valid_time.upper().0);
        let shown = rtdb_typed::derive::uncovered(&covered, lo, hi);
        if let Some(stored) = stored && !shown.is_empty() && visible(stored) {
            let origin = match written(stored) {
                Some(basis) => AdapterOrigin::Committed { database: (basis.database_id() != own).then_some(basis.database_id()), position: basis.position() },
                None => AdapterOrigin::Committed { database: None, position: captured.written_at(event.system_from).await? },
            };
            for (from, to) in shown {
                let row = cells::row(defined, id, Interval::from_micros(from, to)?, stored)?;
                if row.live_at(cut.system_time.0) {
                    rows.push((version_of(&event), (row, origin)));
                }
            }
        }
        rtdb_typed::derive::cover(&mut covered, lo, hi);
    }
    Ok(rows)
}

/// The typed tables defined at the captured cut, with the built-in `sys.held`.
async fn registered(captured: &OrderedRanges<'_>, admission: &mut ReadBudget) -> Result<BTreeMap<TableName, Defined>> {
    let registry = cells::definitions();
    let all = whole()?;
    let mut definitions = BTreeMap::from([(held_table().table, Defined::fresh(held_table()))]);
    let seek = captured.seek(&registry, &[OrderedSeek { range: &all, reverse: false, wanted: None }], admission).await?;
    for (_, events) in seek.entries.into_iter().next().unwrap_or_default() {
        let Some(version) = captured.visible(&registry, &events) else { continue };
        let StoredOperation::Put(stored) = &version.operation else { continue };
        let defined = cells::decode_definition(stored)?;
        definitions.insert(defined.def.table.clone(), defined);
    }
    Ok(definitions)
}

/// The defined `table` at the head, under which the typed change feed reads its rows.
pub async fn read_definition(head: &CapturedHead, storage: &DatabaseFiles, table: &TableName) -> Result<Defined> {
    let cut = crate::ordered_reads::adapter_read_cut(head, storage, None).await?;
    let captured = OrderedRanges::open(head, storage, cut, &BTreeSet::from([cells::definitions()])).await?;
    let mut admission = storage.read_budget()?;
    registered(&captured, &mut admission).await?.remove(table).ok_or_else(|| unknown_table(table))
}

/// The basis a version's batch stamped it with: the database and position that wrote it.
pub(super) fn written(cells: &rtdb_value::ordered::StructFields<Value>) -> Option<Basis> {
    match cells.get(rtdb_format::SystemColumn::WrittenBasis.name())? {
        Value::Binary(bytes) => Basis::from_bytes(bytes).ok(),
        _ => None,
    }
}

fn not_typed(table: &TableName) -> Anomaly {
    Anomaly::from_code(crate::errors::NOT_A_TYPED_TABLE, format!("The table {table} holds a row whose id is not binary"))
}

/// Evidence requested with a typed read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdapterReadEvidence {
    None,
    Digest,
    Exact,
}

/// The session's custody grant for handing one adapter response frame to the transport.
pub struct AdapterReadGrant(crate::delivery::DeliveryGrant);

impl AdapterReadGrant {
    pub fn is_bounded(&self) -> bool {
        self.0.is_bounded()
    }

    pub fn transport(&self) -> &crate::delivery::DeliveryGrant {
        &self.0
    }

    pub fn into_transport(self) -> crate::delivery::DeliveryGrant {
        self.0
    }
}

impl From<DeliveryGrant> for AdapterReadGrant {
    fn from(delivery: DeliveryGrant) -> Self {
        Self(delivery)
    }
}

/// Acquires custody for one frame from the retained view that admitted the read.
#[async_trait]
pub trait AdapterReadDelivery: Send + Sync {
    async fn grant(&self, cancellation: &CancellationToken) -> Result<AdapterReadGrant>;
}

#[async_trait]
impl AdapterReadDelivery for AnswerRead {
    async fn grant(&self, _: &CancellationToken) -> Result<AdapterReadGrant> {
        self.grant().await.map(AdapterReadGrant::from)
    }
}
