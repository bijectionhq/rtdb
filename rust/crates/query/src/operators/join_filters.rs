#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_filters_step;
use join_filters_step::{FilterPlan, PageProbe};

use std::{collections::BTreeSet, sync::Arc};
use arrow_array::{Decimal32Array, Decimal64Array, Decimal128Array, Decimal256Array};
use rtdb_columnar::ArrowCell;
use rtdb_budget::{memory::{MemoryBudget, MemoryReservation}, paid::PaidHashSet};
use rtdb_format::{SelectionWalk, bloom::BloomFilter, selection_meets};
use rtdb_storage_encoding::ordered::StructFields;
use rtdb_plan::{ColumnId, Expr, Field, Relation, Schema, pushdown::{FilterCarry, join_key_bound, probe_scan, visit_join_keys}};
use rtdb_columnar::EntityIdRef;
use rtdb_storage_encoding::id::{Iid, StatsSeed, TableIids};
use {rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value}, rtdb_value::error::Result};
use {rtdb_columnar::{Column, ColumnBatch}, super::{keys::{BloomKey, direct_bloom_hashes}}, super::invalid};
use rtdb_columnar::nonnull;
use {rtdb_columnar::BatchWork, super::ScalarKey};

struct IidEntries {
    values: BTreeSet<Iid>,
    limit: usize,
    reservation: Option<Arc<MemoryReservation>>,
}

struct ExactIids {
    /// In ascending order, as the set of [`IidEntries`] gives them.
    values: Box<[Iid]>,
    _reservation: Option<Arc<MemoryReservation>>,
}

impl IidEntries {
    const MAX_CANDIDATES: usize = 1024;

    fn new(limit: usize) -> Self {
        Self { values: BTreeSet::new(), limit, reservation: None }
    }

    fn insert(&mut self, iid: Iid, memory: &Arc<MemoryBudget>) -> Result<bool> {
        if self.values.contains(&iid) { return Ok(true); }
        let len = self.values.len();
        if join_filters_step::candidate_full(len, self.limit) { return Ok(false); }
        if join_filters_step::grow_entries(len, len.is_power_of_two()) {
            let bytes = join_filters_step::candidate_capacity(len, self.limit) * (256 + size_of::<Iid>());
            if let Some(reservation) = &mut self.reservation {
                super::sole(reservation)?.cover(bytes)?;
            } else {
                self.reservation = Some(memory.reserve(bytes)?);
            }
        }
        self.values.insert(iid);
        Ok(true)
    }

    fn finish(self) -> Result<ExactIids> {
        let Self { values, mut reservation, .. } = self;
        let values: Box<[Iid]> = values.into_iter().collect();
        if let Some(reservation) = &mut reservation {
            super::sole(reservation)?.settle_to(std::mem::size_of_val(values.as_ref()))?;
        }
        Ok(ExactIids { values, _reservation: reservation })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EntityIdDomain { Integer, String, Keyword, Uuid }

impl EntityIdDomain {
    fn of_type(data_type: &LogicalType) -> Option<Self> {
        match data_type {
            LogicalType::Maybe(inner) => Self::of_type(inner),
            LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64) => Some(Self::Integer),
            LogicalType::Scalar(ScalarType::Utf8) => Some(Self::String),
            LogicalType::Scalar(ScalarType::Keyword) => Some(Self::Keyword),
            LogicalType::Scalar(ScalarType::Uuid) => Some(Self::Uuid),
            _ => None,
        }
    }

    fn contains(self, value: &Value) -> bool {
        matches!((self, value),
            (Self::Integer, Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_))
            | (Self::String, Value::Utf8(_))
            | (Self::Keyword, Value::Keyword(_))
            | (Self::Uuid, Value::Uuid(_)))
    }
}

/// Entity candidates hold the iids of their build values under the probe scan's table, bound when the builder is made.
enum IidCandidates<Entries> {
    Raw(Entries),
    Entity(EntityIdDomain, TableIids, Entries),
    UnresolvedEntity,
    LimitExceeded(usize),
}

impl IidCandidates<IidEntries> {
    fn for_probe(field: &Field, limit: usize, probe_iids: Option<&TableIids>) -> Option<Self> {
        match field.name.as_str() {
            "_iid" => Some(Self::Raw(IidEntries::new(limit))),
            "_id" => Some(match (EntityIdDomain::of_type(&field.data_type), probe_iids) {
                (Some(domain), Some(iids)) => Self::Entity(domain, iids.clone(), IidEntries::new(limit)),
                _ => Self::UnresolvedEntity,
            }),
            _ => None,
        }
    }

    fn insert(&mut self, value: &Value, scope: &rtdb_budget::allocation::AllocationScope, memory: &Arc<MemoryBudget>) -> Result<bool> {
        let (iid, entries) = match self {
            Self::LimitExceeded(_) => return Ok(true),
            Self::Raw(entries) => {
                let Value::FixedSizeBinary(bytes) = value else { return Ok(false); };
                let Ok(bytes) = bytes.as_slice().try_into() else { return Ok(false); };
                (Iid(bytes), entries)
            }
            Self::Entity(domain, iids, entries) if domain.contains(value) => {
                scope.reserve(join_filters_step::entity_bytes(value.retained_bytes()?).ok_or_else(size_error)?)?;
                (iids.of(&value.entity_id()?), entries)
            }
            _ => return Ok(false),
        };
        if !entries.insert(iid, memory)? {
            *self = Self::LimitExceeded(entries.limit + 1);
        }
        Ok(true)
    }

    fn scalar_entry(&mut self, key: ScalarKey<'_>) -> Option<(Iid, &mut IidEntries)> {
        Some(match (self, key) {
            (Self::Entity(EntityIdDomain::Integer, iids, entries), ScalarKey::Signed(value)) => (EntityIdRef::Integer(value).iid_in(iids), entries),
            (Self::Entity(EntityIdDomain::String, iids, entries), ScalarKey::Text(value)) => (EntityIdRef::String(value).iid_in(iids), entries),
            (Self::Entity(EntityIdDomain::Keyword, iids, entries), ScalarKey::Keyword(value)) => (EntityIdRef::Keyword(value).iid_in(iids), entries),
            (Self::Entity(EntityIdDomain::Uuid, iids, entries), ScalarKey::Uuid(value)) => (EntityIdRef::Uuid(*value).iid_in(iids), entries),
            (Self::Raw(entries), ScalarKey::FixedBytes(value)) => (Iid(value.try_into().ok()?), entries),
            _ => return None,
        })
    }

    fn insert_scalar(&mut self, key: ScalarKey<'_>, memory: &Arc<MemoryBudget>) -> Result<bool> {
        if matches!(self, Self::LimitExceeded(_)) { return Ok(true); }
        let Some((iid, entries)) = self.scalar_entry(key) else { return Ok(false); };
        if !entries.insert(iid, memory)? {
            *self = Self::LimitExceeded(entries.limit + 1);
        }
        Ok(true)
    }

    fn finish(self) -> Result<IidCandidates<ExactIids>> {
        Ok(match self {
            Self::Raw(entries) => IidCandidates::Raw(entries.finish()?),
            Self::Entity(domain, iids, entries) => IidCandidates::Entity(domain, iids, entries.finish()?),
            Self::UnresolvedEntity => IidCandidates::UnresolvedEntity,
            Self::LimitExceeded(lower_bound) => IidCandidates::LimitExceeded(lower_bound),
        })
    }
}

impl IidCandidates<ExactIids> {
    fn entries_for(&self, field: &Field, canonical_entity_iids: bool) -> Option<&[Iid]> {
        match self {
            Self::Raw(entries) if field.name == "_iid" => Some(&entries.values),
            Self::Entity(domain, _, entries) if field.name == "_id"
                && join_filters_step::entity_eligible(canonical_entity_iids, entries.values.len())
                && EntityIdDomain::of_type(&field.data_type) == Some(*domain) => Some(&entries.values),
            _ => None,
        }
    }

    fn count_for(&self, field: &Field, canonical_entity_iids: bool) -> Option<usize> {
        if join_filters_step::unresolved_empty(matches!(self, Self::UnresolvedEntity), field.name == "_id") {
            Some(0)
        } else {
            self.entries_for(field, canonical_entity_iids).map(<[Iid]>::len)
        }
    }

    fn distinct_keys(&self) -> (usize, bool) {
        match self {
            Self::Raw(entries) | Self::Entity(_, _, entries) => (entries.values.len(), true),
            Self::UnresolvedEntity => (0, true),
            Self::LimitExceeded(lower_bound) => (*lower_bound, false),
        }
    }
}

/// A build side's keys as a probe-side meta-file bloom written under `seed` holds them: only a page of that lineage can
/// be tested against it.
struct SeededBloom { seed: StatsSeed, filter: BloomFilter }

struct ColumnFilter<Entries = ExactIids> {
    bloom: Option<SeededBloom>,
    iids: Option<IidCandidates<Entries>>,
    _reservation: Arc<MemoryReservation>,
}

pub struct Pushdowns {
    columns: Vec<(ColumnId, Arc<ColumnFilter>)>,
    _reservation: Arc<MemoryReservation>,
}

pub struct JoinIidEvidence {
    pub build_distinct: u64,
    pub complete: bool,
    pub admitted: u64,
}

impl Pushdowns {
    pub fn merge(inherited: Option<&Arc<Self>>, own: Option<Arc<Self>>, memory: &Arc<MemoryBudget>) -> Result<Option<Arc<Self>>> {
        let Some(own) = own else { return Ok(inherited.cloned()); };
        let Some(inherited) = inherited else { return Ok(Some(own)); };
        let reservation = memory.reserve(map_bound(inherited.columns.len().checked_add(own.columns.len()).ok_or_else(size_error)?)?)?;
        let mut columns = inherited.columns.clone();
        for (id, filter) in &own.columns {
            Self::put_column(&mut columns, *id, Arc::clone(filter));
        }
        Ok(Some(Arc::new(Self { columns, _reservation: reservation })))
    }
    fn put_column(columns: &mut Vec<(ColumnId, Arc<ColumnFilter>)>, id: ColumnId, filter: Arc<ColumnFilter>) {
        if let Some(existing) = columns.iter_mut().find(|(key, _)| *key == id) { existing.1 = filter; }
        else { columns.push((id, filter)); }
    }

    /// The filters that an operator passes to one of its inputs, whose columns are `input`'s.
    pub fn carried(self: &Arc<Self>, carry: &FilterCarry<'_>, input: &Schema, memory: &Arc<MemoryBudget>) -> Result<Option<Arc<Self>>> {
        if self.columns.iter().all(|(id, _)| carry.column(*id, input) == Some(*id)) { return Ok(Some(Arc::clone(self))); }
        let reservation = memory.reserve(map_bound(self.columns.len())?)?;
        let mut columns: Vec<(ColumnId, Arc<ColumnFilter>)> = Vec::with_capacity(self.columns.len());
        for (id, filter) in &self.columns {
            let Some(id) = carry.column(*id, input) else { continue; };
            Self::put_column(&mut columns, id, Arc::clone(filter));
        }
        if columns.is_empty() { return Ok(None); }
        Ok(Some(Arc::new(Self { columns, _reservation: reservation })))
    }
    pub fn needs_entity_iid_proof(&self, schema: &[Field]) -> bool {
        if self.iid_filter(schema, false).is_some() { return false; }
        let Some(field) = schema.iter().find(|field| field.name == "_id") else { return false; };
        self.columns.iter().find(|(id, _)| *id == field.id)
            .and_then(|(_, filter)| filter.iids.as_ref())
            .and_then(|iids| iids.entries_for(field, true))
            .is_some_and(|entries| !entries.is_empty())
    }
    #[cfg(test)]
    pub fn iid_matches(&self, schema: &[Field], iid: Iid, canonical_entity_iids: bool) -> bool {
        self.iid_candidates(schema, canonical_entity_iids).is_none_or(|iids| selection_meets(iids, &iid, &iid))
    }
    pub fn path_matches(&self, schema: &[Field], lower: Iid, upper: Iid, canonical_entity_iids: bool) -> bool {
        self.iid_candidates(schema, canonical_entity_iids).is_none_or(|iids| selection_meets(iids, &lower, &upper))
    }
    /// The candidates beside a task's rows, whose IIDs start at `lower` and never descend.
    pub fn sorted_iid_probe(&self, schema: &[Field], canonical_entity_iids: bool, lower: Iid) -> Option<SelectionWalk<'_>> {
        self.iid_candidates(schema, canonical_entity_iids).map(|iids| SelectionWalk::from(iids, &lower))
    }
    pub(crate) fn iid_candidates(&self, schema: &[Field], canonical_entity_iids: bool) -> Option<&[Iid]> {
        self.iid_filter(schema, canonical_entity_iids).filter(|iids| !iids.is_empty())
    }
    fn iid_filter(&self, schema: &[Field], canonical_entity_iids: bool) -> Option<&[Iid]> {
        ["_iid", "_id"].into_iter().find_map(|name| {
            let field = schema.iter().find(|field| field.name == name)?;
            self.columns.iter().find(|(id, _)| *id == field.id)?.1.iids.as_ref()?.entries_for(field, canonical_entity_iids)
        })
    }
    fn add_evidence(evidence: &mut JoinIidEvidence, filter: &ColumnFilter) {
        let (count, complete) = filter.iids.as_ref().map_or((0, false), IidCandidates::distinct_keys);
        evidence.build_distinct = join_filters_step::distinct_total(evidence.build_distinct, count as u64);
        evidence.complete = join_filters_step::complete_evidence(evidence.complete, complete);
    }

    fn evidence_filter(&self, field: &Field) -> Option<&ColumnFilter> {
        self.columns.iter().find(|(id, _)| *id == field.id).map(|(_, filter)| filter.as_ref())
    }

    pub fn iid_evidence(&self, schema: &[Field], canonical_entity_iids: bool, fixed_iids: bool) -> Option<JoinIidEvidence> {
        let mut evidence = None;
        for field in schema.iter().filter(|field| matches!(field.name.as_str(), "_iid" | "_id")) {
            let Some(filter) = self.evidence_filter(field) else { continue; };
            let evidence = evidence.get_or_insert(JoinIidEvidence { build_distinct: 0, complete: true, admitted: 0 });
            Self::add_evidence(evidence, filter);
        }
        if !fixed_iids && let Some(evidence) = &mut evidence {
            evidence.admitted = self.iid_candidates(schema, canonical_entity_iids).map_or(0, |iids| iids.len() as u64);
        }
        evidence
    }
    fn page_bloom(&self, field: &Field, seed: StatsSeed) -> Option<&SeededBloom> {
        let bloom = self.evidence_filter(field)?.bloom.as_ref()?;
        let resolve = rtdb_schema_vocab::SystemColumn::from_name(&field.name)
            .is_some_and(rtdb_schema_vocab::SystemColumn::requires_resolution);
        join_filters_step::page_eligible(bloom.seed == seed, resolve).then_some(bloom)
    }

    /// `seed` is the stats seed of the database the page belongs to.
    pub fn page_matches(&self, schema: &[Field], columns: &rtdb_format::metadata::LeafStatistics<'_>, seed: StatsSeed, memory: &Arc<MemoryBudget>) -> Result<bool> {
        let Some(schema) = join_filters_step::summarized_fields(columns.is_empty(), schema) else { return Ok(true); };
        for field in schema {
            let Some(bloom) = self.page_bloom(field, seed) else { continue; };
            let column = columns.root_column(&field.name).map(|column| (column.holds_only("bytes"), column.bloom()));
            let bytes = match join_filters_step::page_probe(column) {
                PageProbe::Absent => return Ok(false),
                PageProbe::Unconstrained => continue,
                PageProbe::Compare(bytes) => bytes,
            };
            let _reservation = memory.reserve(join_filters_step::decode_bytes(bytes.len()).ok_or_else(size_error)?)?;
            if !bloom.filter.intersects(&BloomFilter::from_bytes(bytes)?) { return Ok(false); }
        }
        Ok(true)
    }
    pub fn description_bound(&self, schema: &[Field]) -> Result<usize> {
        schema.iter().filter(|field| self.columns.iter().any(|(id, _)| *id == field.id)).try_fold(256usize, |bytes, field| {
            bytes.checked_add(join_filters_step::description_bytes(field.name.len()).ok_or_else(size_error)?).ok_or_else(size_error)
        })
    }
    pub fn describe(&self, schema: &[Field], canonical_entity_iids: bool) -> Result<Value> {
        let mut columns = Vec::new();
        for field in schema {
            let Some((_, filter)) = self.columns.iter().find(|(id, _)| *id == field.id) else { continue; };
            let bloom_filter = filter.bloom.as_ref().map_or(Value::Null, |bloom| {
                Value::Struct(StructFields::from([("cardinality".into(), Value::I64(bloom.filter.cardinality() as i64))]))
            });
            let iids = filter.iids.as_ref().and_then(|iids| iids.count_for(field, canonical_entity_iids)).map_or(Value::Null, |count| {
                Value::Struct(StructFields::from([("count".into(), Value::I64(count as i64))]))
            });
            columns.push(Value::Struct(StructFields::from([
                ("column".into(), Value::Utf8(field.name.clone())),
                ("bloom_filter".into(), bloom_filter),
                ("iids".into(), iids),
            ])));
        }
        if columns.is_empty() { Ok(Value::Null) } else { Ok(Value::list(columns)) }
    }
}

/// A build key's filters while the build side is read; its Bloom positions are buffered and added in bulk.
struct Key { expression: Expr, probe: ColumnId, filter: ColumnFilter<IidEntries>, pending: Pending, recorded: RecordedIntegers }

/// Integer build keys already added with these Bloom hashes, so a repeated key is not hashed into the filter again.
#[derive(Default)]
struct RecordedIntegers(Option<PaidHashSet<(i64, i32, i32)>>);

impl RecordedIntegers {
    /// What the first claim pays for, so that a build of a few keys asks the budget once.
    const FIRST: usize = 512;

    /// Whether this is the first time the key is recorded.
    fn record(&mut self, key: (i64, i32, i32), memory: &Arc<MemoryBudget>) -> Result<bool> {
        self.0.get_or_insert_with(|| PaidHashSet::new(memory, Self::FIRST)).insert(key)
    }
}
const PENDING_POSITIONS: usize = 16 * 1024;
const DENSE_WORDS: usize = (1usize << rtdb_format::bloom::BLOOM_BITS) / 64;
enum Pending { Sorted(Vec<u32>), Dense(Vec<u64>) }
impl Key {
    fn needs_rows(&self) -> bool {
        join_filters_step::reads_rows(
            self.filter.bloom.is_some(), self.filter.iids.is_some(),
            matches!(self.filter.iids, Some(IidCandidates::LimitExceeded(_))),
        )
    }

    #[allow(clippy::indexing_slicing, reason = "The dense words hold a bit for each Bloom position.")]
    fn add(&mut self, positions: [u32; rtdb_format::bloom::BLOOM_K as usize]) {
        match &mut self.pending {
            Pending::Sorted(pending) => {
                pending.extend(positions);
                if join_filters_step::flush_needed(pending.len(), rtdb_format::bloom::BLOOM_K as usize, PENDING_POSITIONS) { self.flush(); }
            }
            Pending::Dense(words) => for position in positions { words[position as usize / 64] |= 1 << (position % 64); },
        }
    }
    fn flush(&mut self) {
        let Some(bloom) = &mut self.filter.bloom else { return };
        match &mut self.pending {
            Pending::Sorted(pending) => bloom.filter.insert_positions(pending),
            Pending::Dense(words) => {
                bloom.filter.insert_sorted_positions(words.iter().enumerate().flat_map(|(index, word)| {
                    let mut bits = *word;
                    std::iter::from_fn(move || (bits != 0).then(|| { let bit = bits.trailing_zeros(); bits &= bits - 1; index as u32 * 64 + bit }))
                }));
                words.iter_mut().for_each(|word| *word = 0);
            }
        }
    }
}
pub trait JoinProbe: BatchWork {
    fn table_rows(&self, table: &rtdb_plan::QualifiedTable) -> Option<u64>;
    fn table_iids(&self, table: &rtdb_plan::QualifiedTable) -> Option<TableIids>;
    /// Only persisted pages use Blooms. An unidentified probe may still reach such a page.
    fn page_seed(&self, table: Option<&rtdb_plan::QualifiedTable>) -> Option<StatsSeed>;
}

fn pushdown_bound(condition: Option<&Expr>) -> Result<usize> {
    let count = condition.map_or(0, join_key_bound);
    map_bound(count)?.checked_add(condition.map(rtdb_plan::expression_allocation_bound).transpose()?.unwrap_or(0)).ok_or_else(size_error)
}

fn reserve_filter(
    plan: FilterPlan<StatsSeed>, memory: &Arc<MemoryBudget>,
) -> Result<(Option<StatsSeed>, Arc<MemoryReservation>, Pending)> {
    Ok(match plan {
        FilterPlan::Iids(bytes) => (None, memory.reserve(bytes)?, Pending::Sorted(Vec::new())),
        FilterPlan::Sorted(seed, bytes) => {
            (Some(seed), memory.reserve(bytes)?, Pending::Sorted(Vec::with_capacity(PENDING_POSITIONS)))
        }
        FilterPlan::Dense(seed, bytes) => {
            (Some(seed), memory.reserve(bytes)?, Pending::Dense(vec![0; DENSE_WORDS]))
        }
    })
}

pub struct PushdownBuilder { keys: Vec<Key>, _reservation: Arc<MemoryReservation> }
impl PushdownBuilder {
    pub fn new(condition: Option<&Expr>, build: &Schema, probe: &Schema, probe_relation: &Relation, rows: i64, blooms: bool, context: &dyn JoinProbe) -> Result<Self> {
        let bound = pushdown_bound(condition)?;
        let reservation = context.memory().reserve(bound)?;
        let mut keys = Vec::new();
        if let Some(condition) = condition {
            let scan = probe_scan(probe_relation);
            let iid_limit = iid_candidate_limit(scan.and_then(|scan| context.table_rows(&scan.table.name)));
            let probe_iids = scan.and_then(|scan| context.table_iids(&scan.table.name));
            let blooms = join_filters_step::probe_seed_step(blooms, || context.page_seed(scan.map(|scan| &scan.table.name)));
            let holds_uri = |data_type: &LogicalType| data_type.any_scalar_leg(|leg| matches!(leg, ScalarType::Uri));
            visit_join_keys(condition, build, probe, |expression, field| {
                let blooms = blooms.filter(|_| rtdb_query_scan::can_hold_page_bloom(&field.data_type)
                    && join_filters_step::bloom_compatible(holds_uri(&expression.data_type()), holds_uri(&field.data_type)));
                let iids = IidCandidates::for_probe(field, iid_limit, probe_iids.as_ref());
                let plan = join_filters_step::filter_plan(
                    blooms, iids.is_some(), rows, PENDING_POSITIONS * size_of::<u32>(), DENSE_WORDS * size_of::<u64>(),
                );
                let Some(plan) = plan else { return Ok(false) };
                let (seed, reservation, pending) = reserve_filter(plan, context.memory())?;
                let bloom = seed.map(|seed| SeededBloom { seed, filter: BloomFilter::default() });
                let filter = ColumnFilter { bloom, iids, _reservation: reservation };
                keys.push(Key { expression: expression.clone(), probe: field.id, filter, pending, recorded: RecordedIntegers::default() });
                Ok(true)
            })?;
        }
        Ok(Self { keys, _reservation: reservation })
    }
    fn add_direct(key: &mut Key, direct: BloomKey<'_>, seed: StatsSeed, memory: &Arc<MemoryBudget>) -> Result<()> {
        let BloomKey { hashes: (xxhash, murmur3), scalar, retain_iid_limit } = direct;
        if let Some(ScalarKey::Signed(value)) = scalar && !key.recorded.record((value, xxhash, murmur3), memory)? { return Ok(()); }
        key.add(rtdb_format::bloom::hashes(xxhash, murmur3));
        let other_zero = match scalar {
            Some(ScalarKey::Signed(0)) => Some(-0.0),
            Some(ScalarKey::Float(value)) if value == 0.0 => Some(-value),
            _ => None,
        };
        if let Some(zero) = other_zero {
            let (xxhash, murmur3) = ScalarKey::Float(zero).bloom_hashes(seed);
            key.add(rtdb_format::bloom::hashes(xxhash, murmur3));
        }
        Self::retain_candidates(key, scalar, retain_iid_limit, memory)
    }

    fn retain_candidates(key: &mut Key, scalar: Option<ScalarKey<'_>>, retain_iid_limit: bool, memory: &Arc<MemoryBudget>) -> Result<()> {
        if let Some(iids) = &mut key.filter.iids {
            let supported = match scalar {
                Some(ScalarKey::Null) => true,
                Some(scalar) => iids.insert_scalar(scalar, memory)?,
                None => join_filters_step::keep_lower_bound(retain_iid_limit, matches!(iids, IidCandidates::LimitExceeded(_))),
            };
            if !supported { key.filter.iids = None; }
        }
        Ok(())
    }

    fn add_indirect(key: &mut Key, column: &Column, row: usize, seed: Option<StatsSeed>, memory: &Arc<MemoryBudget>) -> Result<()> {
        let scope = rtdb_budget::allocation::AllocationScope::new(memory)?;
        if let Some(seed) = seed && let Some((xxhash, murmur3)) = decimal_bloom_hashes(column, row, seed, &scope)? {
            key.add(rtdb_format::bloom::hashes(xxhash, murmur3));
            key.filter.iids = key.filter.iids.take().filter(|iids| matches!(iids, IidCandidates::LimitExceeded(_)));
            return Ok(());
        }
        let value = rtdb_columnar::expression_value(column, row, true, Some(&scope))?;
        if let Some(seed) = seed { key.add(BloomFilter::value_positions(&value, seed)?); }
        if !matches!(value, Value::Null | Value::Undefined)
            && let Some(iids) = &mut key.filter.iids && !iids.insert(&value, &scope, memory)? {
            key.filter.iids = None;
        }
        Ok(())
    }

    pub fn needs_rows(&self) -> bool { self.keys.iter().any(Key::needs_rows) }

    #[allow(clippy::indexing_slicing, reason = "Direct slice is bounded to `batch.len` after checking `array.len() >= batch.len`.")]
    pub fn insert_arrow_batch(&mut self, schema: &Schema, batch: &ColumnBatch, work: &dyn BatchWork) -> Result<()> {
        let memory = work.memory();
        for key in &mut self.keys {
            if !key.needs_rows() { continue; }
            let Expr::Column { id, .. } = &key.expression else {
                return Err(invalid(super::errors::PUSHDOWN_KEY, "Arrow join filter requires a column key"));
            };
            let column = schema.position(*id).and_then(|position| batch.columns.get(position))
                .ok_or_else(|| invalid(super::errors::PUSHDOWN_KEY, "Build key column is outside its batch"))?;
            let seed = key.filter.bloom.as_ref().map(|bloom| bloom.seed);
            if let Column::Arrow { array, field, logical } = column
                && array.null_count() == 0
                && array.len() >= batch.len
                && !field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY)
                && matches!(
                    logical.as_ref().map(nonnull),
                    None | Some(LogicalType::Scalar(ScalarType::I64))
                )
                && let Some(ints) = array.as_any().downcast_ref::<arrow_array::Int64Array>()
            {
                let values = &ints.values()[..batch.len];
                if let Some(seed) = seed {
                    for (row, &value) in values.iter().enumerate() {
                        work.check_cancelled_at(row)?;
                        if !key.needs_rows() { break; }
                        let scalar = ScalarKey::Signed(value);
                        let direct = BloomKey {
                            hashes: scalar.bloom_hashes(seed),
                            scalar: Some(scalar),
                            retain_iid_limit: false,
                        };
                        Self::add_direct(key, direct, seed, memory)?;
                    }
                } else {
                    for (row, &value) in values.iter().enumerate() {
                        work.check_cancelled_at(row)?;
                        if !key.needs_rows() { break; }
                        Self::retain_candidates(key, Some(ScalarKey::Signed(value)), false, memory)?;
                    }
                }
                continue;
            }
            for row in 0..batch.len {
                work.check_cancelled_at(row)?;
                if !key.needs_rows() { break; }
                if let Some(seed) = seed && let Some(direct) = direct_bloom_hashes(column, row, seed) {
                    Self::add_direct(key, direct, seed, memory)?;
                } else if seed.is_none() && let Some(scalar) = column.arrow_cell(row).and_then(ScalarKey::read) {
                    Self::retain_candidates(key, Some(scalar), false, memory)?;
                } else {
                    Self::add_indirect(key, column, row, seed, memory)?;
                }
            }
        }
        Ok(())
    }

    pub fn insert_arrow(&mut self, schema: &Schema, batch: &ColumnBatch, row: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        for key in &mut self.keys {
            if !key.needs_rows() { continue; }
            let Expr::Column { id, .. } = &key.expression else {
                return Err(invalid(super::errors::PUSHDOWN_KEY, "Arrow join filter requires a column key"));
            };
            let column = schema.position(*id).and_then(|position| batch.columns.get(position))
                .ok_or_else(|| invalid(super::errors::PUSHDOWN_KEY, "Build key column is outside its batch"))?;
            let seed = key.filter.bloom.as_ref().map(|bloom| bloom.seed);
            if let Some(seed) = seed && let Some(direct) = direct_bloom_hashes(column, row, seed) {
                Self::add_direct(key, direct, seed, memory)?;
            } else if seed.is_none() && let Some(scalar) = column.arrow_cell(row).and_then(ScalarKey::read) {
                Self::retain_candidates(key, Some(scalar), false, memory)?;
            } else {
                Self::add_indirect(key, column, row, seed, memory)?;
            }
        }
        Ok(())
    }
    pub fn finish(self, memory: &Arc<MemoryBudget>) -> Result<Option<Arc<Pushdowns>>> {
        if self.keys.is_empty() { return Ok(None); }
        let reservation = memory.reserve(map_bound(self.keys.len())?)?;
        let mut columns: Vec<(ColumnId, Arc<ColumnFilter>)> = Vec::with_capacity(self.keys.len());
        for mut key in self.keys {
            key.flush();
            let filter = Arc::new(ColumnFilter {
                bloom: key.filter.bloom,
                iids: key.filter.iids.map(IidCandidates::finish).transpose()?,
                _reservation: key.filter._reservation,
            });
            Pushdowns::put_column(&mut columns, key.probe, filter);
        }
        Ok(Some(Arc::new(Pushdowns { columns, _reservation: reservation })))
    }
}

fn concrete_decimal(cell: &ArrowCell<'_>, bit_width: u16) -> bool {
    let array = cell.array.as_any();
    match bit_width {
        32 => array.is::<Decimal32Array>(),
        64 => array.is::<Decimal64Array>(),
        128 => array.is::<Decimal128Array>(),
        256 => array.is::<Decimal256Array>(),
        _ => false,
    }
}

fn decimal_bloom_hashes(column: &Column, row: usize, seed: StatsSeed, scope: &rtdb_budget::allocation::AllocationScope) -> Result<Option<(i32, i32)>> {
    let Some(Some((array, field, logical, offset))) = column.arrow_cell(row) else { return Ok(None); };
    if !join_filters_step::plain_decimal(field.data_type().is_decimal(), field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY)) {
        return Ok(None);
    }
    let Ok((cell, logical)) = (ArrowCell { array, field, row: offset }).logical_position(logical) else { return Ok(None); };
    let LogicalType::Scalar(scalar @ ScalarType::Decimal { bit_width, scale, .. }) = nonnull(&logical) else { return Ok(None); };
    if !cell.has_scalar_storage(scalar) { return Ok(None); }
    if !concrete_decimal(&cell, *bit_width) { return Ok(None); }
    decimal_hash_value(column, row, seed, scope, cell, *bit_width, *scale)
}

fn decimal_hash_value(column: &Column, row: usize, seed: StatsSeed, scope: &rtdb_budget::allocation::AllocationScope,
    cell: ArrowCell<'_>, bit_width: u16, scale: i32) -> Result<Option<(i32, i32)>> {
    let Ok(Some((_, bytes))) = cell.decimal_coefficient() else { return Ok(None); };
    scope.reserve(column.bound(row)?)?;
    let width = usize::from(bit_width / 8);
    let Some(stored) = bytes.len().checked_sub(width).and_then(|start| bytes.get(start..)) else { return Ok(None) };
    let key = ScalarKey::Float(rtdb_storage_encoding::decimal_float::decimal_bytes_to_f64(stored, scale));
    Ok(Some(key.bloom_hashes(seed)))
}

fn iid_candidate_limit(probe_rows: Option<u64>) -> usize {
    let cap = IidEntries::MAX_CANDIDATES as u64;
    join_filters_step::candidate_limit(probe_rows, cap) as usize
}

fn map_bound(count: usize) -> Result<usize> { join_filters_step::map_bytes(count).ok_or_else(size_error) }
fn size_error() -> rtdb_value::error::Anomaly { invalid(super::errors::PUSHDOWN_SIZE, "Join filter allocation exceeds addressable memory") }

#[cfg(test)]
mod tests {
    use super::{BatchWork, BloomFilter, ColumnBatch, ColumnFilter, ColumnId, Expr, Field, Iid, IidCandidates, IidEntries, JoinProbe, Key,
        LogicalType, MemoryBudget, Pending, PushdownBuilder, Pushdowns, RecordedIntegers, Relation, ScalarType, Schema, SeededBloom,
        SelectionWalk, StatsSeed, Value, iid_candidate_limit};
    use rtdb_format::metadata::LeafColumns;
    use rtdb_columnar::gather::{GatherCustody, gather_rows};
    use rtdb_storage_encoding::id::TableIids;
    use rtdb_storage_encoding::{id::EntityId, ordered::StructFields};

    fn seed() -> StatsSeed { rtdb_keys::memory::stats_seed() }
    fn seeded() -> SeededBloom { SeededBloom { seed: seed(), filter: BloomFilter::default() } }

    fn probe_iids() -> TableIids { rtdb_keys::memory::lineage_keys().table(&rtdb_storage_encoding::id::TableRef::new("public", "docs")) }
    use std::sync::Arc;

    #[test]
    fn a_repeated_integer_key_is_recorded_once_per_bloom_hashing() {
        let memory = MemoryBudget::new(1 << 20);
        let mut recorded = RecordedIntegers::default();
        assert!(recorded.record((7, 1, 2), &memory).unwrap());
        assert!(!recorded.record((7, 1, 2), &memory).unwrap());
        assert!(recorded.record((7, 3, 4), &memory).unwrap(), "the same value hashed as another width still marks its positions");
        assert!(memory.used_bytes() > 0);
        drop(recorded);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn candidate_limit_uses_probe_rows_when_known_and_preserves_the_hard_bound() {
        assert_eq!(iid_candidate_limit(Some(0)), 1);
        assert_eq!(iid_candidate_limit(Some(1)), 1);
        assert_eq!(iid_candidate_limit(Some(3)), 2);
        assert_eq!(iid_candidate_limit(Some(9)), 8);
        assert_eq!(iid_candidate_limit(Some(u64::MAX)), IidEntries::MAX_CANDIDATES);
        assert_eq!(iid_candidate_limit(None), IidEntries::MAX_CANDIDATES);
    }

    #[test]
    fn sorted_iid_probe_reuses_each_matching_candidate_until_the_next_iid() {
        let iid = |byte| Iid([byte; 16]);
        let memory = MemoryBudget::new(4096);
        let mut entries = IidEntries::new(3);
        for candidate in [iid(7), iid(2), iid(5), iid(5)] {
            assert!(entries.insert(candidate, &memory).unwrap());
        }
        let exact = entries.finish().unwrap();
        assert_eq!(exact.values.as_ref(), &[iid(2), iid(5), iid(7)]);
        assert_eq!(memory.used_bytes(), 3 * size_of::<Iid>());
        let mut probe = SelectionWalk::from(&exact.values, &Iid::MIN);
        for (byte, matches) in [(1, false), (2, true), (2, true), (4, false), (5, true), (7, true), (8, false)] {
            assert_eq!(probe.holds(&iid(byte)), matches);
            assert_eq!(probe.next_candidate(), exact.values.iter().copied().find(|candidate| *candidate >= iid(byte)));
        }
        drop(exact);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn numeric_zero_join_bloom_covers_both_persisted_zero_encodings() {
        let memory = MemoryBudget::new(1 << 20);
        let positive = BloomFilter::value_positions(&Value::F64(0.0), seed()).unwrap();
        let negative = BloomFilter::value_positions(&Value::F64(-0.0), seed()).unwrap();
        assert_ne!(positive, negative);

        for value in [Value::I64(0), Value::F32(-0.0), Value::F64(0.0)] {
            let field = Field { id: ColumnId(0), name: "k".into(), qualifier: None, qualified_only: false,
                unnamed: false, data_type: value.logical_type() };
            let schema = Schema::new(vec![field.clone()]).unwrap();
            let mut builder = PushdownBuilder {
                keys: vec![Key {
                    expression: field.expression(), probe: field.id,
                    filter: ColumnFilter { bloom: Some(seeded()), iids: None,
                        _reservation: memory.reserve(1024).unwrap() },
                    pending: Pending::Sorted(Vec::new()),
                    recorded: RecordedIntegers::default(),
                }],
                _reservation: memory.reserve(1024).unwrap(),
            };
            let mut persisted = BloomFilter::default();
            persisted.insert_value(&value, seed()).unwrap();
            assert_ne!(persisted.contains_positions(&positive), persisted.contains_positions(&negative));

            let (col, col_charge) = rtdb_columnar::pack_evaluated_column(&[value], &memory).unwrap();
            let batch = ColumnBatch::settled(vec![col], 1, col_charge).unwrap();
            builder.insert_arrow(&schema, &batch, 0, &memory).unwrap();
            let filters = builder.finish(&memory).unwrap().unwrap();
            let bloom = &filters.columns[0].1.bloom.as_ref().unwrap().filter;
            assert!(bloom.contains_positions(&positive));
            assert!(bloom.contains_positions(&negative));
            assert!(bloom.intersects(&persisted));
        }
    }

    #[test]
    fn decimal_join_bloom_uses_the_logical_scale_and_keeps_only_exceeded_iid_candidates() {
        use arrow_array::Decimal128Array;
        use rtdb_columnar::Column;

        let memory = MemoryBudget::new(1 << 20);
        let ty = |scale| LogicalType::Scalar(ScalarType::Decimal { precision: 38, scale, bit_width: 128 });
        let array = Arc::new(Decimal128Array::from(vec![-1_i128]).with_precision_and_scale(38, 1).unwrap());
        let arrow = Arc::new(rtdb_columnar::to_field("_iid", &ty(400)).unwrap());
        for (logical, scale) in [(None, 400), (Some(ty(1)), 1)] {
            let input = Field { id: ColumnId(0), name: "_iid".into(), qualifier: None, qualified_only: false,
                unnamed: false, data_type: ty(scale) };
            let schema = Schema::new(vec![input.clone()]).unwrap();
            let batch = ColumnBatch::settled(vec![Column::Arrow { array: array.clone(), field: arrow.clone(), logical }],
                1, memory.reserve(4096).unwrap()).unwrap();
            let value = batch.columns[0].value(0).unwrap();
            let mut expected = BloomFilter::default();
            expected.insert_value(&value, seed()).unwrap();
            let scope = rtdb_budget::allocation::AllocationScope::new(&memory).unwrap();
            assert_eq!(super::decimal_bloom_hashes(&batch.columns[0], 0, seed(), &scope).unwrap(), Some((
                rtdb_columnar::hash_value(&value, seed().bloom.0).unwrap(), rtdb_columnar::hash_value_murmur3(&value, seed().bloom.1).unwrap(),
            )));

            for iids in [IidCandidates::Raw(IidEntries::new(1)), IidCandidates::LimitExceeded(2)] {
                let exceeded = matches!(&iids, IidCandidates::LimitExceeded(2));
                let mut builder = PushdownBuilder {
                    keys: vec![Key {
                        expression: input.expression(), probe: input.id,
                        filter: ColumnFilter { bloom: Some(seeded()), iids: Some(iids),
                            _reservation: memory.reserve(1024).unwrap() },
                        pending: Pending::Sorted(Vec::new()), recorded: RecordedIntegers::default(),
                    }],
                    _reservation: memory.reserve(1024).unwrap(),
                };
                builder.insert_arrow(&schema, &batch, 0, &memory).unwrap();
                let filters = builder.finish(&memory).unwrap().unwrap();
                let filter = &filters.columns[0].1;
                assert_eq!(filter.bloom.as_ref().map(|bloom| &bloom.filter), Some(&expected));
                if exceeded {
                    assert!(matches!(filter.iids.as_ref(), Some(IidCandidates::LimitExceeded(2))));
                } else {
                    assert!(filter.iids.is_none());
                }
            }
        }
    }

    #[test]
    fn arrow_keyword_bloom_retains_the_iid_candidate_without_owning_the_spelling() {
        use arrow_array::{ArrayRef, StringArray};
        use rtdb_columnar::Column;

        let memory = MemoryBudget::new(16 * 1024);
        let spelling = "key".repeat(32 * 1024);
        let logical = LogicalType::Scalar(ScalarType::Keyword);
        let array = Arc::new(StringArray::from(vec![spelling.as_str()])) as ArrayRef;
        let arrow = Arc::new(rtdb_columnar::to_field("_id", &logical).unwrap());
        let input = Field { id: ColumnId(0), name: "_id".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: logical.clone() };
        let schema = Schema::new(vec![input.clone()]).unwrap();
        let custody = MemoryBudget::new(1 << 20).reserve(array.get_array_memory_size() + 4096).unwrap();
        let batch = ColumnBatch::settled(vec![Column::Arrow { array, field: arrow, logical: Some(logical) }], 1, custody).unwrap();
        assert!(batch.columns[0].bound(0).unwrap() > memory.limit_bytes());
        let mut builder = PushdownBuilder {
            keys: vec![Key {
                expression: input.expression(),
                probe: input.id,
                filter: ColumnFilter {
                    bloom: Some(seeded()),
                    iids: IidCandidates::for_probe(&input, IidEntries::MAX_CANDIDATES, Some(&probe_iids())),
                    _reservation: memory.reserve(1024).unwrap(),
                },
                pending: Pending::Sorted(Vec::new()),
                recorded: RecordedIntegers::default(),
            }],
            _reservation: memory.reserve(1024).unwrap(),
        };

        builder.insert_arrow(&schema, &batch, 0, &memory).unwrap();
        let filters = builder.finish(&memory).unwrap().unwrap();
        assert!(filters.needs_entity_iid_proof(schema.fields()));
        assert!(filters.sorted_iid_probe(schema.fields(), false, Iid::MIN).is_none());
        let candidates = filters.iid_filter(schema.fields(), true).unwrap();
        assert_eq!(candidates, &[probe_iids().of(&EntityId::Keyword(rtdb_storage_encoding::id::Keyword::from_name(spelling.as_str())))]);
    }

    #[test]
    fn borrowed_join_list_bloom_hashes_selected_cells_without_admitting_a_decoded_list() {
        use rtdb_columnar::Column;

        for fixed in [false, true] {
            let memory = MemoryBudget::new(16 << 10);
            let values = vec![Value::Utf8("key".repeat(32 * 1024)), Value::Null];
            let list = if fixed { Value::FixedSizeList(values.into()) } else { Value::list(values) };
            let logical = list.logical_type().maybe();
            let field = Field { id: ColumnId(0), name: "_iid".into(), qualifier: None, qualified_only: false,
                unnamed: false, data_type: logical.clone() };
            let schema = Schema::new(vec![field.clone()]).unwrap();
            let array = rtdb_columnar::build_array(&logical, &[list.clone(), Value::Null]).unwrap();
            let custody = MemoryBudget::new(1 << 20).reserve(array.get_array_memory_size() + 4096).unwrap();
            let source = ColumnBatch::settled(vec![Column::Arrow {
                array, field: Arc::new(rtdb_columnar::to_field("_iid", &logical).unwrap()), logical: Some(logical),
            }], 2, custody).unwrap();
            let selected = gather_rows(&[&source], &[(0, 1), (0, 0)], &[0], GatherCustody::Compact, &memory).unwrap();
            assert!(selected.columns[0].bound(1).unwrap() > memory.limit_bytes());
            let mut builder = PushdownBuilder {
                keys: vec![Key {
                    expression: field.expression(), probe: field.id,
                    filter: ColumnFilter { bloom: Some(seeded()), iids: IidCandidates::for_probe(&field, 1, Some(&probe_iids())),
                        _reservation: memory.reserve(1024).unwrap() },
                    pending: Pending::Sorted(Vec::new()),
                    recorded: RecordedIntegers::default(),
                }],
                _reservation: memory.reserve(1024).unwrap(),
            };
            builder.insert_arrow(&schema, &selected, 0, &memory).unwrap();
            assert!(matches!(builder.keys[0].filter.iids, Some(IidCandidates::Raw(_))));
            builder.insert_arrow(&schema, &selected, 1, &memory).unwrap();
            let filters = builder.finish(&memory).unwrap().unwrap();
            assert!(filters.iid_filter(schema.fields(), true).is_none());
            let mut expected = BloomFilter::default();
            expected.insert_value(&Value::Null, seed()).unwrap();
            expected.insert_value(&list, seed()).unwrap();
            assert_eq!(filters.columns[0].1.bloom.as_ref().map(|bloom| &bloom.filter), Some(&expected));
        }
    }

    #[test]
    fn an_iid_only_build_stops_after_the_first_distinct_key_over_the_limit() {
        let memory = MemoryBudget::new(1 << 20);
        let field = Field { id: ColumnId(0), name: "_id".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64) };
        let schema = Schema::new(vec![field.clone()]).unwrap();
        let (column, charge) = rtdb_columnar::pack_evaluated_column(&[Value::I64(2), Value::I64(2), Value::I64(3)], &memory).unwrap();
        let batch = ColumnBatch::settled(vec![column], 3, charge).unwrap();
        let mut builder = PushdownBuilder {
            keys: vec![Key {
                expression: field.expression(), probe: field.id,
                filter: ColumnFilter { bloom: None, iids: IidCandidates::for_probe(&field, 1, Some(&probe_iids())),
                    _reservation: memory.reserve(256).unwrap() },
                pending: Pending::Sorted(Vec::new()), recorded: RecordedIntegers::default(),
            }],
            _reservation: memory.reserve(1024).unwrap(),
        };
        for row in 0..3 {
            assert!(builder.needs_rows());
            builder.insert_arrow(&schema, &batch, row, &memory).unwrap();
        }
        assert!(!builder.needs_rows());
        let filters = builder.finish(&memory).unwrap().unwrap();
        assert!(filters.iid_filter(schema.fields(), true).is_none());
        let evidence = filters.iid_evidence(schema.fields(), true, false).unwrap();
        assert_eq!((evidence.build_distinct, evidence.complete, evidence.admitted), (2, false, 0));
    }

    #[test]
    fn large_join_drops_the_entire_iid_filter_and_keeps_adding_to_the_bloom() {
        use arrow_array::Int64Array;
        use rtdb_columnar::Column;

        let memory = MemoryBudget::new(2 << 20);
        let logical = LogicalType::Scalar(ScalarType::I64);
        let field = Field { id: ColumnId(0), name: "_id".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: logical.clone() };
        let schema = Schema::new(vec![field.clone()]).unwrap();
        let last = IidEntries::MAX_CANDIDATES as i64 + 1;
        let values = (0..last).chain([0, last]).collect::<Vec<_>>();
        let len = values.len();
        let batch = ColumnBatch::settled(vec![Column::Arrow {
            array: Arc::new(Int64Array::from(values)),
            field: Arc::new(rtdb_columnar::to_field("_id", &logical).unwrap()),
            logical: Some(logical),
        }], len, memory.reserve(64 << 10).unwrap()).unwrap();
        let mut builder = PushdownBuilder {
            keys: vec![Key {
                expression: field.expression(),
                probe: field.id,
                filter: ColumnFilter { bloom: Some(seeded()), iids: IidCandidates::for_probe(&field, IidEntries::MAX_CANDIDATES, Some(&probe_iids())),
                    _reservation: memory.reserve(128 << 10).unwrap() },
                pending: Pending::Sorted(Vec::new()),
                recorded: RecordedIntegers::default(),
            }],
            _reservation: memory.reserve(1024).unwrap(),
        };

        for row in 0..IidEntries::MAX_CANDIDATES {
            builder.insert_arrow(&schema, &batch, row, &memory).unwrap();
        }
        builder.insert_arrow(&schema, &batch, len - 2, &memory).unwrap();
        assert!(matches!(&builder.keys[0].filter.iids, Some(IidCandidates::Entity(_, _, entries)) if entries.values.len() == IidEntries::MAX_CANDIDATES));
        builder.insert_arrow(&schema, &batch, IidEntries::MAX_CANDIDATES, &memory).unwrap();
        builder.insert_arrow(&schema, &batch, len - 1, &memory).unwrap();

        let filters = builder.finish(&memory).unwrap().unwrap();
        assert!(!filters.needs_entity_iid_proof(schema.fields()));
        let evidence = filters.iid_evidence(schema.fields(), true, false).unwrap();
        assert_eq!(evidence.build_distinct, IidEntries::MAX_CANDIDATES as u64 + 1);
        assert!(!evidence.complete);
        assert_eq!(evidence.admitted, 0);
        for value in [0, last - 1, last, last + 1] {
            assert!(filters.iid_matches(schema.fields(), probe_iids().of(&EntityId::Integer(value)), true));
        }
        let mut last_bloom = BloomFilter::default();
        last_bloom.insert_value(&Value::I64(last), seed()).unwrap();
        assert!(filters.columns[0].1.bloom.as_ref().unwrap().filter.intersects(&last_bloom));
    }

    #[test]
    fn join_bloom_cannot_exclude_a_system_end_supplied_by_a_later_page() {
        let memory = MemoryBudget::new(2 << 20);
        let filters = Pushdowns {
            columns: vec![(ColumnId(0), Arc::new(ColumnFilter {
                bloom: Some(seeded()), iids: None, _reservation: memory.reserve(1024).unwrap(),
            }))],
            _reservation: memory.reserve(1024).unwrap(),
        };
        let column = rtdb_schema_vocab::SystemColumn::SystemTo;
        let field = Field { id: ColumnId(0), name: column.name().into(), qualifier: None, qualified_only: false,
            unnamed: false, data_type: column.logical_type().unwrap() };
        let page = LeafColumns::new(vec![Value::Struct(StructFields::from([
            ("col-name".into(), Value::Utf8("_system_from".into())),
            ("root-col?".into(), Value::Bool(true)),
        ]))]);
        assert!(filters.page_matches(&[field], &page.statistics().unwrap(), seed(), &memory).unwrap());
    }

    #[test]
    fn byte_bloom_does_not_hide_a_date64_value_in_a_mixed_column() {
        let memory = MemoryBudget::new(2 << 20);
        let mut bloom = BloomFilter::default();
        bloom.insert_value(&Value::DateDay(-1), seed()).unwrap();
        let filters = Pushdowns {
            columns: vec![(ColumnId(0), Arc::new(ColumnFilter {
                bloom: Some(SeededBloom { seed: seed(), filter: bloom }),
                iids: None,
                _reservation: memory.reserve(1024).unwrap(),
            }))],
            _reservation: memory.reserve(1024).unwrap(),
        };
        let page = LeafColumns::new(vec![Value::Struct(StructFields::from([
            ("col-name".into(), Value::Utf8("d".into())),
            ("root-col?".into(), Value::Bool(true)),
            ("bytes".into(), Value::Struct(StructFields::from([
                ("bloom".into(), Value::Binary(BloomFilter::default().to_bytes().unwrap())),
            ]))),
            ("date-times".into(), Value::Struct(StructFields::from([
                ("min".into(), Value::F64(-86_400.0)), ("max".into(), Value::F64(-86_400.0)),
            ]))),
        ]))]);
        let stats = page.statistics().unwrap();
        let field = Field { id: ColumnId(0), name: "d".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::from_legs([LogicalType::Scalar(ScalarType::Utf8), LogicalType::Scalar(ScalarType::DateMilli)]) };
        assert!(filters.page_matches(&[field], &stats, seed(), &memory).unwrap());
    }

    struct SeededProbe(Arc<MemoryBudget>);

    impl BatchWork for SeededProbe {
        fn memory(&self) -> &Arc<MemoryBudget> { &self.0 }
        fn check_cancelled(&self) -> rtdb_value::error::Result<()> { Ok(()) }
    }

    impl JoinProbe for SeededProbe {
        fn table_rows(&self, _: &rtdb_plan::QualifiedTable) -> Option<u64> { None }
        fn table_iids(&self, _: &rtdb_plan::QualifiedTable) -> Option<TableIids> { None }
        fn page_seed(&self, _: Option<&rtdb_plan::QualifiedTable>) -> Option<StatsSeed> { Some(seed()) }
    }

    #[test]
    fn a_probe_without_byte_legs_skips_the_page_bloom() {
        let memory = MemoryBudget::new(4 << 20);
        let integer = LogicalType::Scalar(ScalarType::I64);
        let text = LogicalType::Scalar(ScalarType::Utf8);
        let mixed = LogicalType::from_legs([integer.clone(), text.clone()]);
        for (ty, expected) in [(integer.clone(), false), (integer.maybe(), false), (text, true), (mixed, true)] {
            let field = |id| Field { id: ColumnId(id), name: "value".into(), qualifier: None,
                qualified_only: false, unnamed: false, data_type: ty.clone() };
            let (build, probe) = (field(0), field(1));
            let condition = Expr::binary(rtdb_plan::BinaryOp::Eq, build.expression(), probe.expression());
            let schema = Schema::new(vec![build]).unwrap();
            let relation = Relation::empty(Schema::new(vec![probe]).unwrap());
            let builder = PushdownBuilder::new(Some(&condition), &schema, relation.schema(), &relation, 100_000, true,
                &SeededProbe(Arc::clone(&memory))).unwrap();
            assert_eq!(builder.needs_rows(), expected);
            assert_eq!(builder.finish(&memory).unwrap().is_some(), expected);
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_join_reads_a_page_that_holds_another_spelling_of_its_uri() {
        let memory = MemoryBudget::new(4 << 20);
        let (built, stored) = ("HTTP://EXAMPLE.test/a", "http://example.test/a");
        let uri = LogicalType::Scalar(ScalarType::Uri);
        let mixed = LogicalType::from_legs([uri.clone(), LogicalType::Scalar(ScalarType::Utf8)]);
        let text = LogicalType::Scalar(ScalarType::Utf8);
        for (build_type, probe_type, value, read) in [
            (uri.clone(), uri.clone(), Value::Uri(built.into()), true),
            (uri, mixed, Value::Uri(built.into()), true),
            (text.clone(), text, Value::Utf8(built.into()), false),
        ] {
            let field = |id, name: &str, data_type: &LogicalType| Field { id: ColumnId(id), name: name.into(), qualifier: None,
                qualified_only: false, unnamed: false, data_type: data_type.clone() };
            let (build, probe) = (field(0, "b", &build_type), field(1, "k", &probe_type));
            let condition = Expr::binary(rtdb_plan::BinaryOp::Eq, build.expression(), probe.expression());
            let build_schema = Schema::new(vec![build]).unwrap();
            let relation = Relation::empty(Schema::new(vec![probe.clone()]).unwrap());
            let mut builder = PushdownBuilder::new(Some(&condition), &build_schema, relation.schema(), &relation, 1, true,
                &SeededProbe(Arc::clone(&memory))).unwrap();
            let (column, charge) = rtdb_columnar::pack_evaluated_column(&[value], &memory).unwrap();
            let batch = ColumnBatch::settled(vec![column], 1, charge).unwrap();
            builder.insert_arrow(&build_schema, &batch, 0, &memory).unwrap();
            let filters = builder.finish(&memory).unwrap();
            let mut bloom = BloomFilter::default();
            bloom.insert_value(&Value::Utf8(stored.into()), seed()).unwrap();
            let page = LeafColumns::new(vec![Value::Struct(StructFields::from([
                ("col-name".into(), Value::Utf8("k".into())),
                ("root-col?".into(), Value::Bool(true)),
                ("bytes".into(), Value::Struct(StructFields::from([("bloom".into(), Value::Binary(bloom.to_bytes().unwrap()))]))),
            ]))]);
            let reads = filters.is_none_or(|filters| filters.page_matches(&[probe], &page.statistics().unwrap(), seed(), &memory).unwrap());
            assert_eq!(reads, read, "{build_type:?} joined to {probe_type:?}");
        }
    }

    #[test]
    fn a_join_bloom_finds_its_own_lineage_values_and_never_prunes_another_lineage_page() {
        let memory = MemoryBudget::new(2 << 20);
        let one = StatsSeed::from_subkey(&[1; 32]);
        let two = StatsSeed::from_subkey(&[2; 32]);
        let field = Field { id: ColumnId(0), name: "k".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::Utf8) };
        let schema = Schema::new(vec![field.clone()]).unwrap();
        let mut builder = PushdownBuilder {
            keys: vec![Key {
                expression: field.expression(), probe: field.id,
                filter: ColumnFilter { bloom: Some(SeededBloom { seed: one, filter: BloomFilter::default() }), iids: None,
                    _reservation: memory.reserve(1024).unwrap() },
                pending: Pending::Sorted(Vec::new()),
                recorded: RecordedIntegers::default(),
            }],
            _reservation: memory.reserve(1024).unwrap(),
        };
        let (col, col_charge) = rtdb_columnar::pack_evaluated_column(&[Value::Utf8("kept".into())], &memory).unwrap();
        let batch = ColumnBatch::settled(vec![col], 1, col_charge).unwrap();
        builder.insert_arrow(&schema, &batch, 0, &memory).unwrap();
        let filters = builder.finish(&memory).unwrap().unwrap();
        let page = |seed, value: &str| {
            let mut bloom = BloomFilter::default();
            bloom.insert_value(&Value::Utf8(value.into()), seed).unwrap();
            LeafColumns::new(vec![Value::Struct(StructFields::from([
                ("col-name".into(), Value::Utf8("k".into())),
                ("root-col?".into(), Value::Bool(true)),
                ("bytes".into(), Value::Struct(StructFields::from([("bloom".into(), Value::Binary(bloom.to_bytes().unwrap()))]))),
            ]))])
        };
        let matches = |columns: LeafColumns, seed| {
            filters.page_matches(std::slice::from_ref(&field), &columns.statistics().unwrap(), seed, &memory).unwrap()
        };
        assert!(matches(LeafColumns::new(vec![]), one));
        assert!(matches(page(one, "kept"), one), "a value written under the same lineage is found");
        assert!(!matches(page(one, "other"), one), "a page of the same lineage without the value is pruned");
        assert!(matches(page(two, "other"), two), "a page of another lineage is not tested against this bloom");
    }
}
