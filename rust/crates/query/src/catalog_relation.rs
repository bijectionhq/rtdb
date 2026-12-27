//! Capture-sourced system-relation providers for RTDB:
//! - the catalog family (tables, columns, types, indexes, live tables/columns),
//! - the storage-inventory family (`xt.trie_stats`, `xt.live_trie_artefacts`), and
//! - dispatch to external system-relation ports (auth users/roles, metrics).

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod catalog_relation_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod catalog_relation_w45_step;

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
use std::sync::Arc;

use arrow_array::{
    ArrayRef,
    builder::{
        ArrayBuilder, BooleanBuilder, Date32Builder, DurationNanosecondBuilder, Float64Builder,
        Int32Builder, Int64Builder, MapBuilder, StringBuilder, StructBuilder,
        TimestampMicrosecondBuilder,
    },
};
use arrow_schema::Field as ArrowField;
use async_trait::async_trait;
use futures::{StreamExt, stream::BoxStream};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch};
use rtdb_format::table_keys::TrieKey;
use rtdb_schema_vocab::{Addressability, SystemColumn, index_declaration::IndexDeclaration};
use rtdb_catalog::CatalogTrie;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_format::trie::proto::ArtefactRecord;
use rtdb_observe::{CatalogMetric, CatalogRows};
use rtdb_lang::pg_catalog::{name_oid, table_oid};
use rtdb_value::pg_type::PgType;
use rtdb_plan::{
    Scan, TableBinding, SystemCatalog,
    SystemRelationId, system_instant_type,
};
use {rtdb_schema_vocab::built_in_schema::BuiltInSchema, rtdb_value::{error::{Anomaly, Result}, id::TableRef, logical::{LogicalType, ScalarType}, ordered::StructFields}};

use crate::{context::{DatabaseSnapshot, QueryContext}, invalid, owned_charge};

type TagsBuilder = MapBuilder<StringBuilder, StringBuilder>;

pub enum Cell<'a> {
    Str(&'a str),
    Strings(&'a [String]),
    Type(&'a LogicalType),
    TrieKey(&'a TrieKey),
    Char(char),
    I32(i32),
    I64(i64),
    F64(f64),
    Bool(bool),
    Date(i32),
    Duration(i64),
    Tags(&'a BTreeMap<String, String>),
    Temporal(&'a rtdb_format::trie::proto::TemporalMetadata),
    Null,
}

pub struct CatalogColumns {
    fields: Vec<(Arc<ArrowField>, LogicalType, Option<Box<dyn ArrayBuilder>>)>,
    rows: usize,
    reservation: Arc<MemoryReservation>,
    bound: usize,
}

impl CatalogColumns {
    fn tags_builder(entries: &ArrowField) -> Result<TagsBuilder> {
        let arrow_schema::DataType::Struct(fields) = entries.data_type() else {
            return Err(catalog_layout());
        };
        let [key, value] = &**fields else { return Err(catalog_layout()) };
        let names = arrow_array::builder::MapFieldNames {
            entry: entries.name().clone(),
            key: key.name().clone(),
            value: value.name().clone(),
        };
        Ok(TagsBuilder::new(
            Some(names),
            StringBuilder::with_capacity(0, 0),
            StringBuilder::with_capacity(0, 0),
        )
        .with_keys_field(Arc::clone(key))
        .with_values_field(Arc::clone(value)))
    }

    pub fn new(scan: &Scan, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bound = scan.columns.iter().try_fold(256, |bytes, field| {
            let layout = checked(scale(field.name.len(), 4)?, scale(field.data_type.retained_bytes()?, 8)?)?;
            checked(bytes, checked(1024, layout)?)
        })?;
        let reservation = memory.reserve(bound)?;
        let fields = scan
            .columns
            .iter()
            .map(|field| {
                let logical = runtime_scan_type(&scan.table, field);
                let arrow_field = rtdb_columnar::to_field(&field.name, &logical)?;
                let builder: Option<Box<dyn ArrayBuilder>> = match arrow_field.data_type() {
                    arrow_schema::DataType::Map(entries, _) => Some(Box::new(Self::tags_builder(entries)?)),
                    arrow_schema::DataType::Null => None,
                    arrow_schema::DataType::Utf8 => Some(Box::new(StringBuilder::with_capacity(0, 0))),
                    ty => Some(arrow_array::builder::make_builder(ty, 0)),
                };
                Ok((Arc::new(arrow_field), logical, builder))
            })
            .collect::<Result<_>>()?;
        Ok(Self { fields, rows: 0, reservation, bound })
    }

    fn scalar_buffer(value: &Cell<'_>) -> Result<usize> {
        Ok(match value {
            Cell::Str(value) => checked(5, value.len())?,
            Cell::Char(value) => 5 + value.len_utf8(),
            Cell::I32(_) | Cell::Date(_) => 5,
            Cell::I64(_) | Cell::F64(_) | Cell::Duration(_) => 9,
            Cell::Bool(_) => 2,
            Cell::Temporal(_) => 55,
            _ => return Err(catalog_layout()),
        })
    }

    fn buffer_size(value: &Cell<'_>, field: &ArrowField) -> Result<usize> {
        Ok(match value {
            Cell::Strings(values) => {
                values.iter().try_fold(5, |bytes, item| checked(bytes, checked(5, item.len())?))?
            }
            Cell::Tags(tags) => tags.iter().try_fold(5, |bytes, (key, value)| {
                checked(bytes, checked(10, checked(key.len(), value.len())?)?)
            })?,
            Cell::Null => match field.data_type() {
                arrow_schema::DataType::Struct(children) => catalog_relation_step::struct_null_bytes(children.len()).ok_or_else(size_error)?,
                _ => 9,
            },
            other => Self::scalar_buffer(other)?,
        })
    }

    fn append_primitive(builder: &mut dyn std::any::Any, value: Cell<'_>) -> Result<()> {
        match value {
            Cell::I32(value) => builder.downcast_mut::<Int32Builder>().ok_or_else(catalog_layout)?.append_value(value),
            Cell::I64(value) => builder.downcast_mut::<Int64Builder>().ok_or_else(catalog_layout)?.append_value(value),
            Cell::F64(value) => builder.downcast_mut::<Float64Builder>().ok_or_else(catalog_layout)?.append_value(value),
            Cell::Bool(value) => builder.downcast_mut::<BooleanBuilder>().ok_or_else(catalog_layout)?.append_value(value),
            Cell::Date(value) => builder.downcast_mut::<Date32Builder>().ok_or_else(catalog_layout)?.append_value(value),
            Cell::Duration(value) => builder.downcast_mut::<DurationNanosecondBuilder>().ok_or_else(catalog_layout)?.append_value(value),
            _ => return Err(catalog_layout()),
        }
        Ok(())
    }

    fn append_null(builder: &mut dyn std::any::Any) -> Result<()> {
        if let Some(builder) = builder.downcast_mut::<StringBuilder>() {
            builder.append_null();
        } else if let Some(builder) = builder.downcast_mut::<Int32Builder>() {
            builder.append_null();
        } else if let Some(builder) = builder.downcast_mut::<Int64Builder>() {
            builder.append_null();
        } else if let Some(builder) = builder.downcast_mut::<Float64Builder>() {
            builder.append_null();
        } else if let Some(builder) = builder.downcast_mut::<BooleanBuilder>() {
            builder.append_null();
        } else {
            return Self::append_temporal_null(builder);
        }
        Ok(())
    }

    fn append_temporal_null(builder: &mut dyn std::any::Any) -> Result<()> {
        if let Some(builder) = builder.downcast_mut::<Date32Builder>() {
            builder.append_null();
        } else if let Some(builder) = builder.downcast_mut::<DurationNanosecondBuilder>() {
            builder.append_null();
        } else if let Some(builder) = builder.downcast_mut::<TimestampMicrosecondBuilder>() {
            builder.append_null();
        } else if let Some(builder) = builder.downcast_mut::<StructBuilder>() {
            for index in 0..builder.num_fields() {
                builder
                    .field_builder::<TimestampMicrosecondBuilder>(index)
                    .ok_or_else(catalog_layout)?
                    .append_null();
            }
            builder.append(false);
        } else if let Some(builder) =
            builder.downcast_mut::<arrow_array::builder::ListBuilder<Box<dyn ArrayBuilder>>>()
        {
            builder.append(false);
        } else {
            return Err(catalog_layout());
        }
        Ok(())
    }

    fn temporal_value(metadata: &rtdb_format::trie::proto::TemporalMetadata, name: &str) -> Result<i64> {
        Ok(match name {
            "min_valid_from" => catalog_relation_step::temporal_min(metadata.min_valid_from),
            "max_valid_from" => catalog_relation_step::temporal_max(metadata.max_valid_from),
            "min_valid_to" => catalog_relation_step::temporal_min(metadata.min_valid_to),
            "max_valid_to" => catalog_relation_step::temporal_max(metadata.max_valid_to),
            "min_system_from" => catalog_relation_step::temporal_min(metadata.min_system_from),
            "max_system_from" => catalog_relation_step::temporal_max(metadata.max_system_from),
            _ => return Err(catalog_layout()),
        })
    }

    fn append_temporal(builder: &mut dyn std::any::Any, field: &ArrowField,
        metadata: &rtdb_format::trie::proto::TemporalMetadata) -> Result<()> {
        let structure = builder.downcast_mut::<StructBuilder>().ok_or_else(catalog_layout)?;
        let arrow_schema::DataType::Struct(fields) = field.data_type() else {
            return Err(catalog_layout());
        };
        for (index, child) in fields.iter().enumerate() {
            let value = Self::temporal_value(metadata, child.name())?;
            structure
                .field_builder::<TimestampMicrosecondBuilder>(index)
                .ok_or_else(catalog_layout)?
                .append_value(value);
        }
        structure.append(true);
        Ok(())
    }

    fn append_strings(builder: &mut dyn std::any::Any, values: &[String]) -> Result<()> {
        let list = builder
            .downcast_mut::<arrow_array::builder::ListBuilder<Box<dyn ArrayBuilder>>>()
            .ok_or_else(catalog_layout)?;
        let items = list
            .values()
            .as_any_mut()
            .downcast_mut::<StringBuilder>()
            .ok_or_else(catalog_layout)?;
        for item in values {
            items.append_value(item);
        }
        list.append(true);
        Ok(())
    }

    fn append_tags(builder: &mut dyn std::any::Any, tags: &BTreeMap<String, String>) -> Result<()> {
        let map = builder.downcast_mut::<TagsBuilder>().ok_or_else(catalog_layout)?;
        for (key, value) in tags {
            map.keys().append_value(key);
            map.values().append_value(value);
        }
        map.append(true).map_err(catalog_arrow)?;
        Ok(())
    }

    fn append_cell(builder: &mut dyn std::any::Any, field: &ArrowField, value: Cell<'_>) -> Result<()> {
        match value {
            Cell::Str(value) => builder.downcast_mut::<StringBuilder>().ok_or_else(catalog_layout)?.append_value(value),
            Cell::Char(value) => builder.downcast_mut::<StringBuilder>().ok_or_else(catalog_layout)?.append_value(value.encode_utf8(&mut [0; 4])),
            Cell::Strings(values) => Self::append_strings(builder, values)?,
            Cell::Tags(tags) => Self::append_tags(builder, tags)?,
            Cell::Temporal(metadata) => Self::append_temporal(builder, field, metadata)?,
            Cell::Null => Self::append_null(builder)?,
            other => Self::append_primitive(builder, other)?,
        }
        Ok(())
    }

    fn render_cell(value: &Cell<'_>) -> Result<Option<String>> {
        match value {
            Cell::Type(ty) => ty.to_edn().map(Some),
            Cell::TrieKey(key) => Ok(Some(key.to_string())),
            _ => Ok(None),
        }
    }

    pub fn push<'a>(&mut self, mut cell: impl FnMut(&str) -> Result<Cell<'a>>) -> Result<()> {
        for (field, _, builder) in &mut self.fields {
            let Some(builder) = builder else { continue; };
            let value = cell(field.name())?;
            let _text_scratch = match &value {
                Cell::Type(ty) => Some(self.reservation.budget().reserve(type_scratch_bound(ty)?)?),
                Cell::TrieKey(key) => {
                    Some(self.reservation.budget().reserve(catalog_relation_step::trie_scratch(key.part().len()).ok_or_else(size_error)?)?)
                }
                _ => None,
            };
            let rendered = Self::render_cell(&value)?;
            let value = match rendered.as_deref() {
                Some(text) => Cell::Str(text),
                None => value,
            };
            let buffer_bytes = Self::buffer_size(&value, field)?;
            self.bound = catalog_relation_step::buffer_bound(self.bound, buffer_bytes).ok_or_else(size_error)?;
            owned_charge(&mut self.reservation)?.cover(self.bound)?;
            Self::append_cell(builder.as_any_mut(), field, value)?;
        }
        self.rows += 1;
        Ok(())
    }

    pub fn row_count(&self) -> usize {
        self.rows
    }

    pub fn finish(self) -> Result<ColumnBatch> {
        let Self { fields, rows, mut reservation, .. } = self;
        let mut columns = Vec::with_capacity(fields.len());
        let mut retained = checked(256, scale(columns.capacity(), std::mem::size_of::<Column>())?)?;
        for (field, logical, builder) in fields {
            let array: ArrayRef = builder.map_or_else(
                || arrow_array::new_null_array(field.data_type(), rows),
                |mut builder| builder.finish(),
            );
            let actual = Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(array.data_type().clone())
                    .with_nullable(catalog_relation_step::actual_nullable(field.is_nullable(), array.null_count())),
            );
            let logical = catalog_relation_step::keep_logical(field.data_type() == actual.data_type(), logical == LogicalType::Nothing)
                .then(|| if catalog_relation_step::widen_logical(actual.is_nullable(), field.is_nullable()) { logical.maybe() } else { logical });
            retained = checked(retained, checked(array.get_array_memory_size(), actual.size())?)?;
            retained = checked(retained, logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?)?;
            columns.push(Column::Arrow { array, field: actual, logical });
        }
        if !catalog_relation_step::fits_reservation(retained, reservation.bytes()) {
            return Err(Anomaly::from_code(crate::errors::CATALOG_ALLOCATION_BOUND, "System catalog rows exceed their reserved allocation"));
        }
        owned_charge(&mut reservation)?.settle_to(retained)?;
        Ok(ColumnBatch::sharing(columns, rows, reservation))
    }
}

fn catalog_layout() -> Anomaly {
    invalid(crate::errors::CATALOG_LAYOUT, "Catalog value differs from its Arrow field")
}
fn catalog_arrow(error: arrow_schema::ArrowError) -> Anomaly {
    invalid(crate::errors::CATALOG_LAYOUT, error.to_string())
}
pub fn checked(left: usize, right: usize) -> Result<usize> {
    rtdb_value::byte_sum::ByteSum::of(left).plus(right).bytes_or(size_error)
}
pub fn scale(bytes: usize, factor: usize) -> Result<usize> {
    rtdb_value::byte_sum::ByteSum::of(bytes).times(factor).bytes_or(size_error)
}
pub fn size_error() -> Anomaly {
    Anomaly::from_code(crate::errors::CATALOG_SIZE, "Catalog allocation size exceeds usize")
}
pub fn type_scratch_bound(ty: &LogicalType) -> Result<usize> {
    catalog_relation_step::type_scratch(ty.retained_bytes()?).ok_or_else(size_error)
}
pub fn runtime_scan_type(table: &TableBinding, field: &rtdb_plan::Field) -> LogicalType {
    if table.source().is_system() && !table.columns.contains_key(&field.name) {
        LogicalType::Null
    } else {
        rtdb_columnar::execution_type(&field.data_type)
    }
}
pub fn catalog_name_order(left: &str, right: &str) -> std::cmp::Ordering {
    left.encode_utf16().cmp(right.encode_utf16())
}

pub(crate) async fn open_system_scan(
    scan: &Scan,
    id: SystemRelationId,
    context: &Arc<QueryContext>,
) -> Result<BoxBatchCursor> {
    context.catalog.require_system_relation(id)?;
    Ok(Box::new(CatalogRelationCursor::new(scan.clone(), id, Arc::clone(context))))
}

struct CatalogPages<'a> {
    context: &'a QueryContext,
    scan: &'a Scan,
    page: Option<CatalogColumns>,
}

impl CatalogPages<'_> {
    fn push<'a>(&mut self, cell: impl FnMut(&str) -> Result<Cell<'a>>) -> Result<Option<ColumnBatch>> {
        self.context.check_cancelled_at(self.page.as_ref().map_or(0, |page| page.row_count()))?;
        let page = match &mut self.page {
            Some(page) => page,
            slot @ None => slot.insert(CatalogColumns::new(self.scan, &self.context.memory)?),
        };
        page.push(cell)?;
        if catalog_relation_step::page_full(page.row_count(), self.context.options.batch_rows) {
            self.finish()
        } else {
            Ok(None)
        }
    }

    fn finish(&mut self) -> Result<Option<ColumnBatch>> {
        self.page.take().map(CatalogColumns::finish).transpose()
    }
}

macro_rules! record {
    ($output:expr, [$(($name:literal, $value:expr)),* $(,)?]) => {{
        $output.push(|name| Ok(match name {
            $($name => $value,)*
            _ => Cell::Null,
        }))
    }};
}

struct CatalogRelationCursor {
    scan: Option<Scan>,
    id: SystemRelationId,
    context: Arc<QueryContext>,
    pages: Option<(BoxStream<'static, Result<ColumnBatch>>, Arc<MemoryReservation>)>,
}

impl CatalogRelationCursor {
    fn new(scan: Scan, id: SystemRelationId, context: Arc<QueryContext>) -> Self {
        Self { scan: Some(scan), id, context, pages: None }
    }
}

#[async_trait]
impl BatchCursor for CatalogRelationCursor {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        if let Err(error) = self.context.check_cancelled() {
            self.scan = None;
            self.pages = None;
            return Err(error);
        }
        if let Some(scan) = self.scan.take() {
            let pages = catalog_pages(scan, self.id, Arc::clone(&self.context));
            let reservation = self.context.memory.reserve(checked(128, std::mem::size_of_val(&pages))?)?;
            self.pages = Some((Box::pin(pages), reservation));
        }
        let Some((pages, _)) = &mut self.pages else {
            return Ok(None);
        };
        let next = pages.next().await.transpose();
        if !matches!(&next, Ok(Some(_))) {
            self.pages = None;
        }
        next
    }
}

type Pages<'a> = BoxStream<'a, Result<ColumnBatch>>;

/// What the relations of one system scan read.
struct CatalogListing<'a> {
    context: &'a QueryContext,
    scan: &'a Scan,
    /// The tables that the reader may name, for a relation that lists tables.
    names: &'a [TableRef],
    metrics: Option<CatalogRows<CatalogMetric>>,
    system_catalog: SystemCatalog,
}

impl<'a> CatalogListing<'a> {
    fn database(&self) -> &'a str { &self.scan.table.name.database }

    fn tables(&'a self) -> impl Iterator<Item = &'a TableRef> + Clone + Send {
        self.names.iter().filter(move |name| visible_table(&self.system_catalog, name))
    }

    fn physical_tables(&'a self) -> impl Iterator<Item = &'a TableRef> + Clone + Send {
        self.names.iter().filter(move |name| self.system_catalog.lookup(name).is_none())
    }

    fn projects(&self, name: &str) -> bool { self.scan.columns.iter().any(|column| column.name == name) }

    fn output(&self) -> CatalogPages<'a> { CatalogPages { context: self.context, scan: self.scan, page: None } }
}

fn catalog_pages(
    scan: Scan,
    kind: SystemRelationId,
    context: Arc<QueryContext>,
) -> impl futures::Stream<Item = Result<ColumnBatch>> + Send {
    async_stream::try_stream! {
        let metrics = metric_rows(&context, kind).await?;
        context.check_cancelled()?;
        let names = catalog_names(&context, &scan.table.name.database, kind)?;
        let listing = CatalogListing {
            context: &context,
            scan: &scan,
            names: names.as_ref().map_or(&[][..], CatalogRows::rows),
            metrics,
            system_catalog: SystemCatalog::rtdb(),
        };
        let mut pages = relation_pages(&listing, kind)?;
        let state_bytes = std::mem::size_of_val(&*pages);
        let _state = context.memory.reserve(state_bytes)?;
        while let Some(page) = pages.next().await {
            let page = page?;
            yield page;
        }
    }
}

/// The sample that a metric relation shows. A restricted reader's metric relations keep their schema and admit no sample.
async fn metric_rows(context: &QueryContext, kind: SystemRelationId) -> Result<Option<CatalogRows<CatalogMetric>>> {
    if !matches!(kind, SystemRelationId::MetricsTimers | SystemRelationId::MetricsGauges | SystemRelationId::MetricsCounters) {
        return Ok(None);
    }
    if !context.catalog.samples_metrics() {
        return Ok(Some(CatalogRows::new(Vec::new(), Arc::new(()))));
    }
    let provider = context.catalog.system_providers.metrics.as_ref().ok_or_else(|| {
        Anomaly::from_code(crate::errors::CATALOG_RUNTIME_UNAVAILABLE, "Metrics provider was not supplied")
    })?;
    Ok(Some(provider.sample().await?))
}

/// The names that a relation of tables lists, once each has the one id that every partition gives it.
fn catalog_names(context: &QueryContext, database: &str, kind: SystemRelationId) -> Result<Option<CatalogRows<TableRef>>> {
    let lists_tables = matches!(kind, SystemRelationId::Tables
        | SystemRelationId::Columns
        | SystemRelationId::PgTables
        | SystemRelationId::PgClass
        | SystemRelationId::PgAttribute
        | SystemRelationId::PgStatUserTables
        | SystemRelationId::Schemata
        | SystemRelationId::PgNamespace
        | SystemRelationId::LiveTables
        | SystemRelationId::LiveColumns
        | SystemRelationId::TrieStats
        | SystemRelationId::LiveTrieArtefacts);
    if !lists_tables { return Ok(None); }
    let names = context.catalog.table_names_reserved(database, &context.memory)?;
    for (index, table) in names.rows().iter().enumerate() {
        context.check_cancelled_at(index)?;
        context.catalog.catalog_table_oid(database, table)?;
    }
    Ok(Some(names))
}

/// The pages of one relation. This match names every relation, so a new one has its rows or its refusal stated here.
fn relation_pages<'a>(listing: &'a CatalogListing<'a>, kind: SystemRelationId) -> Result<Pages<'a>> {
    match kind {
        SystemRelationId::Tables | SystemRelationId::PgTables | SystemRelationId::PgClass | SystemRelationId::PgStatUserTables
        | SystemRelationId::Schemata | SystemRelationId::PgNamespace
        | SystemRelationId::Columns | SystemRelationId::PgAttribute => return name_pages(listing, kind),
        SystemRelationId::PgType | SystemRelationId::PgProc | SystemRelationId::PgDatabase
        | SystemRelationId::PgSettings | SystemRelationId::PgRange | SystemRelationId::PgAm => return built_in_pages(listing, kind),
        SystemRelationId::MetricsTimers | SystemRelationId::MetricsGauges
        | SystemRelationId::MetricsCounters => return Ok(metric_pages(listing, kind)),
        SystemRelationId::Indexes => return index_pages(listing),
        SystemRelationId::LiveTrieArtefacts | SystemRelationId::LiveTables | SystemRelationId::LiveColumns
        | SystemRelationId::TrieStats => return inventory_pages(listing, kind),
        SystemRelationId::PgUser | SystemRelationId::PgRoles => return Err(crate::context::authorization_catalog_unavailable()),
        SystemRelationId::TableConstraints | SystemRelationId::KeyColumnUsage | SystemRelationId::ConstraintColumnUsage
        | SystemRelationId::PgDescription | SystemRelationId::PgViews | SystemRelationId::PgMatviews
        | SystemRelationId::PgDepend | SystemRelationId::PgEnum | SystemRelationId::PgConstraint
        | SystemRelationId::PgExtension | SystemRelationId::PgAttrdef | SystemRelationId::PgSequence
        | SystemRelationId::PgCollation | SystemRelationId::PgOpclass | SystemRelationId::PgIndex
        | SystemRelationId::PgAuthMembers => {}
    }
    Ok(futures::stream::empty().boxed())
}

/// One record for each of `rows`, built as the pages are asked for.
fn record_pages<'a, T: Send + 'a>(
    listing: &'a CatalogListing<'a>,
    rows: impl Iterator<Item = T> + Send + 'a,
    mut record: impl FnMut(&mut CatalogPages<'a>, T) -> Result<Option<ColumnBatch>> + Send + 'a,
) -> Pages<'a> {
    Box::pin(async_stream::try_stream! {
        let mut output = listing.output();
        for row in rows {
            if let Some(page) = record(&mut output, row)? { yield page; }
        }
        if let Some(page) = output.finish()? { yield page; }
    })
}

/// The relations of the tables, schemas and columns that the reader may name.
fn name_pages<'a>(listing: &'a CatalogListing<'a>, kind: SystemRelationId) -> Result<Pages<'a>> {
    match kind {
        SystemRelationId::Tables | SystemRelationId::PgTables | SystemRelationId::PgClass
        | SystemRelationId::PgStatUserTables => {
            Ok(record_pages(listing, listing.tables(), move |output, table| table_record(output, listing, kind, table)))
        }
        SystemRelationId::Schemata | SystemRelationId::PgNamespace => {
            let schemas = namespaces(&listing.system_catalog, listing.tables());
            Ok(record_pages(listing, schemas.into_iter(), move |output, schema| namespace_record(output, listing, kind, schema)))
        }
        SystemRelationId::Columns | SystemRelationId::PgAttribute => Ok(column_pages(listing, kind)),
        _ => Err(catalog_layout()),
    }
}

fn table_record(
    output: &mut CatalogPages<'_>, listing: &CatalogListing<'_>, kind: SystemRelationId, table: &TableRef,
) -> Result<Option<ColumnBatch>> {
    let (context, database) = (listing.context, listing.database());
    match kind {
        SystemRelationId::Tables => record!(output, [
            ("table_catalog", Cell::Str(database)),
            ("table_schema", Cell::Str(&table.schema)),
            ("table_name", Cell::Str(&table.table)),
            ("table_type", Cell::Str(if listing.system_catalog.lookup(table).is_some() { "VIEW" } else { "BASE TABLE" })),
        ]),
        SystemRelationId::PgTables => record!(output, [
            ("schemaname", Cell::Str(&table.schema)),
            ("tablename", Cell::Str(&table.table)),
            ("tableowner", Cell::Str("rtdb")),
            ("tablespace", Cell::Null),
        ]),
        SystemRelationId::PgClass => class_record(output, context, database, table),
        SystemRelationId::PgStatUserTables => record!(output, [
            ("relid", Cell::I32(table_oid(context.catalog.catalog_table_oid(database, table)?, table))),
            ("schemaname", Cell::Str(&table.schema)),
            ("relname", Cell::Str(&table.table)),
            ("n_live_tup", Cell::I64(0)),
        ]),
        _ => Err(catalog_layout()),
    }
}

fn class_record(
    output: &mut CatalogPages<'_>, context: &QueryContext, database: &str, table: &TableRef,
) -> Result<Option<ColumnBatch>> {
    record!(output, [
        ("oid", Cell::I32(table_oid(context.catalog.catalog_table_oid(database, table)?, table))),
        ("relname", Cell::Str(&table.table)),
        ("relnamespace", Cell::I32(context.catalog.catalog_schema_oid(database, &table.schema)?)),
        ("relowner", Cell::I32(name_oid("rtdb"))),
        ("relkind", Cell::Str("r")),
        ("relam", Cell::I32(2)),
        ("relchecks", Cell::I32(0)),
        ("relhasindex", Cell::Bool(true)),
        ("relhasrules", Cell::Bool(false)),
        ("relhastriggers", Cell::Bool(false)),
        ("relrowsecurity", Cell::Bool(false)),
        ("relforcerowsecurity", Cell::Bool(false)),
        ("relispartition", Cell::Bool(false)),
        ("reltablespace", Cell::I32(0)),
        ("reloftype", Cell::I32(0)),
        ("relpersistence", Cell::Str("p")),
        ("relreplident", Cell::Str("d")),
        ("reltoastrelid", Cell::I32(0)),
    ])
}

fn namespace_record(
    output: &mut CatalogPages<'_>, listing: &CatalogListing<'_>, kind: SystemRelationId, schema: &str,
) -> Result<Option<ColumnBatch>> {
    let (context, database) = (listing.context, listing.database());
    match kind {
        SystemRelationId::Schemata => record!(output, [
            ("catalog_name", Cell::Str(database)),
            ("schema_name", Cell::Str(schema)),
            ("schema_owner", Cell::Str("rtdb")),
        ]),
        SystemRelationId::PgNamespace => record!(output, [
            ("oid", Cell::I32(context.catalog.catalog_schema_oid(database, schema)?)),
            ("nspname", Cell::Str(schema)),
            ("nspowner", Cell::I32(name_oid("rtdb"))),
            ("nspacl", Cell::Null),
        ]),
        _ => Err(catalog_layout()),
    }
}

/// One column as a relation of columns shows it.
struct ShownColumn<'a> {
    binding: &'a TableBinding,
    name: &'a str,
    ty: &'a LogicalType,
    ordinal: i32,
    pg: PgType,
}

/// The columns of every listed table. Each column is checked before the first page is built.
fn column_pages<'a>(listing: &'a CatalogListing<'a>, kind: SystemRelationId) -> Pages<'a> {
    Box::pin(async_stream::try_stream! {
        let context = listing.context;
        let bindings = column_bindings(context, listing.database(), listing.tables())?;
        let pg_projected = projects_pg_type(listing, kind);
        let _defaults = context.memory.reserve(512)?;
        let defaults = temporal_defaults();
        validate_columns(listing, kind, bindings.rows(), &defaults)?;
        let mut output = listing.output();
        for binding in bindings.rows() {
            context.check_cancelled()?;
            let order = column_order(binding, &context.memory)?;
            for (index, (name, ty)) in ordered_columns(binding, &defaults, order.as_ref()).enumerate() {
                let ordinal = ordinal(index)?;
                let pg = shown_pg_type(context, ty, pg_projected)?;
                let column = ShownColumn { binding, name, ty, ordinal, pg };
                if let Some(page) = column_record(&mut output, listing.database(), kind, &column)? { yield page; }
            }
        }
        if let Some(page) = output.finish()? { yield page; }
    })
}

fn projects_pg_type(listing: &CatalogListing<'_>, kind: SystemRelationId) -> bool {
    let shown: &[&str] = if kind == SystemRelationId::Columns {
        &["data_type", "udt_name", "numeric_precision", "numeric_precision_radix", "numeric_scale"]
    } else {
        &["atttypid", "attlen"]
    };
    shown.iter().any(|name| listing.projects(name))
}

fn validate_columns(
    listing: &CatalogListing<'_>, kind: SystemRelationId, bindings: &[TableBinding], defaults: &[(&'static str, LogicalType); 4],
) -> Result<()> {
    let context = listing.context;
    let xt_type_projected = kind == SystemRelationId::Columns && listing.projects("xt_type");
    for binding in bindings {
        context.check_cancelled()?;
        let order = column_order(binding, &context.memory)?;
        for (index, (_, ty)) in ordered_columns(binding, defaults, order.as_ref()).enumerate() {
            context.check_cancelled_at(index)?;
            ordinal(index)?;
            validate_pg_type(ty)?;
            if xt_type_projected { ty.validate_type_form()?; }
        }
    }
    Ok(())
}

/// The PostgreSQL type of `ty`, or `text` where no projected column shows it.
fn shown_pg_type(context: &QueryContext, ty: &LogicalType, projected: bool) -> Result<PgType> {
    if !projected { return Ok(PgType::Text); }
    let _scratch = context.memory.reserve(type_scratch_bound(ty)?)?;
    column_pg_type(ty)
}

fn column_record(
    output: &mut CatalogPages<'_>, database: &str, kind: SystemRelationId, column: &ShownColumn<'_>,
) -> Result<Option<ColumnBatch>> {
    match kind {
        SystemRelationId::Columns => schema_column_record(output, database, column),
        SystemRelationId::PgAttribute => attribute_record(output, column),
        _ => Err(catalog_layout()),
    }
}

fn numeric_precision(pg: PgType) -> Option<i32> {
    match pg {
        PgType::Int2 => Some(16),
        PgType::Int4 => Some(32),
        PgType::Int8 => Some(64),
        PgType::Float4 => Some(24),
        PgType::Float8 => Some(53),
        _ => None,
    }
}

fn numeric_scale(pg: PgType) -> Option<i32> {
    matches!(pg, PgType::Int2 | PgType::Int4 | PgType::Int8).then_some(0)
}

fn optional_i32(value: Option<i32>) -> Cell<'static> { value.map_or(Cell::Null, Cell::I32) }

fn schema_column_record(output: &mut CatalogPages<'_>, database: &str, column: &ShownColumn<'_>) -> Result<Option<ColumnBatch>> {
    let &ShownColumn { binding, name, ty, ordinal, pg } = column;
    let precision = numeric_precision(pg);
    record!(output, [
        ("table_catalog", Cell::Str(database)),
        ("table_schema", Cell::Str(&binding.name.table.schema)),
        ("table_name", Cell::Str(&binding.name.table.table)),
        ("column_name", Cell::Str(name)),
        ("data_type", Cell::Str(pg.data_type())),
        ("udt_schema", Cell::Str("pg_catalog")),
        ("udt_name", Cell::Str(pg.descriptor().name)),
        ("ordinal_position", Cell::I32(ordinal)),
        ("column_default", Cell::Null),
        ("is_nullable", Cell::Str(if column_nullable(ty) { "YES" } else { "NO" })),
        ("is_identity", Cell::Str("NO")),
        ("is_generated", Cell::Str("NEVER")),
        ("numeric_precision", optional_i32(precision)),
        ("numeric_precision_radix", optional_i32(precision.map(|_| 2))),
        ("numeric_scale", optional_i32(numeric_scale(pg))),
        ("xt_type", Cell::Type(ty)),
    ])
}

fn attribute_record(output: &mut CatalogPages<'_>, column: &ShownColumn<'_>) -> Result<Option<ColumnBatch>> {
    let descriptor = column.pg.descriptor();
    record!(output, [
        ("attrelid", Cell::I32(table_oid(column.binding.oid, &column.binding.name.table))),
        ("attname", Cell::Str(column.name)),
        ("atttypid", Cell::I32(descriptor.oid)),
        ("attlen", Cell::I32(i32::from(descriptor.length))),
        ("attnum", Cell::I32(column.ordinal)),
        ("attisdropped", Cell::Bool(false)),
        ("attnotnull", Cell::Bool(false)),
        ("atttypmod", Cell::I32(-1)),
        ("attidentity", Cell::Str("")),
        ("attgenerated", Cell::Str("")),
        ("attcompression", Cell::Str("")),
    ])
}

/// The access methods of `pg_am`: oid, name, handler and type.
const ACCESS_METHODS: [(i32, &str, &str, &str); 3] = [
    (2, "heap", "heap_tableam_handler", "t"),
    (403, "btree", "bthandler", "i"),
    (405, "hash", "hashhandler", "i"),
];

/// The relations whose rows no table of the reader decides.
fn built_in_pages<'a>(listing: &'a CatalogListing<'a>, kind: SystemRelationId) -> Result<Pages<'a>> {
    Ok(match kind {
        SystemRelationId::PgType => record_pages(listing, PgType::ALL.iter().copied(), type_record),
        SystemRelationId::PgProc => record_pages(listing, rtdb_lang::pg_catalog::PROCEDURES.iter().copied(), procedure_record),
        SystemRelationId::PgDatabase => record_pages(listing, listing.context.catalog.database_names(), database_record),
        SystemRelationId::PgSettings => record_pages(listing, std::iter::once(("max_index_keys", "32")), setting_record),
        SystemRelationId::PgRange => record_pages(listing, std::iter::once(()), |output, ()| range_record(output)),
        SystemRelationId::PgAm => record_pages(listing, ACCESS_METHODS.into_iter(), access_method_record),
        _ => return Err(catalog_layout()),
    })
}

/// PostgreSQL writes the absence of a related type as oid zero.
fn oid_or_zero(oid: Option<i32>) -> Cell<'static> { Cell::I32(oid.unwrap_or(0)) }

fn text_or_empty(text: Option<&'static str>) -> Cell<'static> { Cell::Str(text.unwrap_or("")) }

fn type_record(output: &mut CatalogPages<'_>, ty: PgType) -> Result<Option<ColumnBatch>> {
    let descriptor = ty.descriptor();
    record!(output, [
        ("oid", Cell::I32(descriptor.oid)),
        ("typname", Cell::Str(descriptor.name)),
        ("typnamespace", Cell::I32(BuiltInSchema::PgCatalog.oid() as i32)),
        ("typowner", Cell::I32(name_oid("rtdb"))),
        ("typtype", Cell::Str("b")),
        ("typcategory", Cell::Char(descriptor.category)),
        ("typbasetype", Cell::I32(0)),
        ("typnotnull", Cell::Bool(false)),
        ("typtypmod", Cell::I32(-1)),
        ("typrelid", Cell::I32(0)),
        ("typelem", oid_or_zero(descriptor.element_oid)),
        ("typarray", oid_or_zero(descriptor.array_oid)),
        ("typsend", Cell::Str(descriptor.send)),
        ("typreceive", Cell::Str(descriptor.receive)),
        ("typinput", text_or_empty(descriptor.input)),
        ("typoutput", text_or_empty(descriptor.output)),
    ])
}

fn procedure_record(output: &mut CatalogPages<'_>, name: &str) -> Result<Option<ColumnBatch>> {
    record!(output, [
        ("oid", Cell::I32(name_oid(name))),
        ("proname", Cell::Str(name)),
        ("pronamespace", Cell::I32(BuiltInSchema::PgCatalog.oid() as i32)),
    ])
}

fn database_record(output: &mut CatalogPages<'_>, database: &str) -> Result<Option<ColumnBatch>> {
    record!(output, [
        ("oid", Cell::I32(name_oid(database))),
        ("datname", Cell::Str(database)),
        ("datallowconn", Cell::Bool(true)),
        ("datistemplate", Cell::Bool(false)),
        ("datcollate", Cell::Str("C")),
    ])
}

fn setting_record(output: &mut CatalogPages<'_>, (name, setting): (&str, &str)) -> Result<Option<ColumnBatch>> {
    record!(output, [("name", Cell::Str(name)), ("setting", Cell::Str(setting))])
}

fn range_record(output: &mut CatalogPages<'_>) -> Result<Option<ColumnBatch>> {
    record!(output, [
        ("rngtypid", Cell::I32(3910)),
        ("rngsubtype", Cell::I32(1184)),
        ("rngmultitypid", Cell::I32(4534)),
        ("rngcollation", Cell::I32(0)),
        ("rngsubopc", Cell::I32(3127)),
        ("rngcanonical", Cell::Str("")),
        ("rngsubdiff", Cell::Str("tstzrange_subdiff")),
    ])
}

fn access_method_record(
    output: &mut CatalogPages<'_>, (oid, name, handler, ty): (i32, &str, &str, &str),
) -> Result<Option<ColumnBatch>> {
    record!(output, [
        ("oid", Cell::I32(oid)),
        ("amname", Cell::Str(name)),
        ("amhandler", Cell::Str(handler)),
        ("amtype", Cell::Str(ty)),
    ])
}

/// The sampled series that carry no tag of another database.
fn metric_pages<'a>(listing: &'a CatalogListing<'a>, kind: SystemRelationId) -> Pages<'a> {
    Box::pin(async_stream::try_stream! {
        let CatalogListing { context, metrics, .. } = listing;
        let mut output = listing.output();
        match kind {
            SystemRelationId::MetricsTimers | SystemRelationId::MetricsGauges | SystemRelationId::MetricsCounters => {
                let metrics = metrics.as_ref().ok_or_else(|| invalid(crate::errors::CATALOG_RUNTIME, "Telemetry snapshot is absent"))?;
                for (index, metric) in metrics.rows().iter().enumerate() {
                    context.check_cancelled_at(index)?;
                    if metric.database_tag().is_some_and(|name| name != context.catalog.default_database.as_str()) {
                        continue;
                    }
                    if let Some(page) = metric_record(&mut output, kind, metric)? { yield page; }
                }
            }
            _ => Err(catalog_layout())?,
        }
        if let Some(page) = output.finish()? { yield page; }
    })
}

fn index_pages<'a>(listing: &'a CatalogListing<'a>) -> Result<Pages<'a>> {
    let context = listing.context;
    let declarations = newest_declarations(context, listing.database())?;
    Ok(record_pages(listing, declarations.into_values().enumerate(), move |output, (index, declaration)| {
        context.check_cancelled_at(index)?;
        index_record(output, context, &declaration)
    }))
}

/// The newest declaration of each index on a table that the reader may name, by table and index name.
fn newest_declarations(context: &QueryContext, database: &str) -> Result<BTreeMap<(TableRef, String), IndexDeclaration>> {
    let mut declarations = BTreeMap::new();
    for declaration in context.catalog.database(database)?.index_declarations() {
        if !context.catalog.discloses_table(database, &declaration.table)? { continue; }
        let key = (declaration.table.clone(), declaration.name.clone());
        let existing: &mut IndexDeclaration = declarations.entry(key).or_insert_with(|| declaration.clone());
        if catalog_relation_w45_step::supersedes(existing.generation, declaration.generation) { *existing = declaration; }
    }
    Ok(declarations)
}

fn index_record(output: &mut CatalogPages<'_>, context: &QueryContext, declaration: &IndexDeclaration) -> Result<Option<ColumnBatch>> {
    let options = match context.side_indexes().spec(&declaration.kind) {
        Some(codec) => codec.render(&declaration.spec)?,
        None => BTreeMap::new(),
    };
    let table_name = declaration.table.schema_and_table();
    record!(output, [
        ("table", Cell::Str(&table_name)),
        ("name", Cell::Str(&declaration.name)),
        ("kind", Cell::Str(declaration.kind.as_str())),
        ("columns", Cell::Strings(&declaration.columns)),
        ("partition_columns", Cell::Strings(&declaration.partition_columns)),
        ("generation", Cell::I64(catalog_relation_w45_step::shown_generation(declaration.generation))),
        ("options", Cell::Tags(&options)),
    ])
}

/// The relations that read what the partitions store.
fn inventory_pages<'a>(listing: &'a CatalogListing<'a>, kind: SystemRelationId) -> Result<Pages<'a>> {
    match kind {
        SystemRelationId::LiveTrieArtefacts => artefact_pages(listing),
        SystemRelationId::LiveTables => Ok(live_table_pages(listing)),
        SystemRelationId::LiveColumns => Ok(live_column_pages(listing)),
        SystemRelationId::TrieStats => Ok(trie_pages(listing)),
        _ => Err(catalog_layout()),
    }
}

fn artefact_pages<'a>(listing: &'a CatalogListing<'a>) -> Result<Pages<'a>> {
    let database = listing.context.catalog.database(listing.database())?;
    let (files, inventory) = artefact_inventory(listing.context, database.snapshots(), listing.physical_tables())?;
    Ok(record_pages(listing, files.into_iter(), move |output, file| {
        let _charged = &inventory;
        artefact_record(output, database, file)
    }))
}

fn artefact_record(
    output: &mut CatalogPages<'_>, database: &DatabaseSnapshot, ((table, object), (historical, owner, artefact)): ArtefactFile<'_>,
) -> Result<Option<ColumnBatch>> {
    let definition = definition_name(database, table, artefact);
    record!(output, [
        ("schema_name", Cell::Str(&table.schema)),
        ("table_name", Cell::Str(&table.table)),
        ("object_key", Cell::Str(&object)),
        ("owner", Cell::Str(&owner)),
        ("kind", Cell::Str(artefact.kind())),
        ("definition_name", definition.as_deref().map_or(Cell::Null, Cell::Str)),
        ("generation", Cell::I64(artefact.definition_version())),
        ("format", Cell::Str(artefact.encoding())),
        ("historical", Cell::Bool(historical)),
        ("file_size", artefact.file_size.map_or(Cell::Null, Cell::I64)),
    ])
}

/// The name of the index whose declaration defines `artefact`.
fn definition_name(database: &DatabaseSnapshot, table: &TableRef, artefact: &ArtefactRecord) -> Option<String> {
    database.snapshots().find_map(|snapshot| {
        snapshot.table_catalog().table_index_declarations(table)
            .find(|declaration| catalog_relation_w45_step::defines(
                declaration.kind.as_str() == artefact.kind(), declaration.generation, artefact.definition_version(),
            ))
            .map(|declaration| declaration.name.clone())
    })
}

/// The partitions whose rows count together: all shares of a shared database, and each partition of another one alone.
fn live_groups(database: &DatabaseSnapshot) -> Vec<Vec<&Snapshot>> {
    if database.is_shared() {
        vec![database.listed_partitions()]
    } else {
        database.snapshots().map(|partition| vec![partition]).collect()
    }
}

fn live_rows(group: &[&Snapshot], table: &TableRef) -> i64 {
    group.iter().copied().flat_map(|partition| partition.iter_segments(table)).map(|segment| i64::from(segment.row_count())).sum()
}

fn live_table_pages<'a>(listing: &'a CatalogListing<'a>) -> Pages<'a> {
    Box::pin(async_stream::try_stream! {
        let database = listing.context.catalog.database(listing.database())?;
        let mut output = listing.output();
        for group in live_groups(database) {
            for (index, table) in listing.physical_tables().enumerate() {
                listing.context.check_cancelled_at(index)?;
                let count = live_rows(&group, table);
                if count == 0 { continue; }
                if let Some(page) = record!(output, [
                    ("schema_name", Cell::Str(&table.schema)),
                    ("table_name", Cell::Str(&table.table)),
                    ("row_count", Cell::I64(count)),
                ])? { yield page; }
            }
        }
        if let Some(page) = output.finish()? { yield page; }
    })
}

/// The column types of each live segment of `table` that has rows.
fn live_column_types<'a>(snapshot: &'a Snapshot, table: &'a TableRef) -> impl Iterator<Item = &'a StructFields<LogicalType>> + Send {
    snapshot.iter_segments(table).filter(|segment| segment.row_count() > 0).map(|segment| segment.column_types())
}

fn validate_live_types(listing: &CatalogListing<'_>, snapshots: &[&Snapshot]) -> Result<()> {
    if !listing.projects("col_type") { return Ok(()); }
    for snapshot in snapshots.iter().copied() {
        for (index, table) in listing.physical_tables().enumerate() {
            listing.context.check_cancelled_at(index)?;
            for types in live_column_types(snapshot, table) {
                for (index, ty) in types.values().enumerate() {
                    listing.context.check_cancelled_at(index)?;
                    ty.validate_type_form()?;
                }
            }
        }
    }
    Ok(())
}

/// The columns of the live segments. Every shown type is checked before the first page is built.
fn live_column_pages<'a>(listing: &'a CatalogListing<'a>) -> Pages<'a> {
    Box::pin(async_stream::try_stream! {
        let snapshots = listing.context.catalog.database(listing.database())?.listed_partitions();
        validate_live_types(listing, &snapshots)?;
        let mut output = listing.output();
        for snapshot in snapshots.iter().copied() {
            for (index, table) in listing.physical_tables().enumerate() {
                listing.context.check_cancelled_at(index)?;
                for types in live_column_types(snapshot, table) {
                    for (column, ty) in types {
                        if let Some(page) = live_column_record(&mut output, table, column, ty)? { yield page; }
                    }
                }
            }
        }
        if let Some(page) = output.finish()? { yield page; }
    })
}

fn live_column_record(output: &mut CatalogPages<'_>, table: &TableRef, column: &str, ty: &LogicalType) -> Result<Option<ColumnBatch>> {
    record!(output, [
        ("schema_name", Cell::Str(&table.schema)),
        ("table_name", Cell::Str(&table.table)),
        ("col_name", Cell::Str(column)),
        ("col_type", Cell::Type(ty)),
    ])
}

fn validate_trie_levels(listing: &CatalogListing<'_>, database: &DatabaseSnapshot) -> Result<()> {
    if !listing.projects("level") { return Ok(()); }
    for snapshot in database.snapshots() {
        for (index, table) in listing.physical_tables().enumerate() {
            listing.context.check_cancelled_at(index)?;
            for (index, trie) in snapshot.trie_catalog().iter_tries(table).enumerate() {
                listing.context.check_cancelled_at(index)?;
                trie_level(trie)?;
            }
        }
    }
    Ok(())
}

/// The files that hold each table's rows. Every shown level is checked before the first page is built.
fn trie_pages<'a>(listing: &'a CatalogListing<'a>) -> Pages<'a> {
    Box::pin(async_stream::try_stream! {
        let database = listing.context.catalog.database(listing.database())?;
        validate_trie_levels(listing, database)?;
        let mut output = listing.output();
        for snapshot in database.snapshots() {
            for (index, table) in listing.physical_tables().enumerate() {
                listing.context.check_cancelled_at(index)?;
                let catalog = snapshot.trie_catalog();
                let count = catalog.iter_tries(table).count();
                if count == 0 { continue; }
                let _inventory = listing.context.memory.reserve(checked(256, scale(count, 4 * std::mem::size_of::<&CatalogTrie>())?)?)?;
                for trie in catalog.current_tries(table) {
                    if let Some(page) = trie_record(&mut output, table, trie)? { yield page; }
                }
            }
        }
        if let Some(page) = output.finish()? { yield page; }
    })
}

/// The schemas that a listing shows: those of the system catalog, `public`, and the schema of each of `tables`, the tables
/// that the reader sees. So every schema that `pg_class` names has its row, and a schema whose tables are all hidden is
/// not disclosed.
fn namespaces<'a>(system_catalog: &SystemCatalog, tables: impl Iterator<Item = &'a TableRef>) -> BTreeSet<&'a str> {
    let mut schemas: BTreeSet<&'a str> = system_catalog.schemas();
    schemas.insert("public");
    schemas.extend(tables.map(|table| table.schema.as_str()));
    schemas
}

fn visible_table(system_catalog: &SystemCatalog, table: &TableRef) -> bool {
    system_catalog.lookup(table).is_none_or(|spec| spec.schema != "xt")
}

fn column_bindings<'a>(
    context: &QueryContext,
    database: &str,
    tables: impl Iterator<Item = &'a TableRef> + Clone,
) -> Result<CatalogRows<TableBinding>> {
    let count = tables.clone().count();
    let bytes = checked(256, scale(count, std::mem::size_of::<TableBinding>())?)?;
    let mut inventory = context.memory.reserve(bytes)?;
    let mut bindings = Vec::with_capacity(count);
    for table in tables {
        context.check_cancelled()?;
        let (binding, mut grant) = context
            .catalog
            .binding_reserved(database, table, &context.memory)?
            .ok_or_else(|| invalid(crate::errors::MISSING_TABLE, "Enumerated table has no binding"))?;
        let bytes = [
            binding.name.database.capacity(),
            binding.name.table.schema.capacity(),
            binding.name.table.table.capacity(),
            binding.columns.table_bytes_bound().ok_or_else(size_error)?,
        ]
        .into_iter()
        .try_fold(0, checked)?;
        let bytes = binding.columns.iter().try_fold(bytes, |bytes, (name, ty)| {
            checked(bytes, checked(name.capacity(), scale(ty.retained_bytes()?, 4)?)?)
        })?;
        let grant = owned_charge(&mut grant)?;
        grant.settle_to(bytes)?;
        owned_charge(&mut inventory)?.absorb(grant)?;
        bindings.push(binding);
    }
    Ok(CatalogRows::new(bindings, inventory))
}

type CatalogField<'a> = (&'a str, &'a LogicalType);

fn ordinal_order(left: &str, right: &str) -> std::cmp::Ordering {
    right
        .starts_with('_')
        .cmp(&left.starts_with('_'))
        .then_with(|| catalog_name_order(left, right))
}

fn column_order<'a>(
    binding: &'a TableBinding,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<CatalogRows<CatalogField<'a>>>> {
    if [true, false].into_iter().all(|system| {
        binding
            .columns
            .keys()
            .filter(|name| name.starts_with('_') == system)
            .is_sorted_by(|left, right| !catalog_name_order(left, right).is_gt())
    }) {
        return Ok(None);
    }
    let inventory = memory.reserve(checked(
        256,
        scale(binding.columns.len(), std::mem::size_of::<CatalogField<'_>>())?,
    )?)?;
    let mut ordered = binding.columns.iter().map(|(name, ty)| (name.as_str(), ty)).collect::<Vec<_>>();
    ordered.sort_unstable_by(|(left, _), (right, _)| ordinal_order(left, right));
    Ok(Some(CatalogRows::new(ordered, inventory)))
}

fn temporal_defaults() -> [(&'static str, LogicalType); 4] {
    [
        ("_system_from", system_instant_type()),
        ("_system_to", system_instant_type().maybe()),
        ("_valid_from", system_instant_type()),
        ("_valid_to", system_instant_type().maybe()),
    ]
}

fn exposed_column(name: &str, stored: bool) -> bool {
    !stored || SystemColumn::from_name(name).is_none_or(|column| column.addressability() != Addressability::Internal)
}

fn explicit_columns(binding: &TableBinding) -> impl Iterator<Item = CatalogField<'_>> {
    let by_prefix = |system| {
        binding.columns.iter()
            .filter(move |(name, _)| name.starts_with('_') == system)
            .map(|(name, ty)| (name.as_str(), ty))
    };
    by_prefix(true).chain(by_prefix(false))
}

fn ordered_columns<'a>(
    binding: &'a TableBinding,
    defaults: &'a [(&'static str, LogicalType); 4],
    order: Option<&'a CatalogRows<CatalogField<'a>>>,
) -> impl Iterator<Item = CatalogField<'a>> {
    let mut explicit = explicit_columns(binding);
    let mut sorted = order.into_iter().flat_map(|order| order.rows().iter().copied());
    let has_defaults = binding.source().is_stored();
    let mut fields = std::iter::from_fn(move || {
        if order.is_some() {
            sorted.next()
        } else {
            explicit.next()
        }
    })
    .filter(move |(name, _)| exposed_column(name, has_defaults))
    .peekable();
    let mut defaults = defaults
        .iter()
        .filter(move |(name, _)| catalog_relation_step::supply_default(has_defaults, binding.columns.contains_key(*name)))
        .map(|(name, ty)| (*name, ty))
        .peekable();
    std::iter::from_fn(move || match (fields.peek(), defaults.peek()) {
        (Some((field, _)), Some((default, _))) if ordinal_order(default, field).is_lt() => defaults.next(),
        (Some(_), _) => fields.next(),
        (None, _) => defaults.next(),
    })
}

fn ordinal(index: usize) -> Result<i32> {
    catalog_relation_step::ordinal_number(index).ok_or_else(size_error)
}

fn column_pg_type(ty: &LogicalType) -> Result<PgType> {
    Ok(match PgType::from_logical(ty)? {
        PgType::Default => PgType::Json,
        PgType::Null => PgType::Text,
        ty => ty,
    })
}

fn column_nullable(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Null | LogicalType::Maybe(_) => true,
        LogicalType::RunEndEncoded { value, .. } => column_nullable(value),
        LogicalType::Union(legs) => legs.iter().any(column_nullable),
        _ => false,
    }
}

fn validate_pg_type(ty: &LogicalType) -> Result<()> {
    match ty {
        LogicalType::Maybe(value) | LogicalType::RunEndEncoded { value, .. } => validate_pg_type(value),
        LogicalType::Union(legs) => legs.iter().try_for_each(validate_pg_type),
        LogicalType::Scalar(ScalarType::I8 | ScalarType::U8 | ScalarType::F16) => Err(Anomaly::from_code(
            rtdb_value::errors::UNSUPPORTED_NUMERIC_WIDTH,
            "PostgreSQL has no mapping for this numeric width",
        )),
        _ => Ok(()),
    }
}

type ArtefactFiles<'a> = BTreeMap<(&'a TableRef, String), (bool, String, &'a ArtefactRecord)>;
/// One entry of [`ArtefactFiles`].
type ArtefactFile<'a> = ((&'a TableRef, String), (bool, String, &'a ArtefactRecord));

fn record_artefact<'a>(files: &mut ArtefactFiles<'a>, inventory: &mut Arc<MemoryReservation>, table: &'a TableRef,
    object: String, owner: String, historical: bool, artefact: &'a ArtefactRecord) -> Result<()> {
    if artefact.file_size.is_some_and(|size| size < 0) {
        return Err(invalid(crate::errors::ARTEFACT_SIZE, "A published artefact has a negative file size"));
    }
    let key_bytes = checked(object.capacity(), owner.capacity())?;
    match files.entry((table, object)) {
        Entry::Vacant(file) => {
            owned_charge(inventory)?.extend(checked(256, key_bytes)?)?;
            file.insert((historical, owner, artefact));
        }
        Entry::Occupied(mut file) => match (file.get().2.file_size, artefact.file_size) {
            (Some(first), Some(next)) if catalog_relation_step::size_conflict(first, next) => {
                return Err(invalid(crate::errors::ARTEFACT_SIZE, "Published sizes disagree for one artefact"));
            }
            (None, Some(_)) => {
                file.insert((historical, owner, artefact));
            }
            _ => {}
        },
    }
    Ok(())
}

fn artefact_inventory<'a>(
    context: &QueryContext,
    snapshots: impl Iterator<Item = &'a Snapshot>,
    tables: impl Iterator<Item = &'a TableRef> + Clone,
) -> Result<(ArtefactFiles<'a>, Arc<MemoryReservation>)> {
    let mut inventory = context.memory.reserve(1024)?;
    let mut files = BTreeMap::new();
    for snapshot in snapshots {
        for (index, table) in tables.clone().enumerate() {
            context.check_cancelled_at(index)?;
            if snapshot.table_entry(table).is_none() { continue; }
            for (index, trie) in snapshot.trie_catalog().iter_tries(table).enumerate() {
                context.check_cancelled_at(index)?;
                let historical = trie.key.recency().is_some();
                for (artefact, published) in trie.derived_files() {
                    context.check_cancelled()?;
                    let names = [
                        published.key.as_str().len(),
                        trie.key.part().len(),
                        artefact.kind().len(),
                        artefact.encoding().len(),
                    ]
                    .into_iter()
                    .try_fold(0, checked)?;
                    let names = artefact.pack_members.iter().try_fold(names, |n, member| checked(n, member.len()))?;
                    let _key_scratch = context.memory.reserve(catalog_relation_step::key_scratch(names).ok_or_else(size_error)?)?;
                    let object = published.key.as_str().to_owned();
                    let owner = rtdb_format::table_keys::artefact_owner(&trie.key, artefact)?.to_string();
                    record_artefact(&mut files, &mut inventory, table, object, owner, historical, artefact)?;
                }
            }
        }
    }
    Ok((files, inventory))
}

fn trie_level(trie: &CatalogTrie) -> Result<i32> {
    i32::try_from(trie.key.level()).map_err(|_| size_error())
}

fn trie_record(output: &mut CatalogPages<'_>, table: &TableRef, trie: &CatalogTrie) -> Result<Option<ColumnBatch>> {
    let metadata = trie.metadata.as_ref().filter(|metadata| metadata.temporal_metadata.is_some());
    let temporal = metadata.and_then(|metadata| metadata.temporal_metadata.as_ref());
    record!(output, [
        ("schema_name", Cell::Str(&table.schema)),
        ("table_name", Cell::Str(&table.table)),
        ("trie_key", Cell::TrieKey(&trie.key)),
        ("level", Cell::I32(trie_level(trie)?)),
        ("recency", trie.key.recency().map_or(Cell::Null, |date| Cell::Date(date.epoch_day() as i32))),
        ("trie_state", Cell::Str("live")),
        ("data_file_size", Cell::I64(trie.data_file_size)),
        ("row_count", metadata.map(|metadata| Cell::I64(metadata.row_count.unwrap_or_default())).unwrap_or(Cell::Null)),
        ("temporal_metadata", temporal.map_or(Cell::Null, Cell::Temporal)),
    ])
}

fn metric_record(
    output: &mut CatalogPages<'_>,
    table: SystemRelationId,
    metric: &CatalogMetric,
) -> Result<Option<ColumnBatch>> {
    let name = metric.name();
    let tags = metric.tags();
    match (table, metric) {
        (
            SystemRelationId::MetricsTimers,
            CatalogMetric::Timer { count, mean_ns, max_ns, p75_ns, p95_ns, p99_ns, p999_ns, .. },
        ) => {
            let duration = |value: &Option<i64>| value.map_or(Cell::Null, Cell::Duration);
            record!(output, [
                ("name", Cell::Str(name)),
                ("tags", Cell::Tags(tags)),
                ("count", Cell::I64(*count)),
                ("mean_time", duration(mean_ns)),
                ("max_time", duration(max_ns)),
                ("p75_time", duration(p75_ns)),
                ("p95_time", duration(p95_ns)),
                ("p99_time", duration(p99_ns)),
                ("p999_time", duration(p999_ns)),
            ])
        }
        (SystemRelationId::MetricsGauges, CatalogMetric::Gauge { value, .. }) => {
            record!(output, [("name", Cell::Str(name)), ("tags", Cell::Tags(tags)), ("value", Cell::F64(*value))])
        }
        (SystemRelationId::MetricsCounters, CatalogMetric::Counter { count, .. }) => {
            record!(output, [("name", Cell::Str(name)), ("tags", Cell::Tags(tags)), ("count", Cell::F64(*count))])
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::{CatalogSnapshot, DatabaseSnapshot, QueryOptions};
    use rtdb_unit_store::cache::BufferPool;
    use tokio_util::sync::CancellationToken;

    fn test_context(batch_rows: usize, memory: usize) -> Arc<QueryContext> {
        let database = DatabaseSnapshot::without_partitions(
            Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
            crate::open_source,
        );
        let catalog = CatalogSnapshot::new("rtdb", BTreeMap::from([("rtdb".into(), database)])).unwrap();
        let options = QueryOptions { batch_rows, ..Default::default() };
        QueryContext::new(catalog, MemoryBudget::new(memory), rtdb_value::timestamp::Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Unrestricted, options, &CancellationToken::new()).unwrap()
    }

    fn system_scan(schema: &str, table: &str, projection: &[&str]) -> (Scan, SystemRelationId) {
        let spec = SystemCatalog::rtdb().lookup(&TableRef::new(schema, table)).unwrap();
        let binding = spec.binding("rtdb");
        let mut binder = rtdb_plan::Binder::default();
        let columns = projection.iter().map(|&name| binder.field(name, None, binding.columns[name].clone()).unwrap()).collect();
        (
            Scan {
                table: binding,
                columns,
                valid_time: rtdb_plan::TemporalFilter::Default,
                system_time: rtdb_plan::TemporalFilter::Default,
                predicates: vec![],
                access: rtdb_plan::ScanAccess::default(),
                clamp_valid_time: false,
                nullness: Default::default(),
                includes_expired: false,
            },
            spec.id,
        )
    }

    #[test]
    fn column_ordinals_merge_temporal_defaults_with_borrowed_fields() {
        let i32_type = LogicalType::Scalar(ScalarType::I32);
        let defaults = temporal_defaults();
        let mut binding = TableBinding::new(
            rtdb_plan::QualifiedTable { database: "rtdb".into(), table: TableRef::new("public", "events") },
            None,
            [
                ("z".into(), i32_type.clone()),
                ("A".into(), i32_type.clone()),
                ("_valid_to".into(), i32_type.clone()),
                ("_alpha".into(), i32_type.clone()),
            ]
            .into(),
        );
        let memory = MemoryBudget::new(1 << 16);
        let expected = ["_alpha", "_system_from", "_system_to", "_valid_from", "_valid_to", "A", "z"];
        let order = column_order(&binding, &memory).unwrap();
        assert!(order.is_some());
        let fields = ordered_columns(&binding, &defaults, order.as_ref()).collect::<Vec<_>>();
        assert_eq!(fields.iter().map(|(name, _)| *name).collect::<Vec<_>>(), expected);
        assert!(column_nullable(fields[2].1));
        assert_eq!(fields[4].1, &i32_type);
        drop(fields);
        drop(order);

        binding.columns.sort_unstable_by(|left, _, right, _| left.cmp(right));
        let order = column_order(&binding, &memory).unwrap();
        assert!(order.is_none());
        let names = ordered_columns(&binding, &defaults, order.as_ref()).map(|(name, _)| name).collect::<Vec<_>>();
        assert_eq!(names, expected);
    }

    #[test]
    fn catalog_columns_append_only_projected_cells() {
        let (scan, _) = system_scan("pg_catalog", "pg_namespace", &["oid"]);
        let context = test_context(16, 1 << 16);
        let mut columns = CatalogColumns::new(&scan, &context.memory).unwrap();
        columns
            .push(|name| match name {
                "oid" => Ok(Cell::I32(7)),
                _ => Err(invalid(crate::errors::CATALOG_LAYOUT, "Catalog value differs from its Arrow field")),
            })
            .unwrap();
        let page = columns.finish().unwrap();
        let Column::Arrow { array, field, .. } = &page.columns[0] else { panic!("expected Arrow column") };
        assert!(!field.is_nullable());
        assert_eq!(array.as_any().downcast_ref::<arrow_array::Int32Array>().unwrap().values().as_ref(), &[7]);
    }

    #[tokio::test]
    async fn catalog_pages_are_built_on_demand_and_release_independently() {
        let context = test_context(2, 1 << 16);
        let baseline = context.memory.used_bytes();
        let (scan, id) = system_scan("pg_catalog", "pg_namespace", &["oid", "nspacl"]);
        let mut pages = Box::pin(catalog_pages(scan, id, Arc::clone(&context)));
        let first = pages.next().await.unwrap().unwrap();
        let first_bytes = context.memory.used_bytes();
        assert!(first_bytes > baseline);
        assert_eq!(first.len, 2);
        let Column::Arrow { array, field, .. } = &first.columns[0] else { panic!("expected Arrow column") };
        assert!(!field.is_nullable());
        assert_eq!(
            array.as_any().downcast_ref::<arrow_array::Int32Array>().unwrap().values().as_ref(),
            &[BuiltInSchema::InformationSchema.oid() as i32, BuiltInSchema::PgCatalog.oid() as i32]
        );
        let Column::Arrow { array, field, .. } = &first.columns[1] else { panic!("expected Arrow column") };
        assert!(field.is_nullable());
        assert_eq!(array.logical_null_count(), first.len);

        let second = pages.next().await.unwrap().unwrap();
        assert_eq!(second.len, 2);
        assert!(context.memory.used_bytes() > first_bytes);
        drop(second);
        assert_eq!(context.memory.used_bytes(), first_bytes);
        assert!(pages.next().await.is_none());
        drop(first);
        assert_eq!(context.memory.used_bytes(), baseline);
    }

    #[tokio::test]
    async fn table_names_fit_without_funding_logical_bindings() {
        let context = test_context(1, 1 << 16);
        let (scan, id) = system_scan("information_schema", "tables", &["table_name"]);
        let mut pages = Box::pin(catalog_pages(scan, id, context));
        let page = pages.next().await.unwrap().unwrap();
        let Column::Arrow { array, .. } = &page.columns[0] else { panic!("expected Arrow column") };
        assert_eq!(array.as_any().downcast_ref::<arrow_array::StringArray>().unwrap().value(0), "columns");
    }

    #[tokio::test]
    async fn catalog_pages_cover_zero_columns_and_empty_input() {
        let context = test_context(3, 1 << 16);
        let (scan, id) = system_scan("pg_catalog", "pg_namespace", &[]);
        let mut rows = Box::pin(catalog_pages(scan, id, Arc::clone(&context)));
        for count in [3, 1] {
            let page = rows.next().await.unwrap().unwrap();
            assert!(page.columns.is_empty());
            assert_eq!(page.len, count);
        }
        assert!(rows.next().await.is_none());
        let (scan, id) = system_scan("pg_catalog", "pg_description", &["description"]);
        let mut empty = Box::pin(catalog_pages(scan, id, context));
        assert!(empty.next().await.is_none());
    }

    #[tokio::test]
    async fn xt_indexes_lists_only_activated_declarations_from_the_admitted_cut() {
        use rtdb_fold_persisted::{
            HeadState, catalog::PageCache, history::DbHead, meta::BranchTable, read::read,
        };
        use rtdb_schema_vocab::index_declaration::{IndexDeclaration, IndexSpec, KindId};
        use rtdb_plan::{AccessClaim, ClaimContext, ClaimProvider};
        use rtdb_value::{coord::{Cut, SpaceId, TimedCut}, timestamp::Timestamp};

        struct SpecCodec;
        impl IndexSpec for SpecCodec {
            fn kind(&self) -> KindId { KindId::literal("search") }
            fn validate(&self, _: &TableRef, _: &str, _: &[String], _: &[String], _: &BTreeMap<String, rtdb_value::value::Value>) -> Result<Vec<u8>> { Ok(Vec::new()) }
            fn render(&self, spec: &[u8]) -> Result<BTreeMap<String, String>> {
                Ok(BTreeMap::from([("analyzer".into(), String::from_utf8_lossy(spec).into_owned())]))
            }
        }
        struct Claims;
        impl ClaimProvider for Claims {
            fn kind(&self) -> KindId { KindId::literal("search") }
            fn propose(&self, _: &ClaimContext<'_>) -> Vec<AccessClaim> { Vec::new() }
        }
        struct Reader;
        #[async_trait]
        impl rtdb_plan::index_read::IndexReader for Reader {
            fn kind(&self) -> KindId { KindId::literal("search") }
            async fn read(&self, _: &AccessClaim, _: &IndexDeclaration, _: &rtdb_plan::index_read::PartitionReadContext<'_>) -> Result<rtdb_plan::index_read::IndexAnswer> {
                unreachable!("catalog tests do not execute scans")
            }
        }
        let declaration = IndexDeclaration {
            table: TableRef::new("public", "docs"),
            name: "docs_body".into(),
            kind: KindId::literal("search"),
            columns: vec!["body".into()],
            partition_columns: vec![],
            generation: 11,
            spec: b"simple".to_vec(),
        };
        let staged = IndexDeclaration { name: "docs_pending".into(), ..declaration.clone() };
        let memory = MemoryBudget::new(1 << 20);
        let units: Arc<rtdb_unit_store::unit_store::UnitStore> = rtdb_unit_store::memory::writer();
        let cut = TimedCut { basis: Cut::new([1; 16], 11), system_time: Timestamp(11) };
        let head = HeadState::empty(
            SpaceId([1; 32]), DbHead::genesis([1; 16]), &units, PageCache::new(memory),
            Default::default(), rtdb_keys::memory::lineage_keys(),
        );
        let definition = BranchTable {
            side_indexes: BTreeMap::from([(declaration.name.clone(), declaration.clone())]),
            staged_side_indexes: BTreeMap::from([(
                staged.name.clone(), rtdb_fold_persisted::side_index_stage::SideIndexStage::new(staged, b"builder".to_vec(), 30),
            )]),
            ..BranchTable::default()
        };
        let meta = head.meta.advance(cut).unwrap().define(declaration.table, definition, Timestamp::MIN).unwrap();
        let head = head.with_meta(Arc::new(meta));
        let pool = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let database = DatabaseSnapshot::from_read(read(&head, None, cut).unwrap(), pool, crate::open_source);
        let catalog = CatalogSnapshot::new("rtdb", BTreeMap::from([("rtdb".into(), database)])).unwrap();
        let registry = Arc::new(
            crate::SideIndexes::new([rtdb_plan::index_read::SideIndexPlugin {
                spec: Arc::new(SpecCodec),
                claims: Arc::new(Claims),
                reader: Arc::new(Reader),
            }])
            .unwrap(),
        );
        let cancellation = CancellationToken::new();
        let host = crate::QueryHost { side_indexes: registry, ..crate::QueryHost::detached() };
        let context = QueryContext::hosted(catalog, host, crate::Observation::unobserved(), crate::ReadSettings::at(rtdb_value::timestamp::Timestamp(0), "UTC", crate::Asker::nobody(), rtdb_domain::scope::ScopeFilter::Unrestricted, crate::DeliveryGuard::Unguarded(crate::Unguarded::Internal)), MemoryBudget::new(1 << 20), QueryOptions::default(), &cancellation, &cancellation)
            .unwrap();
        let (scan, id) = system_scan("xt", "indexes", &["table", "name", "kind", "generation"]);
        let mut pages = Box::pin(catalog_pages(scan, id, context));
        let page = pages.next().await.unwrap().unwrap();
        assert_eq!(page.len, 1);
        let Column::Arrow { array, .. } = &page.columns[0] else { panic!("expected Arrow column") };
        assert_eq!(array.as_any().downcast_ref::<arrow_array::StringArray>().unwrap().value(0), "public/docs");
        let Column::Arrow { array, .. } = &page.columns[1] else { panic!("expected Arrow column") };
        assert_eq!(array.as_any().downcast_ref::<arrow_array::StringArray>().unwrap().value(0), "docs_body");
        let Column::Arrow { array, .. } = &page.columns[2] else { panic!("expected Arrow column") };
        assert_eq!(array.as_any().downcast_ref::<arrow_array::StringArray>().unwrap().value(0), "search");
        let Column::Arrow { array, .. } = &page.columns[3] else { panic!("expected Arrow column") };
        assert_eq!(array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap().value(0), 11);
        assert!(pages.next().await.is_none());
    }
}
