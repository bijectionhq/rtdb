use std::{collections::BTreeMap, sync::Arc};
use arrow_array::RecordBatch;
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, Schema, UnionFields, UnionMode};
use rtdb_budget::credit::Credit;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{
    FundedBatch, FundedBooleanBuilder, FundedBufferBuilder, FundedColumn, FundedColumnBuilder,
    FundedInt16Builder, FundedInt32Builder, FundedInt64Builder, FundedList32Builder,
    FundedMapBuilder, FundedNullBufferBuilder, FundedStringBuilder, FundedUInt32Builder,
    OwnedBatch, to_field,
};
use rtdb_eval::evaluate;
use rtdb_lang::{CatalogNamesAdapter, NeverCancelled};
use rtdb_plan::Expr;
use rtdb_value::{error::Result, value::Value};
use serde::Deserialize;
use tokio_util::sync::CancellationToken;
use crate::{arrow::arrow_error, statement::{CursorHandle, SessionHandle}};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub kind: u32,
    #[serde(default)] pub depth: u32,
    pub catalog: Option<String>, pub schema: Option<String>, pub table: Option<String>, pub column: Option<String>,
    pub table_types: Option<Vec<String>>, pub info_codes: Option<Vec<u32>>,
}

pub(crate) fn open(session: &Arc<SessionHandle>, token: CancellationToken, request: Request) -> Result<Arc<CursorHandle>> {
    if token.is_cancelled() { return Err(crate::cancelled()); }
    let region = Arc::clone(&session.region);
    let session_handle = Arc::clone(session);
    let query_token = token.clone();
    let batch = session.region.run(move || async move {
        let mut session_state = session_handle.state.lock().await;
        session_state.state().revalidate().await?;
        let memory = region.memory();
        match request.kind {
            0 => info(request.info_codes.as_deref(), memory),
            1 => table_types(memory),
            2 | 3 => {
                let context = session_state.query_context_with(&query_token, false).await?;
                if request.kind == 3 {
                    let database = request.catalog.as_deref().unwrap_or_else(|| session_state.state().database());
                    if context.catalog.database(database).is_err() { return empty(Schema::empty(), memory); }
                    let table = request.table.as_deref().ok_or_else(|| crate::invalid("Table schema requires a table name"))?;
                    let tables = context.catalog.tables_reserved(database, memory)?;
                    let binding = tables.rows().iter().find(|binding| binding.name.table.schema == request.schema.as_deref().unwrap_or("public") && binding.name.table.table == table);
                    let bound = binding.map(|binding| binding.columns.iter().try_fold(8192, |bytes, (name, ty)| crate::add(bytes, crate::mul(crate::add(name.len(), ty.retained_bytes()?)?, 16)?))).transpose()?.unwrap_or(8192);
                    let _schema_charge = memory.reserve(bound)?;
                    let fields = binding.map(|binding| binding.columns.iter().map(|(name, ty)| to_field(name, ty)).collect::<Result<Vec<_>>>()).transpose()?.unwrap_or_default();
                    return empty(Schema::new(fields), memory);
                }
                if request.depth > 3 { return Err(crate::invalid("Metadata depth must be ALL, CATALOGS, DB_SCHEMAS or TABLES")); }
                let schema = Arc::new(objects_schema());
                let credit = Credit::new(memory);
                let mut output = Objects::new(&credit)?;
                for database in context.catalog.database_names() {
                    context.check_cancelled()?;
                    if !matches_pattern(database, request.catalog.as_deref(), &context)? { continue; }
                    let tables = context.catalog.tables_reserved(database, memory)?;
                    let schemas_before = output.schema_names.len();
                    if request.depth != 1 {
                        let mut schemas = BTreeMap::<&str, Vec<_>>::new();
                        if request.table_types.as_ref().is_none_or(|types| types.iter().any(|ty| ty == "TABLE")) {
                            for table in tables.rows() {
                                if !matches_pattern(&table.name.table.schema, request.schema.as_deref(), &context)? || !matches_pattern(&table.name.table.table, request.table.as_deref(), &context)? { continue; }
                                schemas.entry(&table.name.table.schema).or_default().push(table);
                            }
                        }
                        for (name, tables) in schemas {
                            let tables_before = output.table_names.len();
                            if request.depth != 2 {
                                for table in tables {
                                    let mut columns = 0;
                                    if request.depth == 0 {
                                        for name in table.columns.keys() {
                                            if matches_pattern(name, request.column.as_deref(), &context)? {
                                                columns += 1;
                                                output.column_names.append_value(name)?;
                                                output.ordinals.append_value(i32::try_from(columns).map_err(|_| crate::invalid("Column count exceeds i32"))?)?;
                                            }
                                        }
                                        if columns == 0 { continue; }
                                    }
                                    output.table_names.append_value(&table.name.table.table)?;
                                    output.table_types.append_value("TABLE")?;
                                    output.table_columns.append((request.depth == 0).then_some(columns))?;
                                }
                            }
                            let count = output.table_names.len() - tables_before;
                            if request.depth == 0 && count == 0 { continue; }
                            output.schema_names.append_value(name)?;
                            output.schema_tables.append((request.depth != 2).then_some(count))?;
                        }
                    }
                    output.catalog_names.append_value(database)?;
                    output.catalog_schemas.append((request.depth != 1).then_some(output.schema_names.len() - schemas_before))?;
                }
                let funded = output.finish(schema)?;
                Ok(OwnedBatch::with_funded_columns(
                    funded.as_record_batch().clone(),
                    Arc::new(memory.empty_reservation()),
                ))
            }
            _ => Err(crate::invalid("Unknown metadata request kind")),
        }
    })?;
    CursorHandle::from_batch(Arc::clone(&session.region), batch, token)
}

fn table_types(memory: &Arc<MemoryBudget>) -> Result<OwnedBatch> {
    let credit = Credit::new(memory);
    let mut builder = FundedStringBuilder::new(&credit);
    builder.append_value("TABLE")?;
    let schema = Arc::new(Schema::new(vec![Field::new("table_type", DataType::Utf8, false)]));
    let funded = FundedBatch::from_columns(schema, vec![builder.finish()?], 1)?;
    Ok(OwnedBatch::with_funded_columns(
        funded.as_record_batch().clone(),
        Arc::new(memory.empty_reservation()),
    ))
}

fn matches_pattern(value: &str, pattern: Option<&str>, context: &rtdb_query::QueryContext) -> Result<bool> {
    let Some(pattern) = pattern else { return Ok(true); };
    let _scratch = context.memory.reserve(crate::add(65_536, crate::mul(crate::add(value.len(), pattern.len())?, 256)?)?)?;
    let scope = rtdb_budget::allocation::AllocationScope::new(&context.memory)?;
    let expr = Expr::Like { expr: Box::new(Expr::Literal(Value::Utf8(value.into()))), pattern: Box::new(Expr::Literal(Value::Utf8(pattern.into()))), escape: Some('\\'), case_insensitive: false, negated: false };
    let names = CatalogNamesAdapter { catalog: Some(&context.catalog), scope: &scope };
    let eval = context.session_env.eval_context(
        context.statement_instant,
        &context.memory,
        &scope,
        &NeverCancelled,
        &names,
        context.entropy(),
    );
    Ok(evaluate(&expr, &Default::default(), &[], &[] as &[Value], &eval)? == Value::Bool(true))
}

fn list(name: &str, children: Vec<Field>) -> Field { Field::new(name, DataType::List(Arc::new(Field::new("item", DataType::Struct(children.into()), true))), true) }

pub(crate) fn objects_schema() -> Schema {
    let usage = vec![Field::new("fk_catalog", DataType::Utf8, true), Field::new("fk_db_schema", DataType::Utf8, true), Field::new("fk_table", DataType::Utf8, false), Field::new("fk_column_name", DataType::Utf8, false)];
    let constraints = vec![Field::new("constraint_name", DataType::Utf8, false), Field::new("constraint_type", DataType::Utf8, false), Field::new("constraint_column_names", DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))), true), list("constraint_column_usage", usage)];
    let columns = vec![
        Field::new("column_name", DataType::Utf8, false), Field::new("ordinal_position", DataType::Int32, true), Field::new("remarks", DataType::Utf8, true),
        Field::new("xdbc_data_type", DataType::Int16, true), Field::new("xdbc_type_name", DataType::Utf8, true), Field::new("xdbc_column_size", DataType::Int32, true),
        Field::new("xdbc_decimal_digits", DataType::Int16, true), Field::new("xdbc_num_prec_radix", DataType::Int16, true), Field::new("xdbc_nullable", DataType::Int16, true),
        Field::new("xdbc_column_def", DataType::Utf8, true), Field::new("xdbc_sql_data_type", DataType::Int16, true), Field::new("xdbc_datetime_sub", DataType::Int16, true),
        Field::new("xdbc_char_octet_length", DataType::Int32, true), Field::new("xdbc_is_nullable", DataType::Utf8, true), Field::new("xdbc_scope_catalog", DataType::Utf8, true),
        Field::new("xdbc_scope_schema", DataType::Utf8, true), Field::new("xdbc_scope_table", DataType::Utf8, true), Field::new("xdbc_is_autoincrement", DataType::Boolean, true), Field::new("xdbc_is_generatedcolumn", DataType::Boolean, true),
    ];
    let tables = vec![Field::new("table_name", DataType::Utf8, false), Field::new("table_type", DataType::Utf8, false), list("table_columns", columns), list("table_constraints", constraints)];
    let schemas = vec![Field::new("db_schema_name", DataType::Utf8, false), list("db_schema_tables", tables)];
    Schema::new(vec![Field::new("catalog_name", DataType::Utf8, false), list("catalog_db_schemas", schemas)])
}

fn info(codes: Option<&[u32]>, memory: &Arc<MemoryBudget>) -> Result<OwnedBatch> {
    let entries = [(0u32, "XTDB"), (1, rtdb_budget::version::runtime_version()), (100, "XTDB ADBC Driver"), (101, rtdb_budget::version::runtime_version())];
    let entries: Vec<_> = entries.into_iter().filter(|(code, _)| codes.is_none_or(|codes| codes.contains(code))).collect();
    let map_entries = Arc::new(Field::new("entries", DataType::Struct(vec![Field::new("key", DataType::Int32, false), Field::new("value", DataType::Int32, true)].into()), false));
    let map = DataType::Map(Arc::clone(&map_entries), false);
    let list_item = Arc::new(Field::new("item", DataType::Utf8, true));
    let fields: Vec<_> = [
        ("string_value", DataType::Utf8),
        ("bool_value", DataType::Boolean),
        ("int64_value", DataType::Int64),
        ("int32_bitmask", DataType::Int32),
        ("string_list", DataType::List(Arc::clone(&list_item))),
        ("int32_to_int32_list_map", map),
    ].into_iter().map(|(name, ty)| Arc::new(Field::new(name, ty, true))).collect();
    let union_fields = UnionFields::try_new(0i8..6, fields).map_err(arrow_error)?;

    let credit = Credit::new(memory);
    let mut info_names = FundedUInt32Builder::new(&credit);
    let mut string_values = FundedStringBuilder::new(&credit);
    let mut type_ids = FundedBufferBuilder::<i8>::new(&credit);
    let mut offsets = FundedBufferBuilder::<i32>::new(&credit);
    for (index, &(code, value)) in entries.iter().enumerate() {
        info_names.append_value(code)?;
        string_values.append_value(value)?;
        type_ids.append(0)?;
        offsets.append(i32::try_from(index).map_err(|_| crate::invalid("Info entry count exceeds i32"))?)?;
    }
    let children = vec![
        string_values.finish()?,
        FundedBooleanBuilder::new(&credit).finish()?,
        FundedInt64Builder::new(&credit).finish()?,
        FundedInt32Builder::new(&credit).finish()?,
        FundedList32Builder::new(&credit, list_item, FundedStringBuilder::new(&credit)).finish()?,
        FundedMapBuilder::new(&credit, map_entries, false, FundedInt32Builder::new(&credit), FundedInt32Builder::new(&credit))?.finish()?,
    ];
    let union_col = FundedColumn::from_union(
        union_fields.clone(),
        type_ids.finish_scalar(),
        Some(offsets.finish_scalar()),
        children,
    )?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("info_name", DataType::UInt32, false),
        Field::new("info_value", DataType::Union(union_fields, UnionMode::Dense), true),
    ]));
    let funded = FundedBatch::from_columns(schema, vec![info_names.finish()?, union_col], entries.len())?;
    Ok(OwnedBatch::with_funded_columns(
        funded.as_record_batch().clone(),
        Arc::new(memory.empty_reservation()),
    ))
}

fn empty(schema: Schema, memory: &Arc<MemoryBudget>) -> Result<OwnedBatch> {
    let reservation = memory.reserve(crate::arrow::schema_bound(&schema)?)?;
    OwnedBatch::with_reservation(RecordBatch::new_empty(Arc::new(schema)), reservation)
}

struct Objects {
    credit: Credit,
    catalog_names: FundedStringBuilder,
    schema_names: FundedStringBuilder,
    table_names: FundedStringBuilder,
    table_types: FundedStringBuilder,
    column_names: FundedStringBuilder,
    ordinals: FundedInt32Builder,
    catalog_schemas: ListOffsets,
    schema_tables: ListOffsets,
    table_columns: ListOffsets,
}

impl Objects {
    fn new(credit: &Credit) -> Result<Self> {
        Ok(Self {
            credit: credit.clone(),
            catalog_names: FundedStringBuilder::new(credit),
            schema_names: FundedStringBuilder::new(credit),
            table_names: FundedStringBuilder::new(credit),
            table_types: FundedStringBuilder::new(credit),
            column_names: FundedStringBuilder::new(credit),
            ordinals: FundedInt32Builder::new(credit),
            catalog_schemas: ListOffsets::new(credit)?,
            schema_tables: ListOffsets::new(credit)?,
            table_columns: ListOffsets::new(credit)?,
        })
    }

    fn finish(self, schema: Arc<Schema>) -> Result<FundedBatch> {
        let schemas = struct_fields(schema.field(1));
        let tables = struct_fields(&schemas[1]);
        let columns = struct_fields(&tables[2]);
        let catalog_count = self.catalog_names.len();
        let schema_count = self.schema_names.len();
        let table_count = self.table_names.len();
        let column_count = self.column_names.len();

        let mut column_arrays = vec![self.column_names.finish()?, self.ordinals.finish()?];
        for field in &columns[2..] {
            column_arrays.push(funded_null_column(field, column_count, &self.credit)?);
        }
        let columns = self.table_columns.finish(&tables[2], column_arrays, column_count)?;
        let constraints = funded_null_column(&tables[3], table_count, &self.credit)?;
        let tables = self.schema_tables.finish(
            &schemas[1],
            vec![self.table_names.finish()?, self.table_types.finish()?, columns, constraints],
            table_count,
        )?;
        let schemas = self.catalog_schemas.finish(
            schema.field(1),
            vec![self.schema_names.finish()?, tables],
            schema_count,
        )?;
        FundedBatch::from_columns(schema, vec![self.catalog_names.finish()?, schemas], catalog_count)
    }
}

struct ListOffsets {
    offsets: FundedBufferBuilder<i32>,
    last_offset: i32,
    validity: FundedNullBufferBuilder,
}

impl ListOffsets {
    fn new(credit: &Credit) -> Result<Self> {
        let mut offsets = FundedBufferBuilder::<i32>::new(credit);
        offsets.append(0)?;
        Ok(Self { offsets, last_offset: 0, validity: FundedNullBufferBuilder::new(credit) })
    }

    fn append(&mut self, count: Option<usize>) -> Result<()> {
        let count_i32 = i32::try_from(count.unwrap_or(0)).ok();
        let offset = count_i32.and_then(|count| self.last_offset.checked_add(count))
            .ok_or_else(|| crate::invalid("Metadata list exceeds i32"))?;
        self.offsets.append(offset)?;
        self.last_offset = offset;
        self.validity.append(count.is_some())?;
        Ok(())
    }

    fn finish(self, field: &Field, columns: Vec<FundedColumn>, entry_rows: usize) -> Result<FundedColumn> {
        let DataType::List(child) = field.data_type() else { unreachable!() };
        let entries = FundedColumn::from_struct(struct_fields(field).clone(), columns, None, entry_rows)?;
        let (offsets_buf, offsets_owner) = self.offsets.finish_scalar();
        let (nulls, nulls_owner) = self.validity.finish_null_buffer();
        let nulls_pair = nulls.map(|nulls| (nulls, nulls_owner));
        FundedColumn::from_list(Arc::clone(child), (OffsetBuffer::new(offsets_buf), offsets_owner), entries, nulls_pair)
    }
}

fn funded_null_column(field: &Field, len: usize, credit: &Credit) -> Result<FundedColumn> {
    match field.data_type() {
        DataType::Utf8 => {
            let mut builder = FundedStringBuilder::new(credit);
            builder.append_nulls(len)?;
            builder.finish()
        }
        DataType::Int16 => {
            let mut builder = FundedInt16Builder::new(credit);
            builder.append_nulls(len)?;
            builder.finish()
        }
        DataType::Int32 => {
            let mut builder = FundedInt32Builder::new(credit);
            builder.append_nulls(len)?;
            builder.finish()
        }
        DataType::Boolean => {
            let mut builder = FundedBooleanBuilder::new(credit);
            builder.append_nulls(len)?;
            builder.finish()
        }
        DataType::List(item) => {
            let child = funded_null_column(item, 0, credit)?;
            let mut offsets = FundedBufferBuilder::<i32>::new(credit);
            let offset_len = len.checked_add(1).ok_or_else(|| crate::invalid("Metadata list exceeds usize"))?;
            offsets.append_n(offset_len, 0)?;
            let (offsets_buf, offsets_owner) = offsets.finish_scalar();
            let nulls_pair = if len == 0 {
                None
            } else {
                let mut validity = FundedNullBufferBuilder::new(credit);
                validity.append_n(len, false)?;
                let (nulls, nulls_owner) = validity.finish_null_buffer();
                nulls.map(|nulls| (nulls, nulls_owner))
            };
            FundedColumn::from_list(Arc::clone(item), (OffsetBuffer::new(offsets_buf), offsets_owner), child, nulls_pair)
        }
        DataType::Struct(fields) => {
            let children = fields.iter().map(|child| funded_null_column(child, len, credit)).collect::<Result<Vec<_>>>()?;
            let nulls_pair = if len == 0 {
                None
            } else {
                let mut validity = FundedNullBufferBuilder::new(credit);
                validity.append_n(len, false)?;
                let (nulls, nulls_owner) = validity.finish_null_buffer();
                nulls.map(|nulls| (nulls, nulls_owner))
            };
            FundedColumn::from_struct(fields.clone(), children, nulls_pair, len)
        }
        other => Err(crate::invalid(format!("Unsupported metadata null column type: {other:?}"))),
    }
}

fn struct_fields(list: &Field) -> &arrow_schema::Fields {
    let DataType::List(child) = list.data_type() else { unreachable!() };
    let DataType::Struct(fields) = child.data_type() else { unreachable!() };
    fields
}

#[cfg(test)]
mod tests {
    use arrow_array::{UnionArray, cast::AsArray};

    #[test]
    fn adbc_vendor_and_driver_versions_are_the_runtime_version() {
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let batch = super::info(Some(&[1, 101]), &memory).unwrap();
        let union = batch.batch().column(1).as_any().downcast_ref::<UnionArray>().unwrap();
        assert_eq!(union.child(0).as_string::<i32>().iter().collect::<Vec<_>>(), [Some(rtdb_budget::version::runtime_version()); 2]);
        assert!(memory.used_bytes() > 0);
        drop(batch);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn adbc_table_types_and_objects_builders_release_funded_memory() {
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let types = super::table_types(&memory).unwrap();
        assert_eq!(types.batch().column(0).as_string::<i32>().value(0), "TABLE");
        assert!(memory.used_bytes() > 0);
        drop(types);
        assert_eq!(memory.used_bytes(), 0);

        let credit = rtdb_budget::credit::Credit::new(&memory);
        let mut objects = super::Objects::new(&credit).unwrap();
        objects.column_names.append_value("id").unwrap();
        objects.ordinals.append_value(1).unwrap();
        objects.table_names.append_value("docs").unwrap();
        objects.table_types.append_value("TABLE").unwrap();
        objects.table_columns.append(Some(1)).unwrap();
        objects.schema_names.append_value("public").unwrap();
        objects.schema_tables.append(Some(1)).unwrap();
        objects.catalog_names.append_value("xtdb").unwrap();
        objects.catalog_schemas.append(Some(1)).unwrap();
        let batch = objects.finish(std::sync::Arc::new(super::objects_schema())).unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert!(batch.retained_bytes() > 0);
        drop((batch, credit));
        assert_eq!(memory.used_bytes(), 0);
    }
}
