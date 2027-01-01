use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_flight::{
    FlightData,
    sql::{Command, CommandGetDbSchemas, CommandGetTables, SqlInfo, SqlSupportedTransaction},
};
use arrow_schema::{DataType, Field, Fields, Schema, UnionFields, UnionMode};
use bytes::Bytes;
use rtdb_budget::credit::Credit;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{
    FundedBatch, FundedBinaryBuilder, FundedBooleanBuilder, FundedBufferBuilder, FundedColumn,
    FundedColumnBuilder, FundedInt32Builder, FundedInt64Builder, FundedList32Builder,
    FundedMapBuilder, FundedStringBuilder, FundedUInt32Builder,
};
use rtdb_session::StatementRead;
use rtdb_storage_encoding::id::TableRef;
use tonic::{Response, Status};

use crate::service::{Call, Output, Service};
use rtdb_grpc::flight::{arrow_error as arrow, unsupported};
use rtdb_grpc::status::{cancelled};
use rtdb_wire::grpc::anomaly as status;
use rtdb_grpc::flight::arrow as wire;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod metadata_step;
use rtdb_lang::like::{LikePatterns, LikeProgram};
use rtdb_budget::allocation::AllocationScope;

fn catalogs_schema() -> Schema {
    Schema::new(vec![Field::new("catalog_name", DataType::Utf8, false)])
}

fn db_schemas_schema() -> Schema {
    Schema::new(vec![
        Field::new("catalog_name", DataType::Utf8, true),
        Field::new("db_schema_name", DataType::Utf8, false),
    ])
}

fn tables_schema(include_schema: bool) -> Schema {
    let mut fields = Vec::with_capacity(if include_schema { 5 } else { 4 });
    fields.extend([
        Field::new("catalog_name", DataType::Utf8, true),
        Field::new("db_schema_name", DataType::Utf8, true),
        Field::new("table_name", DataType::Utf8, false),
        Field::new("table_type", DataType::Utf8, false),
    ]);
    if include_schema {
        fields.push(Field::new("table_schema", DataType::Binary, false));
    }
    Schema::new(fields)
}

fn table_types_schema() -> Schema {
    Schema::new(vec![Field::new("table_type", DataType::Utf8, false)])
}

fn sql_info_map_entries_field() -> Arc<Field> {
    Arc::new(Field::new(
        "entries",
        DataType::Struct(Fields::from(vec![
            Field::new("keys", DataType::Int32, false),
            Field::new(
                "values",
                DataType::List(Arc::new(Field::new_list_field(DataType::Int32, true))),
                true,
            ),
        ])),
        false,
    ))
}

fn sql_info_union_fields() -> Result<UnionFields, Status> {
    let fields = vec![
        Field::new("string_value", DataType::Utf8, false),
        Field::new("bool_value", DataType::Boolean, false),
        Field::new("bigint_value", DataType::Int64, false),
        Field::new("int32_bitmask", DataType::Int32, false),
        Field::new(
            "string_list",
            DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))),
            true,
        ),
        Field::new(
            "int32_to_int32_list_map",
            DataType::Map(sql_info_map_entries_field(), false),
            true,
        ),
    ];
    UnionFields::try_new(0i8..6, fields).map_err(arrow)
}

fn sql_info_schema() -> Result<Schema, Status> {
    Ok(Schema::new(vec![
        Field::new("info_name", DataType::UInt32, false),
        Field::new(
            "value",
            DataType::Union(sql_info_union_fields()?, UnionMode::Dense),
            false,
        ),
    ]))
}

enum SqlInfoEntry {
    String(&'static str),
    Bitmask(i32),
}

/// Appends `value` to its child of the union, and gives its type id and its offset there.
fn append_info(
    value: &SqlInfoEntry, strings: &mut FundedStringBuilder, bitmasks: &mut FundedInt32Builder,
) -> Result<(i8, i32), Status> {
    let (text, taken) = match value {
        SqlInfoEntry::String(_) => (true, strings.len()),
        SqlInfoEntry::Bitmask(_) => (false, bitmasks.len()),
    };
    let offset = metadata_step::union_offset(taken)
        .ok_or_else(|| Status::internal("SqlInfo union offset overflow"))?;
    match value {
        SqlInfoEntry::String(text) => strings.append_value(text).map_err(status)?,
        SqlInfoEntry::Bitmask(bits) => bitmasks.append_value(*bits).map_err(status)?,
    }
    Ok((metadata_step::union_slot(text), offset))
}

fn build_sql_info_batch(
    entries: &BTreeMap<u32, SqlInfoEntry>,
    memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch, Status> {
    let credit = Credit::new(memory);
    let mut names = FundedUInt32Builder::new(&credit);
    for &code in entries.keys() {
        names.append_value(code).map_err(status)?;
    }
    let values = sql_info_values(entries, &credit)?;
    FundedBatch::from_columns(
        Arc::new(sql_info_schema()?),
        vec![names.finish().map_err(status)?, values],
        entries.len(),
    )
    .map_err(status)
}

/// The union column with the value of each entry.
fn sql_info_values(entries: &BTreeMap<u32, SqlInfoEntry>, credit: &Credit) -> Result<FundedColumn, Status> {
    let mut type_ids = FundedBufferBuilder::<i8>::new(credit);
    let mut offsets = FundedBufferBuilder::<i32>::new(credit);
    let mut strings = FundedStringBuilder::new(credit);
    let mut bitmasks = FundedInt32Builder::new(credit);
    for value in entries.values() {
        let (type_id, offset) = append_info(value, &mut strings, &mut bitmasks)?;
        type_ids.append(type_id).map_err(status)?;
        offsets.append(offset).map_err(status)?;
    }
    let strings = strings.finish().map_err(status)?;
    let bools = FundedBooleanBuilder::new(credit).finish().map_err(status)?;
    let bigints = FundedInt64Builder::new(credit).finish().map_err(status)?;
    let bitmasks = bitmasks.finish().map_err(status)?;
    let (lists, maps) = empty_info_lists(credit)?;
    FundedColumn::from_union(
        sql_info_union_fields()?,
        type_ids.finish_scalar(),
        Some(offsets.finish_scalar()),
        vec![strings, bools, bigints, bitmasks, lists, maps],
    )
    .map_err(status)
}

/// The children of the union for string lists and for maps, which no entry uses.
fn empty_info_lists(credit: &Credit) -> Result<(FundedColumn, FundedColumn), Status> {
    let lists = FundedList32Builder::new(
        credit,
        Arc::new(Field::new_list_field(DataType::Utf8, true)),
        FundedStringBuilder::new(credit),
    );
    let maps = FundedMapBuilder::new(
        credit,
        sql_info_map_entries_field(),
        false,
        FundedInt32Builder::new(credit),
        FundedList32Builder::new(
            credit,
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            FundedInt32Builder::new(credit),
        ),
    )
    .map_err(status)?;
    Ok((lists.finish().map_err(status)?, maps.finish().map_err(status)?))
}

fn single_name_batch(schema: Schema, name: &str, memory: &Arc<MemoryBudget>) -> Result<FundedBatch, Status> {
    let credit = Credit::new(memory);
    let mut builder = FundedStringBuilder::with_capacity(&credit, 1, name.len()).map_err(status)?;
    builder.append_value(name).map_err(status)?;
    let col = builder.finish().map_err(status)?;
    FundedBatch::from_columns(Arc::new(schema), vec![col], 1).map_err(status)
}

fn compile_filter<'a>(
    patterns: &'a mut LikePatterns<'_>, pattern: Option<&str>,
) -> Result<Option<&'a LikeProgram>, Status> {
    let Some(pattern) = pattern else { return Ok(None); };
    patterns.compiled(pattern).map_err(status)?.map(Some).ok_or_else(|| {
        status(rtdb_value::error::Anomaly::from_code(
            rtdb_lang::errors::INVALID_PATTERN, "LIKE pattern ends with a dangling escape",
        ))
    })
}

/// Whether the objects of the database `name` are listed. `wanted` tells whether the command asks for their kind at all.
fn is_listed(wanted: bool, asked: Option<&str>, name: &str) -> bool {
    metadata_step::lists_database(wanted, asked.map(|asked| name == asked))
}

/// Whether `name` fits the pattern of the command, if it has one.
fn fits(pattern: Option<&LikeProgram>, name: &str) -> bool {
    metadata_step::admits(pattern.map(|pattern| pattern.is_match(name)))
}

/// The snapshot visits databases in name order and tables in (schema, table) order.
/// Append while the snapshot's name reservation is live, releasing it after each database.
fn build_schemas_batch(
    catalog: &StatementRead, command: &CommandGetDbSchemas, memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch, Status> {
    let asked = command.catalog.as_deref();
    let scope = AllocationScope::new(memory).map_err(status)?;
    let mut schemas = LikePatterns::new(Some('\\'), false, &scope);
    let pattern = compile_filter(&mut schemas, command.db_schema_filter_pattern.as_deref())?;
    let credit = Credit::new(memory);
    let mut catalog_col = FundedStringBuilder::new(&credit);
    let mut schema_col = FundedStringBuilder::new(&credit);
    for database in catalog.database_names().filter(|database| is_listed(true, asked, database)) {
        let tables = catalog.table_names(database, memory).map_err(status)?;
        for schema in listed_schemas(tables.rows(), pattern) {
            catalog_col.append_value(database).map_err(status)?;
            schema_col.append_value(schema).map_err(status)?;
        }
    }
    let rows = catalog_col.len();
    FundedBatch::from_columns(
        Arc::new(db_schemas_schema()),
        vec![catalog_col.finish().map_err(status)?, schema_col.finish().map_err(status)?],
        rows,
    )
    .map_err(status)
}

/// The schemas that fit the pattern, each once.
fn listed_schemas<'a>(tables: &'a [TableRef], pattern: Option<&'a LikeProgram>) -> impl Iterator<Item = &'a str> {
    let mut previous: Option<&str> = None;
    tables.iter().filter_map(move |table| {
        let schema = table.schema.as_str();
        let is_new = metadata_step::is_new_schema(previous.map(|previous| previous == schema));
        previous = Some(schema);
        (is_new && fits(pattern, schema)).then_some(schema)
    })
}

/// Whether the command asks for base tables.
fn asks_base_tables(command: &CommandGetTables) -> bool {
    metadata_step::wants_tables(command.table_types.len(), command.table_types.iter().any(|kind| kind == "TABLE"))
}

fn table_fits(schemas: Option<&LikeProgram>, names: Option<&LikeProgram>, table: &TableRef) -> bool {
    fits(schemas, &table.schema) && fits(names, &table.table)
}

/// The database, the schema and the name of each table that the command asks for, in order.
fn build_tables_batch(
    catalog: &StatementRead, command: &CommandGetTables, memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch, Status> {
    let asked = command.catalog.as_deref();
    let wanted = asks_base_tables(command);
    let scope = AllocationScope::new(memory).map_err(status)?;
    let mut schema_patterns = LikePatterns::new(Some('\\'), false, &scope);
    let mut table_patterns = LikePatterns::new(Some('\\'), false, &scope);
    let schemas = compile_filter(&mut schema_patterns, command.db_schema_filter_pattern.as_deref())?;
    let names = compile_filter(&mut table_patterns, command.table_name_filter_pattern.as_deref())?;
    let mut columns = TableColumns::new(command.include_schema, memory);
    for database in catalog.database_names().filter(|database| is_listed(wanted, asked, database)) {
        let tables = catalog.table_names(database, memory).map_err(status)?;
        for table in tables.rows().iter().filter(|table| table_fits(schemas, names, table)) {
            columns.append(database, table, || table_message(catalog, database, table.clone(), memory))?;
        }
    }
    columns.finish()
}

/// The IPC message of the schema of a listed table.
fn table_message(
    catalog: &StatementRead, database: &str, name: TableRef, memory: &Arc<MemoryBudget>,
) -> Result<Bytes, Status> {
    let (table, _binding) = catalog
        .table_binding(database, name, memory)
        .map_err(status)?
        .ok_or_else(|| Status::internal("Selected table is missing from its captured catalog"))?;
    encode_table_schema(table.columns.iter().map(|(name, ty)| (name.as_str(), ty)), memory)
}

struct TableColumns {
    names: [FundedStringBuilder; 4],
    schemas: Option<FundedBinaryBuilder>,
}

impl TableColumns {
    fn new(include_schema: bool, memory: &Arc<MemoryBudget>) -> Self {
        let credit = Credit::new(memory);
        Self {
            names: std::array::from_fn(|_| FundedStringBuilder::new(&credit)),
            schemas: include_schema.then(|| FundedBinaryBuilder::new(&credit)),
        }
    }

    fn append(&mut self, database: &str, table: &TableRef, schema: impl FnOnce() -> Result<Bytes, Status>) -> Result<(), Status> {
        for (column, value) in self.names.iter_mut().zip([database, table.schema.as_str(), table.table.as_str(), "TABLE"]) {
            column.append_value(value).map_err(status)?;
        }
        if let Some(messages) = &mut self.schemas {
            messages.append_value(schema()?).map_err(status)?;
        }
        Ok(())
    }

    fn finish(self) -> Result<FundedBatch, Status> {
        let schema = Arc::new(tables_schema(self.schemas.is_some()));
        let mut columns = Vec::with_capacity(schema.fields().len());
        let [catalogs, ..] = &self.names;
        let rows = catalogs.len();
        for name in self.names { columns.push(name.finish().map_err(status)?); }
        if let Some(messages) = self.schemas { columns.push(messages.finish().map_err(status)?); }
        FundedBatch::from_columns(schema, columns, rows).map_err(status)
    }
}

/// The schema of a command that lists names alone.
fn name_list_schema(command: &Command) -> Result<Schema, Status> {
    match command {
        Command::CommandGetCatalogs(_) => Ok(catalogs_schema()),
        Command::CommandGetDbSchemas(_) => Ok(db_schemas_schema()),
        Command::CommandGetTableTypes(_) => Ok(table_types_schema()),
        _ => Err(unsupported()),
    }
}

impl Service {
    pub fn metadata_schema(&self, command: &Command) -> Result<wire::OwnedSchema, Status> {
        wire::OwnedSchema::build(65_536, self.memory(), || match command {
            Command::CommandGetTables(command) => Ok(tables_schema(command.include_schema)),
            Command::CommandGetSqlInfo(_) => sql_info_schema(),
            command => name_list_schema(command),
        })
    }

    fn sql_info(&self, requested: &[u32]) -> Result<FundedBatch, Status> {
        let driver = rtdb_session::metadata::DriverInfo::default();
        let millis = |timeout: std::time::Duration| metadata_step::timeout_millis(timeout.as_millis());
        let tx_support = if driver.supports_transactions {
            SqlSupportedTransaction::Transaction as i32
        } else {
            SqlSupportedTransaction::None as i32
        };
        let texts = [
            (SqlInfo::FlightSqlServerName, driver.server_name),
            (SqlInfo::FlightSqlServerVersion, rtdb_lang::env::version::runtime_version()),
        ];
        let bitmasks = [
            (SqlInfo::FlightSqlServerTransaction, tx_support),
            (SqlInfo::FlightSqlServerStatementTimeout, millis(self.0.transport.prepared_statement_idle_timeout)),
            (SqlInfo::FlightSqlServerTransactionTimeout, millis(self.0.transport.transaction_idle_timeout)),
        ];
        let entries: BTreeMap<_, _> = texts.into_iter().map(|(info, value)| (info as u32, SqlInfoEntry::String(value)))
            .chain(bitmasks.into_iter().map(|(info, value)| (info as u32, SqlInfoEntry::Bitmask(value))))
            .filter(|(info, _)| metadata_step::info_asked(requested.len(), requested.contains(info)))
            .collect();
        build_sql_info_batch(&entries, self.memory())
    }

    async fn metadata_catalog(&self, call: &Call) -> Result<StatementRead, Status> {
        let connection = self.connection(call, &call.database).await?;
        let mut native = connection.borrow().await?;
        let token = native.state().cancellation().child_token();
        native.open_statement_read(&token, false).await.map_err(status)
    }

    /// The rows of a metadata command, and the captured catalog that they were read from.
    async fn metadata_batch(&self, call: &Call, command: &Command) -> Result<(FundedBatch, Option<StatementRead>), Status> {
        match command {
            Command::CommandGetDbSchemas(command) => self.schemas_batch(call, command).await,
            Command::CommandGetTables(command) => self.tables_batch(call, command).await,
            command => Ok((self.fixed_batch(call, command).await?, None)),
        }
    }

    async fn schemas_batch(&self, call: &Call, command: &CommandGetDbSchemas) -> Result<(FundedBatch, Option<StatementRead>), Status> {
        let catalog = self.metadata_catalog(call).await?;
        let batch = build_schemas_batch(&catalog, command, self.memory())?;
        Ok((batch, Some(catalog)))
    }

    async fn tables_batch(&self, call: &Call, command: &CommandGetTables) -> Result<(FundedBatch, Option<StatementRead>), Status> {
        let catalog = self.metadata_catalog(call).await?;
        let batch = build_tables_batch(&catalog, command, self.memory())?;
        Ok((batch, Some(catalog)))
    }

    /// The rows of a command that reads no catalog.
    async fn fixed_batch(&self, call: &Call, command: &Command) -> Result<FundedBatch, Status> {
        match command {
            Command::CommandGetSqlInfo(command) => self.sql_info(&command.info),
            Command::CommandGetTableTypes(_) => {
                self.connection(call, &call.database).await?;
                single_name_batch(table_types_schema(), "TABLE", self.memory())
            }
            Command::CommandGetCatalogs(_) => {
                self.connection(call, &call.database).await?;
                single_name_batch(catalogs_schema(), call.session.placed_database(), self.memory())
            }
            _ => Err(unsupported()),
        }
    }

    async fn admit_metadata(&self, call: &Call, catalog: Option<&StatementRead>) -> Result<(), Status> {
        if call.cancellation.is_cancelled() { return Err(cancelled()); }
        if let Some(catalog) = catalog {
            catalog.check_cancelled().map_err(status)?;
            self.0.node.admit_retained_statement(
                catalog, call.session.caller.principal.as_ref(), &call.cancellation,
            ).await.map_err(status)?;
        }
        Ok(())
    }

    pub async fn metadata_stream(&self, call: Call, command: Command) -> Result<Response<Output<FlightData>>, Status> {
        self.metadata_schema(&command).map_err(|error| call.error(error))?;
        let (batch, catalog) = call.cancellation.run_until_cancelled(self.metadata_batch(&call, &command)).await
            .ok_or_else(cancelled).and_then(|result| result).map_err(|error| call.error(error))?;
        self.admit_metadata(&call, catalog.as_ref()).await.map_err(|error| call.error(error))?;
        let headers = call.delivery_headers().await?;
        let service = self.clone();
        let stream: Output<FlightData> = Box::pin(metadata_frames(batch, Arc::clone(self.memory()), async move || {
            service.admit_metadata(&call, catalog.as_ref()).await
        }));
        let mut response = Response::new(stream);
        *response.metadata_mut() = headers;
        Ok(response)
    }
}

fn metadata_frames(
    batch: FundedBatch, memory: Arc<MemoryBudget>, admit: impl AsyncFn() -> Result<(), Status>,
) -> impl futures::Stream<Item = Result<FlightData, Status>> {
    async_stream::try_stream! {
        let schema = wire::schema_data(batch.schema().as_ref(), &memory)?;
        admit().await?;
        yield schema;
        let frames = wire::Encoder::new(batch.schema().as_ref(), &memory)?.batch(batch.as_record_batch(), &memory)?;
        drop(batch);
        for data in frames {
            admit().await?;
            yield data;
        }
    }
}

fn encode_table_schema<'a, S: AsRef<str> + 'a>(
    columns: impl IntoIterator<Item = (S, &'a rtdb_storage_encoding::logical::LogicalType)>,
    memory: &Arc<MemoryBudget>,
) -> Result<Bytes, Status> {
    let fields = columns
        .into_iter()
        .map(|(name, ty)| rtdb_columnar::to_field(name.as_ref(), ty).map_err(status))
        .collect::<Result<Vec<_>, _>>()?;
    let table_schema = Schema::new(fields);
    wire::schema_message(&table_schema, memory)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::logical::{LogicalType, ScalarType};

    fn metadata_text(batch: &FundedBatch, column: usize, row: usize) -> &str {
        let field = batch.schema().field(column);
        let array = batch.column(column).unwrap().array().as_ref();
        let ty = LogicalType::Scalar(ScalarType::Utf8);
        let rtdb_columnar::TextCell::Utf8(text) = rtdb_columnar::text_cell(&ty, field, array, row).unwrap() else {
            panic!("expected a metadata string")
        };
        text
    }

    #[test]
    fn matching_schemas_borrow_the_first_name_of_each_sorted_group() {
        let tables = [
            TableRef::new("one", "a"), TableRef::new("one", "b"),
            TableRef::new("other", "c"), TableRef::new("two", "d"),
        ];
        let memory = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&memory).unwrap();
        let mut patterns = LikePatterns::new(Some('\\'), false, &scope);
        let pattern = compile_filter(&mut patterns, Some("o%")).unwrap();
        let mut listed = listed_schemas(&tables, pattern);
        assert!(std::ptr::eq(listed.next().unwrap(), tables[0].schema.as_str()));
        assert!(std::ptr::eq(listed.next().unwrap(), tables[2].schema.as_str()));
        assert_eq!(listed.next(), None);
        assert_eq!(listed_schemas(&tables, None).collect::<Vec<_>>(), ["one", "other", "two"]);
    }

    #[test]
    fn table_columns_preserve_name_order_and_only_encode_requested_schemas() {
        let memory = MemoryBudget::new(1 << 20);
        for include in [false, true] {
            let mut columns = TableColumns::new(include, &memory);
            let mut encoded = 0;
            let names = [("a", "s", "x"), ("a", "s", "y"), ("b", "p", "á")];
            for (database, schema, table) in names {
                columns.append(database, &TableRef::new(schema, table), || {
                    encoded += 1;
                    Ok(Bytes::copy_from_slice(table.as_bytes()))
                }).unwrap();
            }
            assert_eq!(encoded, if include { names.len() } else { 0 });
            let batch = columns.finish().unwrap();
            assert_eq!(batch.schema().as_ref(), &tables_schema(include));
            assert_eq!(batch.num_rows(), names.len());
            for (row, (database, schema, table)) in names.into_iter().enumerate() {
                assert_eq!([0, 1, 2, 3].map(|column| metadata_text(&batch, column, row)), [database, schema, table, "TABLE"]);
                if include {
                    let array = batch.column(4).unwrap().array().as_ref();
                    assert_eq!(rtdb_columnar::binary_cell(batch.schema().field(4), array, row).unwrap(), Some(table.as_bytes()));
                }
            }
            drop(batch);
            let empty = TableColumns::new(include, &memory).finish().unwrap();
            assert_eq!((empty.num_rows(), empty.num_columns()), (0, if include { 5 } else { 4 }));
            drop(empty);
            assert_eq!(memory.used_bytes(), 0);
        }
        let mut columns = TableColumns::new(true, &memory);
        let error = columns.append("db", &TableRef::new("s", "t"), || Err(Status::cancelled("stop"))).unwrap_err();
        assert_eq!(error.code(), tonic::Code::Cancelled);
        drop(columns);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn a_blocked_metadata_frame_releases_the_input_columns() {
        use futures::StreamExt;
        let memory = MemoryBudget::new(1 << 20);
        let batch = single_name_batch(table_types_schema(), "TABLE", &memory).unwrap();
        let column = Arc::downgrade(batch.column(0).unwrap().array());
        let mut frames = std::pin::pin!(metadata_frames(batch, memory, async || Ok(())));
        assert!(frames.next().await.unwrap().unwrap().data_body.is_empty());
        assert!(column.upgrade().is_some());
        let data = frames.next().await.unwrap().unwrap();
        assert!(!data.data_body.is_empty());
        assert!(column.upgrade().is_none());
    }

    #[test]
    fn table_schema_ipc_patches_extended_decimals_without_internal_metadata() {
        let memory = MemoryBudget::new(1 << 20);
        let decimal = LogicalType::Scalar(ScalarType::Decimal { precision: 38, scale: 200, bit_width: 128 });
        let encoded = encode_table_schema([("amount", &decimal)], &memory).unwrap();
        let decoded = rtdb_ipc::read_schema_message(&encoded).unwrap();
        assert_eq!(rtdb_columnar::from_field(decoded.field(0)).unwrap(), decimal);
        let length = i32::from_le_bytes(encoded[4..8].try_into().unwrap()) as usize;
        let message = rtdb_arrow_ipc::root_as_message(&encoded[8..8 + length]).unwrap();
        let fb_schema = message.header_as_schema().unwrap();
        let fb_field = fb_schema.fields().unwrap().get(0);
        assert!(fb_field.custom_metadata().is_none_or(|entries| entries.is_empty()));
        let fb_decimal = fb_field.type_as_decimal().unwrap();
        assert_eq!((fb_decimal.precision(), fb_decimal.scale(), fb_decimal.bitWidth()), (38, 200, 128));
    }

    #[test]
    fn sql_like_pattern_matching_handles_wildcards_and_escapes() {
        let memory = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&memory).unwrap();
        let mut patterns = LikePatterns::new(Some('\\'), false, &scope);
        assert!(compile_filter(&mut patterns, Some("bad\\")).is_err());
        assert!(fits(compile_filter(&mut patterns, None).unwrap(), "anything"));
        let mut matches = |name: &str, pattern: &str| fits(compile_filter(&mut patterns, Some(pattern)).unwrap(), name);
        assert!(matches("é", "_"));
        assert!(matches("public", "public"));
        assert!(matches("public", "pub%"));
        assert!(matches("public", "%lic"));
        assert!(matches("public", "p_bl_c"));
        assert!(!matches("public", "p_bc"));
        assert!(matches("a%b_c", r"a\%b\_c"));
        assert!(!matches("axb_c", r"a\%b\_c"));
        assert!(matches("", "%"));
        assert!(!matches("", "_"));
    }

    #[tokio::test]
    async fn metadata_rechecks_authority_before_the_schema_and_each_batch() {
        use futures::StreamExt;
        use std::cell::Cell;

        for allowed in [0, 1] {
            let memory = MemoryBudget::new(1 << 20);
            let batch = single_name_batch(table_types_schema(), "TABLE", &memory).unwrap();
            let checks = Cell::new(0);
            let mut frames = std::pin::pin!(metadata_frames(batch, memory, async || {
                checks.set(checks.get() + 1);
                if checks.get() > allowed { return Err(Status::permission_denied("revoked")); }
                Ok(())
            }));
            assert_eq!(checks.get(), 0);
            for _ in 0..allowed { frames.next().await.unwrap().unwrap(); }
            assert_eq!(frames.next().await.unwrap().unwrap_err().code(), tonic::Code::PermissionDenied);
            assert!(frames.next().await.is_none());
            assert_eq!(checks.get(), allowed + 1);
        }
    }

    #[test]
    fn funded_metadata_batches_charge_and_release_memory_cleanly() {
        let memory = MemoryBudget::new(1 << 20);
        let table_types = single_name_batch(table_types_schema(), "TABLE", &memory).unwrap();
        assert_eq!(table_types.num_rows(), 1);
        assert!(table_types.retained_bytes() > 0);
        drop(table_types);
        assert_eq!(memory.used_bytes(), 0);

        let catalogs = single_name_batch(catalogs_schema(), "zeta", &memory).unwrap();
        assert_eq!(catalogs.num_rows(), 1);
        assert_eq!(metadata_text(&catalogs, 0, 0), "zeta");
        assert!(catalogs.retained_bytes() > 0);
        drop(catalogs);
        assert_eq!(memory.used_bytes(), 0);

        let mut entries = BTreeMap::new();
        entries.insert(SqlInfo::FlightSqlServerName as u32, SqlInfoEntry::String("RTDB"));
        entries.insert(SqlInfo::FlightSqlServerTransaction as u32, SqlInfoEntry::Bitmask(1));
        let sql_info = build_sql_info_batch(&entries, &memory).unwrap();
        assert_eq!(sql_info.num_rows(), 2);
        assert!(sql_info.retained_bytes() > 0);
        drop(sql_info);
        assert_eq!(memory.used_bytes(), 0);
    }
}
