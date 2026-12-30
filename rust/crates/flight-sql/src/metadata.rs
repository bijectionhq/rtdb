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
    let mut fields = vec![
        Field::new("catalog_name", DataType::Utf8, true),
        Field::new("db_schema_name", DataType::Utf8, true),
        Field::new("table_name", DataType::Utf8, false),
        Field::new("table_type", DataType::Utf8, false),
    ];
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
    let mut type_ids = FundedBufferBuilder::<i8>::new(&credit);
    let mut offsets = FundedBufferBuilder::<i32>::new(&credit);
    let mut string_values = FundedStringBuilder::new(&credit);
    let bool_values = FundedBooleanBuilder::new(&credit);
    let bigint_values = FundedInt64Builder::new(&credit);
    let mut bitmask_values = FundedInt32Builder::new(&credit);
    let string_list_values = FundedList32Builder::new(
        &credit,
        Arc::new(Field::new_list_field(DataType::Utf8, true)),
        FundedStringBuilder::new(&credit),
    );
    let map_values = FundedMapBuilder::new(
        &credit,
        sql_info_map_entries_field(),
        false,
        FundedInt32Builder::new(&credit),
        FundedList32Builder::new(
            &credit,
            Arc::new(Field::new_list_field(DataType::Int32, true)),
            FundedInt32Builder::new(&credit),
        ),
    )
    .map_err(status)?;

    for (&code, value) in entries {
        names.append_value(code).map_err(status)?;
        let (type_id, offset) = append_info(value, &mut string_values, &mut bitmask_values)?;
        type_ids.append(type_id).map_err(status)?;
        offsets.append(offset).map_err(status)?;
    }

    let union_col = FundedColumn::from_union(
        sql_info_union_fields()?,
        type_ids.finish_scalar(),
        Some(offsets.finish_scalar()),
        vec![
            string_values.finish().map_err(status)?,
            bool_values.finish().map_err(status)?,
            bigint_values.finish().map_err(status)?,
            bitmask_values.finish().map_err(status)?,
            string_list_values.finish().map_err(status)?,
            map_values.finish().map_err(status)?,
        ],
    )
    .map_err(status)?;
    let name_col = names.finish().map_err(status)?;
    FundedBatch::from_columns(
        Arc::new(sql_info_schema()?),
        vec![name_col, union_col],
        entries.len(),
    )
    .map_err(status)
}

fn build_table_types_batch(memory: &Arc<MemoryBudget>) -> Result<FundedBatch, Status> {
    let credit = Credit::new(memory);
    let mut table_types = FundedStringBuilder::new(&credit);
    table_types.append_value("TABLE").map_err(status)?;
    let col = table_types.finish().map_err(status)?;
    FundedBatch::from_columns(Arc::new(table_types_schema()), vec![col], 1).map_err(status)
}

fn build_catalogs_batch(
    mut catalogs: Vec<String>,
    memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch, Status> {
    catalogs.sort_unstable();
    let row_count = catalogs.len();
    let credit = Credit::new(memory);
    let mut builder = FundedStringBuilder::new(&credit);
    for name in &catalogs {
        builder.append_value(name).map_err(status)?;
    }
    let col = builder.finish().map_err(status)?;
    FundedBatch::from_columns(Arc::new(catalogs_schema()), vec![col], row_count).map_err(status)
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

/// Whether `name` is the one that the command asks for, if it asks for one.
fn is_asked(asked: Option<&str>, name: &str) -> bool {
    metadata_step::admits(asked.map(|asked| name == asked))
}

/// Whether `name` fits the pattern of the command, if it has one.
fn fits(pattern: Option<&LikeProgram>, name: &str) -> bool {
    metadata_step::admits(pattern.map(|pattern| pattern.is_match(name)))
}

/// The database and the name of each schema that holds a table and that the command asks for, in order.
fn schema_rows(
    catalog: &StatementRead, command: &CommandGetDbSchemas, memory: &Arc<MemoryBudget>,
) -> Result<Vec<(String, String)>, Status> {
    let asked = command.catalog.as_deref();
    let scope = AllocationScope::new(memory).map_err(status)?;
    let mut schemas = LikePatterns::new(Some('\\'), false, &scope);
    let pattern = compile_filter(&mut schemas, command.db_schema_filter_pattern.as_deref())?;
    let mut rows = Vec::new();
    for database in catalog.database_names().filter(|database| is_asked(asked, database)) {
        let names = catalog.table_names(database, memory).map_err(status)?;
        let mut previous: Option<&str> = None;
        for table in names.rows() {
            let schema = table.schema.as_str();
            let is_new = metadata_step::is_new_schema(previous.map(|previous| previous == schema));
            previous = Some(schema);
            if is_new && fits(pattern, schema) {
                rows.push((database.to_owned(), schema.to_owned()));
            }
        }
    }
    rows.sort_unstable();
    Ok(rows)
}

fn build_schemas_batch(rows: &[(String, String)], memory: &Arc<MemoryBudget>) -> Result<FundedBatch, Status> {
    let credit = Credit::new(memory);
    let mut catalog_col = FundedStringBuilder::new(&credit);
    let mut schema_col = FundedStringBuilder::new(&credit);
    for (database, schema) in rows {
        catalog_col.append_value(database).map_err(status)?;
        schema_col.append_value(schema).map_err(status)?;
    }
    FundedBatch::from_columns(
        Arc::new(db_schemas_schema()),
        vec![catalog_col.finish().map_err(status)?, schema_col.finish().map_err(status)?],
        rows.len(),
    )
    .map_err(status)
}

/// The database, the schema and the name of each table that the command asks for, in order.
fn table_rows(
    catalog: &StatementRead, command: &CommandGetTables, memory: &Arc<MemoryBudget>,
) -> Result<Vec<(String, String, String)>, Status> {
    let asked = command.catalog.as_deref();
    let named = command.table_types.iter().any(|kind| kind == "TABLE");
    let wanted = metadata_step::wants_tables(command.table_types.len(), named);
    let scope = AllocationScope::new(memory).map_err(status)?;
    let mut schema_patterns = LikePatterns::new(Some('\\'), false, &scope);
    let mut table_patterns = LikePatterns::new(Some('\\'), false, &scope);
    let schemas = compile_filter(&mut schema_patterns, command.db_schema_filter_pattern.as_deref())?;
    let names = compile_filter(&mut table_patterns, command.table_name_filter_pattern.as_deref())?;
    let mut rows = Vec::new();
    for database in catalog.database_names().filter(|database| wanted && is_asked(asked, database)) {
        let tables = catalog.table_names(database, memory).map_err(status)?;
        let kept = tables.rows().iter().filter(|table| fits(schemas, &table.schema) && fits(names, &table.table));
        rows.extend(kept.map(|table| (database.to_owned(), table.schema.clone(), table.table.clone())));
    }
    rows.sort_unstable();
    Ok(rows)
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

fn build_tables_batch(
    catalog: &StatementRead, rows: &[(String, String, String)], include_schema: bool, memory: &Arc<MemoryBudget>,
) -> Result<FundedBatch, Status> {
    let credit = Credit::new(memory);
    let mut catalog_col = FundedStringBuilder::new(&credit);
    let mut schema_col = FundedStringBuilder::new(&credit);
    let mut table_col = FundedStringBuilder::new(&credit);
    let mut type_col = FundedStringBuilder::new(&credit);
    let mut ipc_col = include_schema.then(|| FundedBinaryBuilder::new(&credit));
    for (database, schema, table) in rows {
        catalog_col.append_value(database).map_err(status)?;
        schema_col.append_value(schema).map_err(status)?;
        table_col.append_value(table).map_err(status)?;
        type_col.append_value("TABLE").map_err(status)?;
        if let Some(ipc) = ipc_col.as_mut() {
            let message = table_message(catalog, database, TableRef::new(schema, table), memory)?;
            ipc.append_value(message.as_ref()).map_err(status)?;
        }
    }
    let mut cols = vec![
        catalog_col.finish().map_err(status)?,
        schema_col.finish().map_err(status)?,
        table_col.finish().map_err(status)?,
        type_col.finish().map_err(status)?,
    ];
    if let Some(ipc) = ipc_col {
        cols.push(ipc.finish().map_err(status)?);
    }
    FundedBatch::from_columns(Arc::new(tables_schema(include_schema)), cols, rows.len()).map_err(status)
}

impl Service {
    pub fn metadata_schema(&self, command: &Command) -> Result<wire::OwnedSchema, Status> {
        wire::OwnedSchema::build(65_536, self.memory(), || match command {
            Command::CommandGetCatalogs(_) => Ok(catalogs_schema()),
            Command::CommandGetDbSchemas(_) => Ok(db_schemas_schema()),
            Command::CommandGetTables(command) => Ok(tables_schema(command.include_schema)),
            Command::CommandGetTableTypes(_) => Ok(table_types_schema()),
            Command::CommandGetSqlInfo(_) => sql_info_schema(),
            _ => Err(unsupported()),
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

    async fn metadata_batch(&self, call: &Call, command: &Command) -> Result<(FundedBatch, Option<StatementRead>), Status> {
        let memory = self.memory();
        let batch = match command {
            Command::CommandGetSqlInfo(command) => self.sql_info(&command.info)?,
            Command::CommandGetTableTypes(_) => {
                self.connection(call, &call.database).await?;
                build_table_types_batch(memory)?
            }
            Command::CommandGetCatalogs(_) => {
                self.connection(call, &call.database).await?;
                build_catalogs_batch(vec![call.session.placed_database().to_owned()], memory)?
            }
            Command::CommandGetDbSchemas(command) => {
                let catalog = self.metadata_catalog(call).await?;
                let batch = build_schemas_batch(&schema_rows(&catalog, command, memory)?, memory)?;
                return Ok((batch, Some(catalog)));
            }
            Command::CommandGetTables(command) => {
                let catalog = self.metadata_catalog(call).await?;
                let rows = table_rows(&catalog, command, memory)?;
                let batch = build_tables_batch(&catalog, &rows, command.include_schema, memory)?;
                return Ok((batch, Some(catalog)));
            }
            _ => return Err(unsupported()),
        };
        Ok((batch, None))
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
        for data in wire::Encoder::new(batch.schema().as_ref(), &memory)?.batch(batch.as_record_batch(), &memory)? {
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
            let batch = build_table_types_batch(&memory).unwrap();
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
        let table_types = build_table_types_batch(&memory).unwrap();
        assert_eq!(table_types.num_rows(), 1);
        assert!(table_types.retained_bytes() > 0);
        drop(table_types);
        assert_eq!(memory.used_bytes(), 0);

        let catalogs = build_catalogs_batch(vec!["zeta".into(), "alpha".into()], &memory).unwrap();
        assert_eq!(catalogs.num_rows(), 2);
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
