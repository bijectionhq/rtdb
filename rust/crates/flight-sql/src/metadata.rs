use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_flight::{
    FlightData,
    sql::{Command, SqlInfo, SqlSupportedTransaction},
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
use rtdb_value::id::TableRef;
use tonic::{Response, Status};

use crate::service::{Call, Output, Service};
use rtdb_grpc::status::{arrow, cancelled, flight_unsupported as unsupported};
use rtdb_wire::grpc::anomaly as status;
use rtdb_grpc::arrow as wire;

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
        match value {
            SqlInfoEntry::String(text) => {
                let offset = i32::try_from(string_values.len())
                    .map_err(|_| Status::internal("SqlInfo union offset overflow"))?;
                string_values.append_value(text).map_err(status)?;
                type_ids.append(0).map_err(status)?;
                offsets.append(offset).map_err(status)?;
            }
            SqlInfoEntry::Bitmask(bits) => {
                let offset = i32::try_from(bitmask_values.len())
                    .map_err(|_| Status::internal("SqlInfo union offset overflow"))?;
                bitmask_values.append_value(*bits).map_err(status)?;
                type_ids.append(3).map_err(status)?;
                offsets.append(offset).map_err(status)?;
            }
        }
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

fn after_first(text: &str) -> &str {
    let mut chars = text.chars();
    chars.next();
    chars.as_str()
}

fn sql_like_matches(mut value: &str, mut pattern: &str) -> bool {
    let mut star: Option<(&str, &str)> = None;
    while let Some(vc) = value.chars().next() {
        let mut pchars = pattern.chars();
        match pchars.next() {
            Some('%') => {
                pattern = pchars.as_str();
                star = Some((pattern, value));
            }
            Some('\\') => {
                let matched = match pchars.next() {
                    Some(escaped) => vc == escaped,
                    None => vc == '\\',
                };
                if matched {
                    value = after_first(value);
                    pattern = pchars.as_str();
                } else if let Some((sp, sv)) = star {
                    let next_sv = after_first(sv);
                    star = Some((sp, next_sv));
                    value = next_sv;
                    pattern = sp;
                } else {
                    return false;
                }
            }
            Some('_') => {
                value = after_first(value);
                pattern = pchars.as_str();
            }
            Some(pc) if pc == vc => {
                value = after_first(value);
                pattern = pchars.as_str();
            }
            _ => {
                if let Some((sp, sv)) = star {
                    let next_sv = after_first(sv);
                    star = Some((sp, next_sv));
                    value = next_sv;
                    pattern = sp;
                } else {
                    return false;
                }
            }
        }
    }
    pattern.bytes().all(|b| b == b'%')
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
        let includes = |info: SqlInfo| requested.is_empty() || requested.contains(&(info as u32));
        let millis = |timeout: std::time::Duration| timeout.as_millis().min(i32::MAX as u128) as i32;
        let mut entries = BTreeMap::new();
        for (info, value) in [
            (SqlInfo::FlightSqlServerName, driver.server_name),
            (SqlInfo::FlightSqlServerVersion, rtdb_lang::env::version::runtime_version()),
        ] {
            if includes(info) {
                entries.insert(info as u32, SqlInfoEntry::String(value));
            }
        }
        let tx_support = if driver.supports_transactions {
            SqlSupportedTransaction::Transaction as i32
        } else {
            SqlSupportedTransaction::None as i32
        };
        for (info, value) in [
            (SqlInfo::FlightSqlServerTransaction, tx_support),
            (SqlInfo::FlightSqlServerStatementTimeout, millis(self.0.transport.prepared_statement_idle_timeout)),
            (SqlInfo::FlightSqlServerTransactionTimeout, millis(self.0.transport.transaction_idle_timeout)),
        ] {
            if includes(info) {
                entries.insert(info as u32, SqlInfoEntry::Bitmask(value));
            }
        }
        build_sql_info_batch(&entries, self.memory())
    }

    pub async fn metadata_stream(&self, call: Call, command: Command) -> Result<Response<Output<FlightData>>, Status> {
        self.metadata_schema(&command).map_err(|error| call.error(error))?;
        let work = async {
            let memory = self.memory();
            let batch = match command {
                Command::CommandGetSqlInfo(command) => self.sql_info(&command.info)?,
                Command::CommandGetTableTypes(_) => {
                    self.connection(&call, &call.database).await?;
                    build_table_types_batch(memory)?
                }
                Command::CommandGetCatalogs(_) => {
                    let names = if let Some(database) = call.session.placed_database() {
                        self.connection(&call, &call.database).await?;
                        vec![database.to_owned()]
                    } else {
                        let databases = self.0.node.catalog().open_database_map();
                        let mut names = Vec::new();
                        for database in databases.keys() {
                            if self.admits_catalog(&call, database)? {
                                names.push(database.to_owned());
                            }
                        }
                        names
                    };
                    build_catalogs_batch(names, memory)?
                }
                command => {
                    let connection = self.connection(&call, &call.database).await?;
                    let mut native = connection.borrow().await?;
                    let token = native.state().cancellation().child_token();
                    let _cancel = token.clone().drop_guard();
                    let context = native.open_statement_read(&token, false).await.map_err(status)?;
                    let catalog = &context;
                    match command {
                        Command::CommandGetDbSchemas(command) => {
                            let filter = command.catalog.as_deref();
                            let schema_pattern = command.db_schema_filter_pattern.as_deref();
                            let mut rows: Vec<(String, String)> = Vec::new();
                            for database in catalog
                                .database_names()
                                .filter(|database| filter.is_none_or(|name| *database == name))
                            {
                                let names = catalog.table_names(database, memory).map_err(status)?;
                                let mut previous = None;
                                for table in names.rows() {
                                    let schema = table.schema.as_str();
                                    if previous == Some(schema) {
                                        continue;
                                    }
                                    previous = Some(schema);
                                    if schema_pattern.is_none_or(|pattern| sql_like_matches(schema, pattern)) {
                                        rows.push((database.to_owned(), schema.to_owned()));
                                    }
                                }
                            }
                            rows.sort_unstable();
                            let credit = Credit::new(memory);
                            let mut catalog_col = FundedStringBuilder::new(&credit);
                            let mut schema_col = FundedStringBuilder::new(&credit);
                            for (database, schema) in &rows {
                                catalog_col.append_value(database).map_err(status)?;
                                schema_col.append_value(schema).map_err(status)?;
                            }
                            FundedBatch::from_columns(
                                Arc::new(db_schemas_schema()),
                                vec![
                                    catalog_col.finish().map_err(status)?,
                                    schema_col.finish().map_err(status)?,
                                ],
                                rows.len(),
                            )
                            .map_err(status)?
                        }
                        Command::CommandGetTables(command) => {
                            let filter = command.catalog.as_deref();
                            let includes_table = command.table_types.is_empty()
                                || command.table_types.iter().any(|kind| kind == "TABLE");
                            let schema_pattern = command.db_schema_filter_pattern.as_deref();
                            let table_pattern = command.table_name_filter_pattern.as_deref();
                            let mut rows: Vec<(String, String, String)> = Vec::new();
                            for database in catalog
                                .database_names()
                                .filter(|database| includes_table && filter.is_none_or(|name| *database == name))
                            {
                                let tables = catalog.table_names(database, memory).map_err(status)?;
                                for table in tables.rows() {
                                    if schema_pattern
                                        .is_some_and(|pattern| !sql_like_matches(&table.schema, pattern))
                                        || table_pattern
                                            .is_some_and(|pattern| !sql_like_matches(&table.table, pattern))
                                    {
                                        continue;
                                    }
                                    rows.push((
                                        database.to_owned(),
                                        table.schema.clone(),
                                        table.table.clone(),
                                    ));
                                }
                            }
                            rows.sort_unstable();
                            let credit = Credit::new(memory);
                            let mut catalog_col = FundedStringBuilder::new(&credit);
                            let mut schema_col = FundedStringBuilder::new(&credit);
                            let mut table_col = FundedStringBuilder::new(&credit);
                            let mut type_col = FundedStringBuilder::new(&credit);
                            let mut ipc_col = command.include_schema.then(|| FundedBinaryBuilder::new(&credit));
                            for (database, schema, table) in &rows {
                                catalog_col.append_value(database).map_err(status)?;
                                schema_col.append_value(schema).map_err(status)?;
                                table_col.append_value(table).map_err(status)?;
                                type_col.append_value("TABLE").map_err(status)?;
                                if let Some(ipc) = ipc_col.as_mut() {
                                    let name = TableRef::new(schema, table);
                                    let (binding_table, _binding) = catalog
                                        .table_binding(database, name, memory)
                                        .map_err(status)?
                                        .ok_or_else(|| {
                                            Status::internal("Selected table is missing from its captured catalog")
                                        })?;
                                    let message = encode_table_schema(
                                        binding_table.columns.iter().map(|(name, ty)| (name.as_str(), ty)),
                                        memory,
                                    )?;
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
                            FundedBatch::from_columns(
                                Arc::new(tables_schema(command.include_schema)),
                                cols,
                                rows.len(),
                            )
                            .map_err(status)?
                        }
                        _ => return Err(unsupported()),
                    }
                }
            };
            Ok::<_, Status>(batch)
        };
        let batch = call
            .cancellation
            .run_until_cancelled(work)
            .await
            .ok_or_else(cancelled)
            .and_then(|result| result)
            .map_err(|error| call.error(error))?;
        let headers = call.response(())?.metadata().clone();
        let memory = Arc::clone(self.memory());
        let stream: Output<FlightData> = Box::pin(async_stream::try_stream! {
            let _call = call;
            if _call.cancellation.is_cancelled() { Err(cancelled())?; }
            yield wire::schema_data(batch.schema().as_ref(), &memory)?;
            for data in wire::Encoder::new(batch.schema().as_ref(), &memory)?.batch(batch.as_record_batch(), &memory)? {
                yield data;
            }
        });
        let mut response = Response::new(stream);
        *response.metadata_mut() = headers;
        Ok(response)
    }
}

fn encode_table_schema<'a, S: AsRef<str> + 'a>(
    columns: impl IntoIterator<Item = (S, &'a rtdb_value::logical::LogicalType)>,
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
    use rtdb_value::logical::{LogicalType, ScalarType};

    #[test]
    fn table_schema_ipc_patches_extended_decimals_without_internal_metadata() {
        let memory = MemoryBudget::new(1 << 20);
        let decimal = LogicalType::Scalar(ScalarType::Decimal { precision: 38, scale: 200, bit_width: 128 });
        let encoded = encode_table_schema([("amount", &decimal)], &memory).unwrap();
        let decoded = rtdb_format::ipc::read_schema_message(&encoded).unwrap();
        assert_eq!(rtdb_columnar::from_field(decoded.field(0)).unwrap(), decimal);
        let length = i32::from_le_bytes(encoded[4..8].try_into().unwrap()) as usize;
        let message = arrow_ipc::root_as_message(&encoded[8..8 + length]).unwrap();
        let fb_schema = message.header_as_schema().unwrap();
        let fb_field = fb_schema.fields().unwrap().get(0);
        assert!(fb_field.custom_metadata().is_none_or(|entries| entries.is_empty()));
        let fb_decimal = fb_field.type_as_decimal().unwrap();
        assert_eq!((fb_decimal.precision(), fb_decimal.scale(), fb_decimal.bitWidth()), (38, 200, 128));
    }

    #[test]
    fn sql_like_pattern_matching_handles_wildcards_and_escapes() {
        assert!(sql_like_matches("public", "public"));
        assert!(sql_like_matches("public", "pub%"));
        assert!(sql_like_matches("public", "%lic"));
        assert!(sql_like_matches("public", "p_bl_c"));
        assert!(!sql_like_matches("public", "p_bc"));
        assert!(sql_like_matches("a%b_c", r"a\%b\_c"));
        assert!(!sql_like_matches("axb_c", r"a\%b\_c"));
        assert!(sql_like_matches("", "%"));
        assert!(!sql_like_matches("", "_"));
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
