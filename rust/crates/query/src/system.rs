use std::collections::{btree_map::Entry, BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
#[cfg(test)]
use arrow_array::ArrayRef;
use futures::{StreamExt, stream::BoxStream};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::log::proto::ArtefactRecord;
use rtdb_columnar::object_keys::TrieKey;
use rtdb_fold_persisted::inventory::{CatalogTrie, TrieState};
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_plan::{CatalogUser, Scan, SystemTable, TableBinding, TableSource};
use rtdb_observe::{CatalogMetric, CatalogRows};
use rtdb_pg_codec::{PgType, pg_name_oid, pg_table_oid};
use rtdb_value::{error::{Anomaly, Result}, logical::{LogicalType, ScalarType}, id::TableRef};

use {rtdb_query_columnar::{BatchCursor, ColumnBatch}, crate::{context::{Execution, QueryContext}, invalid}};
use rtdb_query_operators::system::{CatalogColumns, Cell, checked, definition, instant, scale, size_error, type_scratch_bound};
#[cfg(test)]
use rtdb_query_columnar::Column;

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
        if page.row_count() == self.context.options.batch_rows { self.finish() } else { Ok(None) }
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

enum RuntimeRows {
    None,
    Users(CatalogRows<CatalogUser>),
    Roles { users: CatalogRows<CatalogUser>, memberships: CatalogRows<(String, String)> },
    Memberships(CatalogRows<(String, String)>),
    Metrics(CatalogRows<CatalogMetric>),
    OrderedIndexes(CatalogRows<crate::OrderedIndexStorage>),
}

pub(crate) struct SystemCursor {
    scan: Option<Scan>,
    context: Arc<QueryContext>,
    pages: Option<(BoxStream<'static, Result<ColumnBatch>>, Arc<MemoryReservation>)>,
}

impl SystemCursor {
    pub fn new(scan: Scan, execution: Execution) -> Self {
        Self { scan: Some(scan), context: execution.context, pages: None }
    }
}

#[async_trait]
impl BatchCursor for SystemCursor {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        if let Err(error) = self.context.check_cancelled() {
            self.scan = None;
            self.pages = None;
            return Err(error);
        }
        if let Some(scan) = self.scan.take() {
            let pages = catalog_pages(scan, Arc::clone(&self.context));
            let reservation = self.context.memory.reserve(checked(128, std::mem::size_of_val(&pages))?)?;
            self.pages = Some((Box::pin(pages), reservation));
        }
        let Some((pages, _)) = &mut self.pages else { return Ok(None); };
        let next = pages.next().await.transpose();
        if !matches!(&next, Ok(Some(_))) { self.pages = None; }
        next
    }
}

async fn runtime_rows(kind: SystemTable, scan: &Scan, context: &QueryContext) -> Result<RuntimeRows> {
    let runtime = || context.catalog.runtime.as_ref().ok_or_else(|| {
        Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.query/catalog-runtime-unavailable", "Runtime catalog provider was not supplied")
    });
    Ok(match kind {
        SystemTable::PgUser => RuntimeRows::Users(runtime()?.users()?),
        SystemTable::PgRoles => RuntimeRows::Roles { users: runtime()?.users()?, memberships: runtime()?.memberships().await? },
        SystemTable::PgAuthMembers => RuntimeRows::Memberships(runtime()?.memberships().await?),
        SystemTable::MetricsTimers | SystemTable::MetricsGauges | SystemTable::MetricsCounters => RuntimeRows::Metrics(runtime()?.sample().await?),
        SystemTable::LiveOrderedIndexStorage => {
            let inventory = context.catalog.ordered_indexes.as_ref().ok_or_else(|| {
                Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.query/catalog-runtime-unavailable", "Ordered index inventory provider was not supplied")
            })?;
            RuntimeRows::OrderedIndexes(inventory.sample(&scan.table.name.database, context).await?)
        }
        _ => RuntimeRows::None,
    })
}

fn catalog_pages(scan: Scan, context: Arc<QueryContext>) -> impl futures::Stream<Item = Result<ColumnBatch>> + Send {
    async_stream::try_stream! {
        let database = &scan.table.name.database;
        let TableSource::System(kind) = scan.table.source() else {
            Err(Anomaly::fault("rtdb.query/catalog-table", "Declared system catalog has no row producer"))?;
            unreachable!()
        };
        let runtime = runtime_rows(kind, &scan, &context).await?;
        context.check_cancelled()?;

        let names = match kind {
            SystemTable::Tables | SystemTable::Columns
            | SystemTable::PgTables | SystemTable::PgClass | SystemTable::PgAttribute | SystemTable::PgStatUserTables
            | SystemTable::LiveTables | SystemTable::LiveColumns | SystemTable::TrieStats | SystemTable::LiveTrieArtefacts => {
                let names = context.catalog.table_names_reserved(database, &context.memory)?;
                for (index, table) in names.rows().iter().enumerate() {
                    context.check_cancelled_at(index)?;
                    context.catalog.catalog_table_oid(database, table)?;
                }
                Some(names)
            }
            _ => None,
        };
        let names = names.as_ref().map_or(&[][..], CatalogRows::rows);
        let tables = || names.iter().filter(|name| visible_table(name));
        let physical_tables = || names.iter().filter(|name| definition(name).is_none());
        let projected = |name: &str| scan.columns.iter().any(|column| column.name == name);
        let mut output = CatalogPages { context: &context, scan: &scan, page: None };

        match kind {
            SystemTable::Tables => for table in tables() {
                if let Some(page) = record!(output, [
                    ("table_catalog", Cell::Str(database)), ("table_schema", Cell::Str(&table.schema)), ("table_name", Cell::Str(&table.table)),
                    ("table_type", Cell::Str(if definition(table).is_some() { "VIEW" } else { "BASE TABLE" })),
                ])? { yield page; }
            },
            SystemTable::Schemata => for schema in namespaces() {
                if let Some(page) = record!(output, [("catalog_name", Cell::Str(database)), ("schema_name", Cell::Str(schema)), ("schema_owner", Cell::Str("xtdb"))])? { yield page; }
            },
            SystemTable::Columns | SystemTable::PgAttribute => {
                let bindings = column_bindings(&context, database, tables())?;
                let information_schema = kind == SystemTable::Columns;
                let pg_projected = if information_schema {
                    ["data_type", "udt_name", "numeric_precision", "numeric_precision_radix", "numeric_scale"].into_iter().any(projected)
                } else {
                    ["atttypid", "attlen"].into_iter().any(projected)
                };
                let xt_type_projected = information_schema && projected("xt_type");
                let _defaults = context.memory.reserve(512)?;
                let defaults = temporal_defaults();
                // A later field's invalid type must still fail the first pull, even for a short read.
                for binding in bindings.rows() {
                    context.check_cancelled()?;
                    let order = column_order(binding, &context.memory)?;
                    for (index, (_, ty)) in ordered_columns(binding, &defaults, order.as_ref()).enumerate() {
                        context.check_cancelled_at(index)?;
                        ordinal(index)?;
                        validate_pg_type(ty)?;
                        if xt_type_projected { ty.validate_type_form()?; }
                    }
                }

                for binding in bindings.rows() {
                    context.check_cancelled()?;
                    let order = column_order(binding, &context.memory)?;
                    for (index, (name, ty)) in ordered_columns(binding, &defaults, order.as_ref()).enumerate() {
                        let ordinal = ordinal(index)?;
                        let pg = if pg_projected {
                            let _scratch = context.memory.reserve(type_scratch_bound(ty)?)?;
                            column_pg_type(ty)?
                        } else {
                            PgType::Text
                        };
                        let page = if information_schema {
                            let precision = match pg { PgType::Int2 => Some(16), PgType::Int4 => Some(32), PgType::Int8 => Some(64), PgType::Float4 => Some(24), PgType::Float8 => Some(53), _ => None };
                            record!(output, [
                                ("table_catalog", Cell::Str(database)), ("table_schema", Cell::Str(&binding.name.table.schema)), ("table_name", Cell::Str(&binding.name.table.table)),
                                ("column_name", Cell::Str(name)), ("data_type", Cell::Str(pg.data_type())), ("udt_schema", Cell::Str("pg_catalog")), ("udt_name", Cell::Str(pg.descriptor().name)),
                                ("ordinal_position", Cell::I32(ordinal)), ("column_default", Cell::Null), ("is_nullable", Cell::Str(if column_nullable(ty) { "YES" } else { "NO" })),
                                ("is_identity", Cell::Str("NO")), ("is_generated", Cell::Str("NEVER")), ("numeric_precision", precision.map(Cell::I32).unwrap_or(Cell::Null)),
                                ("numeric_precision_radix", precision.map(|_| Cell::I32(2)).unwrap_or(Cell::Null)),
                                ("numeric_scale", if matches!(pg, PgType::Int2 | PgType::Int4 | PgType::Int8) { Cell::I32(0) } else { Cell::Null }),
                                ("xt_type", Cell::Type(ty)),
                            ])?
                        } else {
                            let descriptor = pg.descriptor();
                            record!(output, [
                                ("attrelid", Cell::I32(pg_table_oid(binding.oid, &binding.name.table))), ("attname", Cell::Str(name)),
                                ("atttypid", Cell::I32(descriptor.oid)), ("attlen", Cell::I32(i32::from(descriptor.length))),
                                ("attnum", Cell::I32(ordinal)), ("attisdropped", Cell::Bool(false)), ("attnotnull", Cell::Bool(false)),
                                ("atttypmod", Cell::I32(-1)), ("attidentity", Cell::Str("")), ("attgenerated", Cell::Str("")), ("attcompression", Cell::Str("")),
                            ])?
                        };
                        if let Some(page) = page { yield page; }
                    }
                }
            }
            SystemTable::PgTables => for table in tables() {
                if let Some(page) = record!(output, [("schemaname", Cell::Str(&table.schema)), ("tablename", Cell::Str(&table.table)), ("tableowner", Cell::Str("xtdb")), ("tablespace", Cell::Null)])? { yield page; }
            },
            SystemTable::PgClass => for table in tables() {
                if let Some(page) = record!(output, [
                    ("oid", Cell::I32(pg_table_oid(context.catalog.catalog_table_oid(database, table)?, table))), ("relname", Cell::Str(&table.table)), ("relnamespace", Cell::I32(pg_name_oid(&table.schema))),
                    ("relowner", Cell::I32(pg_name_oid("xtdb"))), ("relkind", Cell::Str("r")), ("relam", Cell::I32(2)), ("relchecks", Cell::I32(0)),
                    ("relhasindex", Cell::Bool(true)), ("relhasrules", Cell::Bool(false)), ("relhastriggers", Cell::Bool(false)), ("relrowsecurity", Cell::Bool(false)),
                    ("relforcerowsecurity", Cell::Bool(false)), ("relispartition", Cell::Bool(false)), ("reltablespace", Cell::I32(0)), ("reloftype", Cell::I32(0)),
                    ("relpersistence", Cell::Str("p")), ("relreplident", Cell::Str("d")), ("reltoastrelid", Cell::I32(0)),
                ])? { yield page; }
            },
            SystemTable::PgType => for ty in PgType::ALL {
                let descriptor = ty.descriptor();
                if let Some(page) = record!(output, [
                    ("oid", Cell::I32(descriptor.oid)), ("typname", Cell::Str(descriptor.name)), ("typnamespace", Cell::I32(pg_name_oid("pg_catalog"))), ("typowner", Cell::I32(pg_name_oid("xtdb"))),
                    ("typtype", Cell::Str("b")), ("typcategory", Cell::Char(descriptor.category)), ("typbasetype", Cell::I32(0)), ("typnotnull", Cell::Bool(false)), ("typtypmod", Cell::I32(-1)),
                    ("typrelid", Cell::I32(0)), ("typelem", Cell::I32(descriptor.element_oid.unwrap_or(0))), ("typarray", Cell::I32(descriptor.array_oid.unwrap_or(0))),
                    ("typsend", Cell::Str(descriptor.send)), ("typreceive", Cell::Str(descriptor.receive)), ("typinput", Cell::Str(descriptor.input.unwrap_or(""))), ("typoutput", Cell::Str(descriptor.output.unwrap_or(""))),
                ])? { yield page; }
            },
            SystemTable::PgNamespace => for namespace in namespaces() {
                if let Some(page) = record!(output, [("oid", Cell::I32(pg_name_oid(namespace))), ("nspname", Cell::Str(namespace)), ("nspowner", Cell::I32(pg_name_oid("xtdb"))), ("nspacl", Cell::Null)])? { yield page; }
            },
            SystemTable::PgProc => {
                if let Some(page) = record!(output, [("oid", Cell::I32(pg_name_oid("array_in"))), ("proname", Cell::Str("array_in")), ("pronamespace", Cell::I32(pg_name_oid("pg_catalog")))])? { yield page; }
            }
            SystemTable::PgDatabase => for database in context.catalog.database_names() {
                if let Some(page) = record!(output, [("oid", Cell::I32(pg_name_oid(database))), ("datname", Cell::Str(database)), ("datallowconn", Cell::Bool(true)), ("datistemplate", Cell::Bool(false)), ("datcollate", Cell::Str("C"))])? { yield page; }
            },
            SystemTable::PgStatUserTables => for table in tables() {
                if let Some(page) = record!(output, [("relid", Cell::I32(pg_table_oid(context.catalog.catalog_table_oid(database, table)?, table))), ("schemaname", Cell::Str(&table.schema)), ("relname", Cell::Str(&table.table)), ("n_live_tup", Cell::I64(0))])? { yield page; }
            },
            SystemTable::PgSettings => {
                if let Some(page) = record!(output, [("name", Cell::Str("max_index_keys")), ("setting", Cell::Str("32"))])? { yield page; }
            }
            SystemTable::PgRange => {
                if let Some(page) = record!(output, [("rngtypid", Cell::I32(3910)), ("rngsubtype", Cell::I32(1184)), ("rngmultitypid", Cell::I32(4534)), ("rngcollation", Cell::I32(0)), ("rngsubopc", Cell::I32(3127)), ("rngcanonical", Cell::Str("")), ("rngsubdiff", Cell::Str("tstzrange_subdiff"))])? { yield page; }
            }
            SystemTable::PgAm => for (oid, name, handler, ty) in [(2, "heap", "heap_tableam_handler", "t"), (403, "btree", "bthandler", "i"), (405, "hash", "hashhandler", "i")] {
                if let Some(page) = record!(output, [("oid", Cell::I32(oid)), ("amname", Cell::Str(name)), ("amhandler", Cell::Str(handler)), ("amtype", Cell::Str(ty))])? { yield page; }
            },
            SystemTable::PgUser => {
                let users = match &runtime {
                    RuntimeRows::Users(users) => users,
                    _ => Err(invalid("catalog-runtime", "User snapshot is absent"))?,
                };
                for user in users.rows() {
                    if let Some(page) = record!(output, [("usename", Cell::Str(&user.name)), ("usesuper", Cell::Bool(user.superuser)), ("passwd", Cell::Null)])? { yield page; }
                }
            }
            SystemTable::PgRoles => {
                let (users, memberships) = match &runtime {
                    RuntimeRows::Roles { users, memberships } => (users, memberships),
                    _ => Err(invalid("catalog-runtime", "Role snapshot is absent"))?,
                };
                let entries = checked(users.rows().len(), scale(memberships.rows().len(), 2)?)?;
                let entry_bytes = 128 + std::mem::size_of::<(&str, bool, bool)>();
                let _inventory = context.memory.reserve(checked(512, scale(entries, entry_bytes)?)?)?;
                let mut login = BTreeMap::new();
                for (index, user) in users.rows().iter().enumerate() {
                    context.check_cancelled_at(index)?;
                    login.insert(user.name.as_str(), user.superuser);
                }
                for (index, (user, _)) in memberships.rows().iter().enumerate() {
                    context.check_cancelled_at(index)?;
                    login.entry(user.as_str()).or_insert_with(|| context.catalog.runtime.as_ref().is_some_and(|runtime| runtime.is_superuser(user)));
                }
                let mut roles = BTreeSet::new();
                for (index, (_, role)) in memberships.rows().iter().enumerate() {
                    context.check_cancelled_at(index)?;
                    if !login.contains_key(role.as_str()) { roles.insert(role.as_str()); }
                }
                let mut rows: Vec<_> = login.into_iter().map(|(name, superuser)| (name, superuser, true))
                    .chain(roles.into_iter().map(|name| (name, false, false))).collect();
                rows.sort_unstable_by(|(left, _, left_login), (right, _, right_login)| {
                    right_login.cmp(left_login).then_with(|| catalog_name_order(left, right))
                });
                for (name, superuser, login) in rows {
                    if let Some(page) = record!(output, [("oid", Cell::I32(pg_name_oid(name))), ("rolname", Cell::Str(name)), ("rolsuper", Cell::Bool(superuser)), ("rolcanlogin", Cell::Bool(login))])? { yield page; }
                }
            }
            SystemTable::PgAuthMembers => {
                let memberships = match &runtime {
                    RuntimeRows::Memberships(memberships) => memberships,
                    _ => Err(invalid("catalog-runtime", "Membership snapshot is absent"))?,
                };
                for (user, role) in memberships.rows() {
                    if let Some(page) = record!(output, [("roleid", Cell::I32(pg_name_oid(role))), ("member", Cell::I32(pg_name_oid(user))), ("grantor", Cell::Null), ("admin_option", Cell::Bool(false))])? { yield page; }
                }
            }
            SystemTable::MetricsTimers | SystemTable::MetricsGauges | SystemTable::MetricsCounters => {
                let metrics = match &runtime {
                    RuntimeRows::Metrics(metrics) => metrics,
                    _ => Err(invalid("catalog-runtime", "Telemetry snapshot is absent"))?,
                };
                for (index, metric) in metrics.rows().iter().enumerate() {
                    context.check_cancelled_at(index)?;
                    if let Some(page) = metric_record(&mut output, kind, metric)? { yield page; }
                }
            }
            SystemTable::Indexes => {
                let snapshots = context.catalog.database(database)?.listed_partitions();
                let mut declarations = BTreeMap::new();
                for snapshot in snapshots {
                    for declaration in snapshot.index_declarations() {
                        declarations.entry((declaration.table.clone(), declaration.name.clone()))
                            .and_modify(|existing: &mut rtdb_format::derived::IndexDeclaration| {
                                if declaration.generation > existing.generation { *existing = declaration.clone(); }
                            })
                            .or_insert_with(|| declaration.clone());
                    }
                }
                for (index, declaration) in declarations.values().enumerate() {
                    context.check_cancelled_at(index)?;
                    let options = match context.side_indexes.spec(&declaration.kind) {
                        Some(codec) => codec.render(&declaration.spec)?,
                        None => BTreeMap::new(),
                    };
                    let table_name = declaration.table.schema_and_table();
                    let generation = i64::try_from(declaration.generation).unwrap_or(i64::MAX);
                    if let Some(page) = record!(output, [
                        ("table", Cell::Str(&table_name)),
                        ("name", Cell::Str(&declaration.name)),
                        ("kind", Cell::Str(declaration.kind.as_str())),
                        ("columns", Cell::Strings(&declaration.columns)),
                        ("partition_columns", Cell::Strings(&declaration.partition_columns)),
                        ("generation", Cell::I64(generation)),
                        ("options", Cell::Tags(&options)),
                    ])? { yield page; }
                }
            }
            SystemTable::LiveTrieArtefacts => {
                let snapshots = context.catalog.database(database)?.partitions();
                let (files, _inventory) = artefact_inventory(&context, snapshots, tables())?;
                for ((table, object), (historical, artefact)) in files {
                    let definition = snapshots.iter()
                        .find_map(|snapshot| snapshot.table_catalog().definition_of(artefact.definition_ordinal()).map(|key| key.id.clone()));
                    if let Some(page) = record!(output, [
                        ("schema_name", Cell::Str(&table.schema)), ("table_name", Cell::Str(&table.table)),
                        ("object_key", Cell::Str(&object)), ("kind", Cell::Str(artefact.kind())),
                        ("definition_name", definition.as_deref().map_or(Cell::Null, Cell::Str)),
                        ("definition_ordinal", Cell::I64(i64::from(artefact.definition_ordinal()))), ("encoding", Cell::Str(artefact.encoding())), ("definition_version", Cell::I64(artefact.definition_version())),
                        ("historical", Cell::Bool(historical)), ("file_size", artefact.file_size.map(Cell::I64).unwrap_or(Cell::Null)),
                    ])? { yield page; }
                }
            }
            SystemTable::LiveOrderedIndexStorage => {
                let indexes = match &runtime {
                    RuntimeRows::OrderedIndexes(indexes) => indexes,
                    _ => Err(invalid("catalog-runtime", "Ordered index inventory is absent"))?,
                };
                for index in indexes.rows() {
                    if let Some(page) = record!(output, [
                        ("schema_name", Cell::Str(&index.table.schema)), ("table_name", Cell::Str(&index.table.table)),
                        ("index_name", Cell::Str(&index.name)), ("definition_version", Cell::I64(index.version)),
                        ("through_block", Cell::I64(index.through_block)), ("file_bytes", Cell::I64(index.bytes)),
                    ])? { yield page; }
                }
            }
            SystemTable::LiveTables => {
                let snapshot = context.catalog.database(database)?;
                // A read across shards lists each table once, its rows summed over every shard's state (SHARD-v1 §4);
                // a database of one shard lists each of its partitions as before.
                let groups: Vec<Vec<&Snapshot>> = if snapshot.is_shared() {
                    vec![snapshot.listed_partitions()]
                } else {
                    snapshot.partitions().iter().map(|partition| vec![partition]).collect()
                };
                for group in groups {
                    for (index, table) in physical_tables().enumerate() {
                        context.check_cancelled_at(index)?;
                        let count: i64 = group.iter().copied().flat_map(|partition| partition.iter_segments(table))
                            .map(|segment| i64::from(segment.row_count())).sum();
                        if count != 0 {
                            if let Some(page) = record!(output, [("schema_name", Cell::Str(&table.schema)), ("table_name", Cell::Str(&table.table)), ("row_count", Cell::I64(count))])? { yield page; }
                        }
                    }
                }
            },
            SystemTable::LiveColumns => {
                let snapshots = context.catalog.database(database)?.listed_partitions();
                if projected("col_type") {
                    for snapshot in snapshots.iter().copied() {
                        for (index, table) in physical_tables().enumerate() {
                            context.check_cancelled_at(index)?;
                            for segment in snapshot.iter_segments(table).filter(|segment| segment.row_count() > 0) {
                                for (index, ty) in segment.column_types().values().enumerate() {
                                    context.check_cancelled_at(index)?;
                                    ty.validate_type_form()?;
                                }
                            }
                        }
                    }
                }
                for snapshot in snapshots.iter().copied() {
                    for (index, table) in physical_tables().enumerate() {
                        context.check_cancelled_at(index)?;
                        for segment in snapshot.iter_segments(table).filter(|segment| segment.row_count() > 0) {
                            for (column, ty) in segment.column_types() {
                                if let Some(page) = record!(output, [("schema_name", Cell::Str(&table.schema)), ("table_name", Cell::Str(&table.table)), ("col_name", Cell::Str(column)), ("col_type", Cell::Type(ty))])? { yield page; }
                            }
                        }
                    }
                }
            }
            SystemTable::TrieStats => {
                let snapshots = context.catalog.database(database)?.listed_partitions();
                if projected("level") {
                    for snapshot in snapshots.iter().copied() {
                        for (index, table) in physical_tables().enumerate() {
                            context.check_cancelled_at(index)?;
                            for (index, trie) in snapshot.trie_catalog().iter_tries(table).enumerate() {
                                context.check_cancelled_at(index)?;
                                trie_level(trie)?;
                            }
                        }
                    }
                }
                for snapshot in snapshots.iter().copied() {
                    for (index, table) in physical_tables().enumerate() {
                        context.check_cancelled_at(index)?;
                        let catalog = snapshot.trie_catalog();
                        let count = catalog.iter_tries(table).count();
                        if count == 0 { continue; }
                        let _inventory = context.memory.reserve(checked(256, scale(count, 4 * std::mem::size_of::<&CatalogTrie>())?)?)?;
                        for trie in catalog.all_tries(table) {
                            if let Some(page) = trie_record(&mut output, table, trie)? { yield page; }
                        }
                    }
                }
            }
            SystemTable::TableConstraints | SystemTable::KeyColumnUsage | SystemTable::ConstraintColumnUsage
            | SystemTable::PgDescription | SystemTable::PgViews | SystemTable::PgMatviews | SystemTable::PgDepend | SystemTable::PgEnum | SystemTable::PgConstraint | SystemTable::PgExtension | SystemTable::PgAttrdef | SystemTable::PgSequence | SystemTable::PgCollation | SystemTable::PgOpclass | SystemTable::PgIndex => {}
        }

        if let Some(page) = output.finish()? { yield page; }
    }
}

fn namespaces() -> impl Iterator<Item = &'static str> { ["information_schema", "pg_catalog", "public", "xt"].into_iter() }

fn visible_table(table: &TableRef) -> bool {
    definition(table).is_none_or(|definition| definition.name().0 != "xt")
}

fn column_bindings<'a>(context: &QueryContext, database: &str, tables: impl Iterator<Item = &'a TableRef> + Clone) -> Result<CatalogRows<TableBinding>> {
    let count = tables.clone().count();
    let bytes = checked(256, scale(count, std::mem::size_of::<TableBinding>())?)?;
    let mut inventory = context.memory.reserve(bytes)?;
    let mut bindings = Vec::with_capacity(count);
    for table in tables {
        context.check_cancelled()?;
        let (binding, mut grant) = context.catalog.binding_reserved(database, table, &context.memory)?
            .ok_or_else(|| invalid("missing-table", "Enumerated table has no binding"))?;
        let bytes = [
            binding.name.database.capacity(), binding.name.table.schema.capacity(), binding.name.table.table.capacity(),
            binding.columns.table_bytes_bound().ok_or_else(size_error)?,
        ].into_iter().try_fold(0, checked)?;
        let bytes = binding.columns.iter().try_fold(bytes, |bytes, (name, ty)| {
            checked(bytes, checked(name.capacity(), scale(ty.retained_bytes()?, 4)?)?)
        })?;
        let grant = Arc::get_mut(&mut grant).expect("A new binding owns its allocation");
        grant.shrink_to(bytes)?;
        Arc::get_mut(&mut inventory).expect("The binding inventory owns its allocation").absorb(grant)?;
        bindings.push(binding);
    }
    Ok(CatalogRows::new(bindings, inventory))
}

type CatalogField<'a> = (&'a str, &'a LogicalType);

fn catalog_name_order(left: &str, right: &str) -> std::cmp::Ordering {
    left.encode_utf16().cmp(right.encode_utf16())
}

fn ordinal_order(left: &str, right: &str) -> std::cmp::Ordering {
    right.starts_with('_').cmp(&left.starts_with('_'))
        .then_with(|| catalog_name_order(left, right))
}

fn column_order<'a>(binding: &'a TableBinding, memory: &Arc<MemoryBudget>) -> Result<Option<CatalogRows<CatalogField<'a>>>> {
    if [true, false].into_iter().all(|system| {
        binding.columns.keys().filter(|name| name.starts_with('_') == system)
            .is_sorted_by(|left, right| !catalog_name_order(left, right).is_gt())
    }) {
        return Ok(None);
    }
    // StructFields preserves insertion order. Only out-of-order bindings need a permutation.
    let inventory = memory.reserve(checked(256, scale(binding.columns.len(), std::mem::size_of::<CatalogField<'_>>())?)?)?;
    let mut ordered = binding.columns.iter().map(|(name, ty)| (name.as_str(), ty)).collect::<Vec<_>>();
    ordered.sort_unstable_by(|(left, _), (right, _)| ordinal_order(left, right));
    Ok(Some(CatalogRows::new(ordered, inventory)))
}

fn temporal_defaults() -> [(&'static str, LogicalType); 4] {
    [("_system_from", instant()), ("_system_to", instant().maybe()),
        ("_valid_from", instant()), ("_valid_to", instant().maybe())]
}

fn ordered_columns<'a>(
    binding: &'a TableBinding,
    defaults: &'a [(&'static str, LogicalType); 4],
    order: Option<&'a CatalogRows<CatalogField<'a>>>,
) -> impl Iterator<Item = CatalogField<'a>> {
    let by_prefix = |system| binding.columns.iter().filter(move |(name, _)| name.starts_with('_') == system).map(|(name, ty)| (name.as_str(), ty));
    let mut explicit = by_prefix(true).chain(by_prefix(false));
    let mut sorted = order.into_iter().flat_map(|order| order.rows().iter().copied());
    let mut fields = std::iter::from_fn(move || if order.is_some() { sorted.next() } else { explicit.next() }).peekable();
    let table = &binding.name.table;
    let has_defaults = !matches!(table.schema.as_str(), "xt" | "pg_catalog" | "information_schema")
        || binding.source() == TableSource::Transactions;
    let mut defaults = defaults.iter().filter(move |(name, _)| has_defaults && !binding.columns.contains_key(*name))
        .map(|(name, ty)| (*name, ty)).peekable();
    std::iter::from_fn(move || match (fields.peek(), defaults.peek()) {
        (Some((field, _)), Some((default, _))) if ordinal_order(default, field).is_lt() => defaults.next(),
        (Some(_), _) => fields.next(),
        (None, _) => defaults.next(),
    })
}

fn ordinal(index: usize) -> Result<i32> { i32::try_from(checked(index, 1)?).map_err(|_| size_error()) }

fn column_pg_type(ty: &LogicalType) -> Result<PgType> {
    Ok(match PgType::from_logical(ty)? { PgType::Default => PgType::Json, PgType::Null => PgType::Text, ty => ty })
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
        LogicalType::Scalar(ScalarType::I8 | ScalarType::U8 | ScalarType::F16) => {
            Err(Anomaly::from_code(
                rtdb_pg_codec::errors::UNSUPPORTED_NUMERIC_WIDTH,
                "PostgreSQL has no mapping for this numeric width",
            ))
        }
        _ => Ok(()),
    }
}

type ArtefactFiles<'a> = BTreeMap<(&'a TableRef, String), (bool, &'a ArtefactRecord)>;

fn artefact_inventory<'a>(
    context: &QueryContext, snapshots: &'a [Snapshot], tables: impl Iterator<Item = &'a TableRef> + Clone,
) -> Result<(ArtefactFiles<'a>, Arc<MemoryReservation>)> {
    let mut inventory = context.memory.reserve(1024)?;
    let mut files = BTreeMap::new();
    for snapshot in snapshots {
        for (index, table) in tables.clone().enumerate() {
            context.check_cancelled_at(index)?;
            let Some(entry) = snapshot.table_entry(table) else { continue; };
            for (index, trie) in snapshot.trie_catalog().iter_tries(table).enumerate() {
                context.check_cancelled_at(index)?;
                if trie.state != TrieState::Live { continue; }
                let historical = trie.key.recency().is_some();
                for artefact in &trie.artefacts {
                    context.check_cancelled()?;
                    let names = [entry.slug.as_str().len(), trie.key.part().len(), artefact.kind().len(), artefact.encoding().len()]
                        .into_iter().try_fold(0, checked)?;
                    let names = artefact.pack_members.iter().try_fold(names, |n, member| checked(n, member.len()))?;
                    let _key_scratch = context.memory.reserve(checked(1024, scale(names, 16)?)?)?;
                    let object = trie.artefact_key(&entry.slug, artefact)?.as_str().to_owned();
                    if artefact.file_size.is_some_and(|size| size < 0) {
                        return Err(invalid("artefact-size", "A published artefact has a negative file size"));
                    }
                    let key_bytes = object.capacity();
                    match files.entry((table, object)) {
                        Entry::Vacant(file) => {
                            let bytes = checked(inventory.bytes(), checked(256, key_bytes)?)?;
                            Arc::get_mut(&mut inventory).expect("The artefact inventory owns its allocation").grow_to(bytes)?;
                            file.insert((historical, artefact));
                        }
                        Entry::Occupied(mut file) => match (file.get().1.file_size, artefact.file_size) {
                            (Some(first), Some(next)) if first != next => {
                                return Err(invalid("artefact-size", "Published sizes disagree for one artefact"));
                            }
                            (None, Some(_)) => { file.insert((historical, artefact)); }
                            _ => {}
                        },
                    }
                }
            }
        }
    }
    Ok((files, inventory))
}

fn trie_level(trie: &CatalogTrie) -> Result<i32> { i32::try_from(trie.key.level()).map_err(|_| size_error()) }

fn trie_record(output: &mut CatalogPages<'_>, table: &TableRef, trie: &CatalogTrie) -> Result<Option<ColumnBatch>> {
    let metadata = trie.metadata.as_ref().filter(|metadata| metadata.temporal_metadata.is_some());
    let temporal = metadata.and_then(|metadata| metadata.temporal_metadata.as_ref());
    record!(output, [
        ("schema_name", Cell::Str(&table.schema)), ("table_name", Cell::Str(&table.table)),
        ("trie_key", Cell::TrieKey(&trie.key)), ("level", Cell::I32(trie_level(trie)?)),
        ("recency", trie.key.recency().map_or(Cell::Null, |date| Cell::Date(date.epoch_day() as i32))),
        ("trie_state", Cell::Str(match trie.state { TrieState::Nascent => "nascent", TrieState::Live => "live", TrieState::Garbage { .. } => "garbage" })),
        ("data_file_size", Cell::I64(trie.data_file_size)), ("row_count", metadata.map(|metadata| Cell::I64(metadata.row_count.unwrap_or_default())).unwrap_or(Cell::Null)),
        ("temporal_metadata", temporal.map_or(Cell::Null, Cell::Temporal)),
    ])
}

fn metric_record(output: &mut CatalogPages<'_>, table: SystemTable, metric: &CatalogMetric) -> Result<Option<ColumnBatch>> {
    let name = metric.name();
    let tags = metric.tags();
    match (table, metric) {
        (SystemTable::MetricsTimers, CatalogMetric::Timer { count, mean_ns, max_ns, p75_ns, p95_ns, p99_ns, p999_ns, .. }) => {
            let duration = |value: &Option<i64>| value.map_or(Cell::Null, Cell::Duration);
            record!(output, [("name", Cell::Str(name)), ("tags", Cell::Tags(tags)),
                ("count", Cell::I64(*count)), ("mean_time", duration(mean_ns)), ("max_time", duration(max_ns)),
                ("p75_time", duration(p75_ns)), ("p95_time", duration(p95_ns)), ("p99_time", duration(p99_ns)), ("p999_time", duration(p999_ns))])
        }
        (SystemTable::MetricsGauges, CatalogMetric::Gauge { value, .. }) => record!(output, [("name", Cell::Str(name)), ("tags", Cell::Tags(tags)), ("value", Cell::F64(*value))]),
        (SystemTable::MetricsCounters, CatalogMetric::Counter { count, .. }) => record!(output, [("name", Cell::Str(name)), ("tags", Cell::Tags(tags)), ("count", Cell::F64(*count))]),
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::{CatalogSnapshot, DatabaseSnapshot, QueryOptions};
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::cache::BufferPool;
    use tokio_util::sync::CancellationToken;

    fn test_context(batch_rows: usize, memory: usize) -> Arc<QueryContext> {
        let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)), crate::open_source);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap();
        let options = QueryOptions { batch_rows, ..Default::default() };
        QueryContext::new(catalog, MemoryBudget::new(memory), rtdb_value::timestamp::Timestamp(0), "UTC", options, &CancellationToken::new()).unwrap()
    }

    fn system_scan(schema: &str, table: &str, projection: &[&str]) -> Scan {
        let binding = definition(&TableRef::new(schema, table)).unwrap().binding("xtdb");
        let mut binder = rtdb_plan::Binder::default();
        let columns = projection.iter().map(|&name| binder.field(name, None, binding.columns[name].clone()).unwrap()).collect();
        Scan {
            table: binding,
            columns,
            valid_time: rtdb_plan::TemporalFilter::Default,
            system_time: rtdb_plan::TemporalFilter::Default,
            predicates: vec![],
            access: rtdb_plan::ScanAccess::default(),
            clamp_valid_time: false,
            nullness: Default::default(),
        }
    }

    #[test]
    fn column_ordinals_merge_temporal_defaults_with_borrowed_fields() {
        let i32_type = LogicalType::Scalar(ScalarType::I32);
        let defaults = temporal_defaults();
        let mut binding = TableBinding::new(rtdb_plan::QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "events") }, None, [
                ("z".into(), i32_type.clone()), ("A".into(), i32_type.clone()),
                ("_valid_to".into(), i32_type.clone()), ("_alpha".into(), i32_type.clone()),
            ].into());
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
        let scan = system_scan("pg_catalog", "pg_namespace", &["oid"]);
        let context = test_context(16, 1 << 16);
        let mut columns = CatalogColumns::new(&scan, &context.memory).unwrap();
        columns.push(|name| match name {
            "oid" => Ok(Cell::I32(7)),
            _ => Err(invalid("catalog-layout", "Catalog value differs from its Arrow field")),
        }).unwrap();
        let page = columns.finish().unwrap();
        let Column::Arrow { array, field, .. } = &page.columns[0] else { panic!("expected Arrow column") };
        assert!(!field.is_nullable());
        assert_eq!(array.as_any().downcast_ref::<arrow_array::Int32Array>().unwrap().values().as_ref(), &[7]);
    }

    #[tokio::test]
    async fn inspection_output_metadata_keeps_catalog_text_buffers_charged() {
        let context = test_context(2, 1 << 16);
        let baseline = context.memory.used_bytes();
        let scan = system_scan("pg_catalog", "pg_namespace", &["nspname", "nspacl"]);
        let schema = rtdb_plan::Schema::new(scan.columns.clone()).unwrap();
        let mut pages = Box::pin(catalog_pages(scan, Arc::clone(&context)));
        let page = pages.next().await.unwrap().unwrap();
        let lease = Arc::downgrade(page.column_reservation(0));
        let bytes = |array: &ArrayRef| array.as_any().downcast_ref::<arrow_array::StringArray>()
            .unwrap().value_data().as_ptr();
        let Column::Arrow { array, .. } = &page.columns[0] else { panic!("expected Arrow column") };
        let address = bytes(array);
        let output = rtdb_query_columnar::result::column_batch(&schema, &context.memory, page).unwrap();
        assert_eq!(bytes(output.batch().column(0)), address);
        assert_eq!(output.batch().column(1).logical_null_count(), 2);
        let text = Arc::clone(output.batch().column(0));
        drop((pages, output));
        assert!(lease.upgrade().is_some());
        drop(text);
        assert!(lease.upgrade().is_none());
        assert_eq!(context.memory.used_bytes(), baseline);
    }

    #[test]
    fn arrow_literal_pages_serialize_with_the_legacy_page_order_and_scalar_types() -> Result<()> {
        use arrow_array::{RecordBatch, Float64Array};
        use rtdb_columnar::{OwnedBatch, to_field};
        use rtdb_plan::{Binder, Expr, LiteralArrowPages, Relation, RelationNode, Schema};
        use rtdb_value::value::Value;

        let memory = MemoryBudget::new(1 << 20);
        let double = LogicalType::Scalar(ScalarType::F64).maybe();
        let field = Binder::default().field("x", None, double.clone())?;
        let schema = Schema::new(vec![field])?;
        let bits = f64::from_bits(0x7ff8_0000_0000_0001);
        let record = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![to_field("x", &double)?])),
            vec![Arc::new(Float64Array::from(vec![Some(99.0), Some(-0.0), None, Some(bits)]))],
        ).unwrap();
        let arrow = Relation::new(schema.clone(), RelationNode::ArrowLiteralPages {
            pages: LiteralArrowPages::new([(1, 2), (0, 0), (3, 1)].into_iter()
                .map(|(offset, len)| OwnedBatch::new(record.slice(offset, len), &memory))
                .collect::<Result<_>>()?),
        })?;
        let legacy = Relation::new(schema, RelationNode::LiteralPages { pages: vec![
            vec![vec![Expr::Literal(Value::F64(-0.0))], vec![Expr::Literal(Value::Null)]],
            vec![],
            vec![vec![Expr::Literal(Value::F64(bits))]],
        ] })?;
        let bytes = serde_json::to_vec(&arrow).unwrap();
        assert_eq!(bytes, serde_json::to_vec(&legacy).unwrap());
        let recovered: Relation = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(serde_json::to_vec(&recovered).unwrap(), bytes);
        Ok(())
    }

    #[tokio::test]
    async fn inspection_output_metadata_reuses_prepacked_literal_text() -> Result<()> {
        use arrow_array::{RecordBatch, StringArray};
        use rtdb_columnar::{OwnedBatch, to_field};
        use rtdb_plan::{Relation, RelationNode, Schema};

        let context = test_context(2, 1 << 20);
        let memory = Arc::clone(&context.memory);
        let text = LogicalType::Scalar(ScalarType::Utf8).maybe();
        let field = rtdb_plan::Binder::default().field("text", None, text.clone())?;
        let strings = StringArray::from(vec![Some("literal"), None]);
        let address = strings.value_data().as_ptr();
        let record = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(vec![to_field("text", &text)?])), vec![Arc::new(strings)]).unwrap();
        let page = OwnedBatch::new(record, &memory)?;
        let lease = Arc::downgrade(page.reservation());
        let relation = Relation::new(Schema::new(vec![field])?, RelationNode::ArrowLiteralPages {
            pages: rtdb_plan::LiteralArrowPages::new(vec![page]),
        })?;
        let query = crate::PreparedQuery::new_in(Arc::new(relation), &memory)?;
        let mut cursor = query.execute_pages(context, vec![]).await?;
        let result = cursor.next_batch().await?.unwrap();
        let array = Arc::clone(result.batch().column(0));
        drop((result, cursor, query));
        let strings = array.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(strings.value_data().as_ptr(), address);
        assert_eq!(strings.iter().collect::<Vec<_>>(), [Some("literal"), None]);
        assert!(lease.upgrade().is_some());
        drop(array);
        assert_eq!(memory.used_bytes(), 0);
        Ok(())
    }

    #[test]
    fn catalog_type_validation_keeps_pg_mapping_and_edn_errors_distinct() {
        let narrow = LogicalType::Scalar(ScalarType::I8).maybe();
        assert!(validate_pg_type(&narrow).is_err());
        assert!(narrow.validate_type_form().is_ok());

        let nested = LogicalType::Struct([("u".into(), LogicalType::Scalar(ScalarType::U8))].into());
        assert!(validate_pg_type(&nested).is_ok());
        assert_eq!(column_pg_type(&nested).unwrap(), PgType::Json);
        assert!(nested.validate_type_form().is_err());
    }

    #[tokio::test]
    async fn catalog_pages_are_built_on_demand_and_release_independently() {
        let context = test_context(2, 1 << 16);
        let baseline = context.memory.used_bytes();
        let scan = system_scan("pg_catalog", "pg_namespace", &["oid", "nspacl"]);
        let mut pages = Box::pin(catalog_pages(scan, Arc::clone(&context)));
        let first = pages.next().await.unwrap().unwrap();
        let first_bytes = context.memory.used_bytes();
        assert!(first_bytes > baseline);
        assert_eq!(first.len, 2);
        let Column::Arrow { array, field, .. } = &first.columns[0] else { panic!("expected Arrow column") };
        assert!(!field.is_nullable());
        assert_eq!(array.as_any().downcast_ref::<arrow_array::Int32Array>().unwrap().values().as_ref(),
            &[pg_name_oid("information_schema"), pg_name_oid("pg_catalog")]);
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
        let scan = system_scan("information_schema", "tables", &["table_name"]);
        let mut pages = Box::pin(catalog_pages(scan, context));
        let page = pages.next().await.unwrap().unwrap();
        let Column::Arrow { array, .. } = &page.columns[0] else { panic!("expected Arrow column") };
        assert_eq!(array.as_any().downcast_ref::<arrow_array::StringArray>().unwrap().value(0), "columns");
    }

    #[tokio::test]
    async fn catalog_pages_cover_zero_columns_and_empty_input() {
        let context = test_context(3, 1 << 16);
        let mut rows = Box::pin(catalog_pages(system_scan("pg_catalog", "pg_namespace", &[]), Arc::clone(&context)));
        for count in [3, 1] {
            let page = rows.next().await.unwrap().unwrap();
            assert!(page.columns.is_empty());
            assert_eq!(page.len, count);
        }
        assert!(rows.next().await.is_none());
        let mut empty = Box::pin(catalog_pages(system_scan("pg_catalog", "pg_description", &["description"]), context));
        assert!(empty.next().await.is_none());
    }

    #[tokio::test]
    async fn xt_indexes_projects_captured_declarations_and_renders_options_through_spec_codec() {
        use rtdb_fold_persisted::{derived::{BuiltDerived, DerivedBuilder, DerivedStager, KindDescriptor, OwnerEvents, OwnerPolicy}, inventory::TrieCatalog, live::LiveIndex, read::Read, table_catalog::TableCatalog};
        use rtdb_format::derived::{FormatGeneration, IndexDeclaration, IndexSpec, KindId};
        use rtdb_plan::{AccessClaim, ClaimContext, ClaimProvider};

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
        impl crate::IndexReader for Reader {
            fn kind(&self) -> KindId { KindId::literal("search") }
            async fn read(&self, _: &AccessClaim, _: &IndexDeclaration, _: &crate::PartitionReadContext<'_>) -> Result<crate::ReadOutcome> {
                Ok(crate::ReadOutcome::Decline(crate::Decline::NotCovered))
            }
        }
        struct Builder;
        #[async_trait]
        impl DerivedBuilder for Builder {
            fn descriptor(&self) -> KindDescriptor {
                KindDescriptor { id: KindId::literal("search"), format: FormatGeneration::new(1).unwrap(), owner: OwnerPolicy::Trie }
            }
            async fn build(&self, _: Option<&IndexDeclaration>, _: &OwnerEvents, _: &dyn DerivedStager, _: &CancellationToken) -> Result<BuiltDerived> {
                unreachable!()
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
        let snapshot = Snapshot::new(
            Arc::new(TrieCatalog::default()),
            Arc::new(TableCatalog::default().with_index_declaration(declaration).unwrap()),
            Arc::new(LiveIndex::new(None, rtdb_format::trie::TrieConfig::default())),
            rtdb_testkit::keys::lineage_keys(),
        );
        let pool = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let database = DatabaseSnapshot::from_read(Read::new(snapshot, None), pool, crate::open_source);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap();
        let registry = Arc::new(crate::SideIndexes::new([crate::SideIndexPlugin {
            descriptor: KindDescriptor { id: KindId::literal("search"), format: FormatGeneration::new(1).unwrap(), owner: OwnerPolicy::Trie },
            spec: Arc::new(SpecCodec),
            claims: Arc::new(Claims),
            reader: Arc::new(Reader),
            builder: Arc::new(Builder),
        }]).unwrap());
        let context = QueryContext::new(catalog, MemoryBudget::new(1 << 20), rtdb_value::timestamp::Timestamp(0), "UTC", QueryOptions::default(), &CancellationToken::new())
            .unwrap()
            .with_side_indexes(registry);
        let scan = system_scan("xt", "indexes", &["table", "name", "kind", "generation"]);
        let mut pages = Box::pin(catalog_pages(scan, context));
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
    }
}
