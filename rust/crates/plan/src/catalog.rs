use rtdb_schema_vocab::SystemColumn;
use crate::catalog_step::{self, LookupVerdict, MatchVerdict, ReachedAction, TableNameArity, ThreePartVerdict};
use crate::names_once::{reaches, stays_missing};
use rtdb_storage_encoding::ordered::StructFields;
use crate::key_sides::{Operand, Side, key_side, side_of};
use crate::{BinaryOp, ColumnId, Expr, PlaceDemand};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{
    id::TableRef,
    logical::{ListKind, LogicalType, ScalarType, TimeUnit},
}};
use serde::{Deserialize, Serialize};
use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, OnceLock}};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Identifier { pub text: String, pub quoted: bool }

impl Identifier {
    pub fn unquoted(text: impl Into<String>) -> Self { Self { text: text.into(), quoted: false } }
    pub fn quoted(text: impl Into<String>) -> Self { Self { text: text.into(), quoted: true } }
    pub fn normalized(&self) -> String {
        if self.quoted { return self.text.clone(); }
        self.text.to_lowercase()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct QualifiedTable { pub database: String, pub table: TableRef }

/// Fixed RTDB provider families in [`SystemCatalog`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename = "VirtualRelationFamily")]
pub enum SystemRelationFamily {
    /// Relation identities and schemas a reader can bind, projected from its admitted catalog.
    Catalog,
    /// Every partition's stored artefacts.
    StorageInventory,
    /// Home relations derived from the live stored rows: row counts and observed column types.
    LiveInventory,
    Auth,
    Metrics,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TableSource {
    #[default]
    Stored,
    #[serde(rename = "Virtual")]
    System(SystemRelationId),
    /// Rows that another system keeps, which a registered source reads. They have no history, no cut and no claim here.
    External,
}

impl TableSource {
    pub fn resolve(table: &TableRef) -> Self {
        SystemCatalog::rtdb().resolve(table)
    }

    pub fn is_stored(self) -> bool {
        matches!(self, Self::Stored)
    }

    pub fn is_system(self) -> bool {
        matches!(self, Self::System(_))
    }

    pub fn is_external(self) -> bool {
        matches!(self, Self::External)
    }

    pub fn system_id(self) -> Option<SystemRelationId> {
        match self {
            Self::System(id) => Some(id),
            Self::Stored | Self::External => None,
        }
    }

    pub fn catalog_name(self) -> Option<(&'static str, &'static str)> {
        self.system_id().map(|id| SystemCatalog::rtdb().spec(id).name())
    }
}

macro_rules! system_relations {
    ($($kind:ident => ($schema:literal, $table:literal, $family:ident, $demand:ident, $fields:literal)),+ $(,)?) => {
        /// Closed identity of one fixed RTDB system relation.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(rename = "VirtualRelationId")]
        pub enum SystemRelationId { $($kind),+ }

        impl SystemRelationId {
            pub fn name(self) -> (&'static str, &'static str) {
                match self { $(Self::$kind => ($schema, $table)),+ }
            }

            pub fn family(self) -> SystemRelationFamily {
                match self { $(Self::$kind => SystemRelationFamily::$family),+ }
            }

            pub fn place_demand(self) -> PlaceDemand {
                match self { $(Self::$kind => PlaceDemand::$demand),+ }
            }
        }

        const SYSTEM_SPECS: &[SystemRelationSpec] = &[
            $(SystemRelationSpec {
                id: SystemRelationId::$kind,
                schema: $schema,
                table: $table,
                family: SystemRelationFamily::$family,
                place_demand: PlaceDemand::$demand,
                fields: $fields,
            }),+
        ];

        fn resolve_system_id(schema: &str, table: &str) -> Option<SystemRelationId> {
            match (schema, table) {
                $(($schema, $table) => Some(SystemRelationId::$kind),)+
                _ => None,
            }
        }
    };
}

/// Static descriptor of one entry in [`SystemCatalog`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SystemRelationSpec {
    pub id: SystemRelationId,
    pub schema: &'static str,
    pub table: &'static str,
    pub family: SystemRelationFamily,
    pub place_demand: PlaceDemand,
    fields: &'static str,
}

impl SystemRelationSpec {
    pub fn name(&self) -> (&'static str, &'static str) {
        (self.schema, self.table)
    }

    pub fn allocation_bound(&self, database: &str) -> Result<usize> {
        rtdb_storage_encoding::byte_sum::ByteSum::of(database.len())
            .plus(self.schema.len())
            .plus(self.table.len())
            .plus(self.fields.len())
            .times(256)
            .plus(4096)
            .bytes_or(system_catalog_size)
    }

    #[allow(clippy::expect_used, reason = "The field list is a literal of this file, never input. A wrong one is a fault of the build that no caller can handle.")]
    pub fn columns(&self) -> StructFields<LogicalType> {
        let mut fields: Vec<(String, LogicalType)> = self
            .fields
            .split_ascii_whitespace()
            .map(parse_system_field)
            .collect();
        fields.sort_by(|(left, _), (right, _)| left.cmp(right));
        fields.into_iter().collect()
    }

    pub fn binding(&self, database: &str) -> TableBinding {
        TableBinding::system_relation(database, self.id, self.columns())
    }
}

pub fn system_instant_type() -> LogicalType {
    LogicalType::Scalar(ScalarType::Timestamp {
        unit: TimeUnit::Microsecond,
        timezone: Some("UTC".to_owned()),
    })
}

#[allow(clippy::expect_used, reason = "The field list is a literal of this file, never input.")]
fn parse_system_field(field: &str) -> (String, LogicalType) {
    let (name, ty) = field.split_once(':').expect("catalog field delimiter");
    let (base, nullable) = match ty.strip_suffix('?') {
        Some(base) => (base, true),
        None => (ty, false),
    };
    let base = catalog_step::system_type(base);
    let value = parse_system_scalar_type(base).unwrap_or_else(|| parse_system_complex_type(base));
    (name.to_owned(), if nullable { value.maybe() } else { value })
}

fn parse_system_scalar_type(base: catalog_step::SystemType) -> Option<LogicalType> {
    use catalog_step::SystemType;
    match base {
        SystemType::Text => Some(LogicalType::Scalar(ScalarType::Utf8)),
        SystemType::Bool => Some(LogicalType::Scalar(ScalarType::Bool)),
        SystemType::Null => Some(LogicalType::Null),
        _ => system_number(base).map(LogicalType::Scalar),
    }
}

fn parse_system_complex_type(base: catalog_step::SystemType) -> LogicalType {
    use catalog_step::SystemType;
    match base {
        SystemType::Ints => LogicalType::list(LogicalType::Scalar(ScalarType::I32)),
        SystemType::Strings => LogicalType::list(LogicalType::Scalar(ScalarType::Utf8)),
        SystemType::Tags => system_tags_type(),
        _ => system_clock(base),
    }
}

fn system_tags_type() -> LogicalType {
    LogicalType::List {
        kind: ListKind::Map { sorted: false },
        element: Box::new(LogicalType::Struct(StructFields::from([
            ("key".into(), LogicalType::Scalar(ScalarType::Utf8)),
            ("value".into(), LogicalType::Scalar(ScalarType::Utf8)),
        ]))),
    }
}

fn system_temporal_type() -> LogicalType {
    LogicalType::Struct(
        ["min_valid_from", "max_valid_from", "min_valid_to", "max_valid_to", "min_system_from", "max_system_from"]
            .into_iter()
            .map(|name| (name.into(), system_instant_type()))
            .collect(),
    )
}

fn system_catalog_size() -> Anomaly {
    Anomaly::from_code(crate::errors::CATALOG_SIZE, "System catalog allocation exceeds addressable memory")
}

/// Fixed RTDB registry of system schemas and relations, built once by host assembly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SystemCatalog {
    entries: &'static [SystemRelationSpec],
}

impl Default for SystemCatalog {
    fn default() -> Self {
        Self::rtdb()
    }
}

impl SystemCatalog {
    pub const fn rtdb() -> Self {
        Self { entries: SYSTEM_SPECS }
    }

    pub fn entries(&self) -> &'static [SystemRelationSpec] {
        self.entries
    }

    pub fn resolve(&self, table: &TableRef) -> TableSource {
        resolve_system_id(&table.schema, &table.table).map_or(TableSource::Stored, TableSource::System)
    }

    pub fn lookup(&self, table: &TableRef) -> Option<&'static SystemRelationSpec> {
        let id = resolve_system_id(&table.schema, &table.table)?;
        Some(self.spec(id))
    }

    #[allow(clippy::expect_used, reason = "`system_relations!` makes the ids and the entries from one list, so every id has its entry.")]
    pub fn spec(&self, id: SystemRelationId) -> &'static SystemRelationSpec {
        self.entries
            .iter()
            .find(|entry| entry.id == id)
            .expect("every SystemRelationId is registered in SystemCatalog::rtdb()")
    }

    pub fn place_demand(&self, id: SystemRelationId) -> PlaceDemand {
        self.spec(id).place_demand
    }

    pub fn binding(&self, database: &str, id: SystemRelationId) -> TableBinding {
        self.spec(id).binding(database)
    }

    pub fn schemas(&self) -> BTreeSet<&'static str> {
        self.entries.iter().map(|entry| entry.schema).collect()
    }

    pub fn allocation_bound(&self, database: &str) -> Result<usize> {
        self.entries.iter().try_fold(catalog_step::CATALOG_ALLOC_BASE, |bytes, spec| {
            catalog_step::checked_bytes_add(bytes, spec.allocation_bound(database)?).ok_or_else(system_catalog_size)
        })
    }
}

system_relations! {
    Tables => ("information_schema", "tables", Catalog, Home, "table_catalog:s table_schema:s table_name:s table_type:s"),
    Columns => ("information_schema", "columns", Catalog, Home, "table_catalog:s table_schema:s table_name:s column_name:s data_type:s udt_schema:s udt_name:s ordinal_position:i column_default:s? is_nullable:s is_identity:s is_generated:s generation_expression:s? character_maximum_length:i? character_octet_length:i? numeric_precision:i? numeric_scale:i? datetime_precision:i? numeric_precision_radix:i? character_set_catalog:s? character_set_schema:s? character_set_name:s? collation_catalog:s? collation_name:s? xt_type:s"),
    Schemata => ("information_schema", "schemata", Catalog, Home, "catalog_name:s schema_name:s schema_owner:s"),
    TableConstraints => ("information_schema", "table_constraints", Catalog, Home, "constraint_catalog:s? constraint_schema:s? constraint_name:s? table_catalog:s? table_schema:s? table_name:s? constraint_type:s? is_deferrable:s? initially_deferred:s?"),
    KeyColumnUsage => ("information_schema", "key_column_usage", Catalog, Home, "constraint_catalog:s? constraint_schema:s? constraint_name:s? table_catalog:s? table_schema:s? table_name:s? column_name:s? ordinal_position:i? position_in_unique_constraint:i?"),
    ConstraintColumnUsage => ("information_schema", "constraint_column_usage", Catalog, Home, "table_catalog:s? table_schema:s? table_name:s? column_name:s? constraint_catalog:s? constraint_schema:s? constraint_name:s?"),
    PgTables => ("pg_catalog", "pg_tables", Catalog, Home, "schemaname:s tablename:s tableowner:s tablespace:null"),
    PgType => ("pg_catalog", "pg_type", Catalog, Home, "oid:i typname:s typnamespace:i typowner:i typcategory:s typtype:s typbasetype:i typnotnull:b typtypmod:i typsend:s typreceive:s typinput:s typoutput:s typrelid:i typelem:i typarray:i typlen:i? typbyval:b? typalign:s? typstorage:s? typcollation:i? typdefault:s? typndims:i? typdelim:s? typispreferred:b? typisdefined:b?"),
    PgClass => ("pg_catalog", "pg_class", Catalog, Home, "oid:i relname:s relnamespace:i relowner:i relkind:s relam:i relchecks:i relhasindex:b relhasrules:b relhastriggers:b relrowsecurity:b relforcerowsecurity:b relispartition:b reltablespace:i reloftype:i relpersistence:s relreplident:s reltoastrelid:i reltype:i? reltuples:f? relpages:i? relallvisible:i? relnatts:i? relhassubclass:b? relpartbound:s? reloptions:ls?"),
    PgDescription => ("pg_catalog", "pg_description", Catalog, Home, "objoid:i classoid:i objsubid:i16 description:s"),
    PgViews => ("pg_catalog", "pg_views", Catalog, Home, "schemaname:s viewname:s viewowner:s"),
    PgMatviews => ("pg_catalog", "pg_matviews", Catalog, Home, "schemaname:s matviewname:s matviewowner:s"),
    PgAttribute => ("pg_catalog", "pg_attribute", Catalog, Home, "attrelid:i attname:s atttypid:i attlen:i attnum:i attisdropped:b attnotnull:b atttypmod:i attidentity:s attgenerated:s attcompression:s attstorage:s? attalign:s? atthasdef:b? attcollation:i? attislocal:b? attinhcount:i? atthasmissing:b? attndims:i?"),
    PgNamespace => ("pg_catalog", "pg_namespace", Catalog, Home, "oid:i nspname:s nspowner:i nspacl:null"),
    PgProc => ("pg_catalog", "pg_proc", Catalog, Home, "oid:i proname:s pronamespace:i"),
    PgDatabase => ("pg_catalog", "pg_database", Catalog, Home, "oid:i datname:s datallowconn:b datistemplate:b datcollate:s"),
    PgStatUserTables => ("pg_catalog", "pg_stat_user_tables", Catalog, Home, "relid:i schemaname:s relname:s n_live_tup:l"),
    PgSettings => ("pg_catalog", "pg_settings", Catalog, Home, "name:s setting:s"),
    PgRange => ("pg_catalog", "pg_range", Catalog, Home, "rngtypid:i rngsubtype:i rngmultitypid:i rngcollation:i rngsubopc:i rngcanonical:s rngsubdiff:s"),
    PgAm => ("pg_catalog", "pg_am", Catalog, Home, "oid:i amname:s amhandler:s amtype:s"),
    PgUser => ("pg_catalog", "pg_user", Auth, Home, "usename:s usesuper:b passwd:s?"),
    PgRoles => ("pg_catalog", "pg_roles", Auth, Home, "oid:i rolname:s rolsuper:b rolcanlogin:b"),
    PgAuthMembers => ("pg_catalog", "pg_auth_members", Auth, Home, "roleid:i member:i grantor:i? admin_option:b"),
    PgDepend => ("pg_catalog", "pg_depend", Catalog, Home, "classid:i objid:i objsubid:i refclassid:i refobjid:i refobjsubid:i deptype:s"),
    PgEnum => ("pg_catalog", "pg_enum", Catalog, Home, "oid:i enumtypid:i enumsortorder:f enumlabel:s"),
    PgConstraint => ("pg_catalog", "pg_constraint", Catalog, Home, "oid:i conname:s connamespace:i contype:s condeferrable:b condeferred:b convalidated:b conrelid:i contypid:i conindid:i conparentid:i confrelid:i confupdtype:s confdeltype:s confmatchtype:s conislocal:b coninhcount:i connoinherit:b conkey:li? confkey:li?"),
    PgExtension => ("pg_catalog", "pg_extension", Catalog, Home, "oid:i extname:s extowner:i extnamespace:i extrelocatable:b extversion:s extconfig:li? extcondition:ls?"),
    PgAttrdef => ("pg_catalog", "pg_attrdef", Catalog, Home, "oid:i adrelid:i adnum:i adbin:s?"),
    PgSequence => ("pg_catalog", "pg_sequence", Catalog, Home, "seqrelid:i seqtypid:i seqstart:l seqincrement:l seqmax:l seqmin:l seqcache:l seqcycle:b"),
    PgCollation => ("pg_catalog", "pg_collation", Catalog, Home, "oid:i collname:s collnamespace:i collowner:i collprovider:s collisdeterministic:b collencoding:i collcollate:s? collctype:s? colliculocale:s? collversion:s?"),
    PgOpclass => ("pg_catalog", "pg_opclass", Catalog, Home, "oid:i opcmethod:i opcname:s opcnamespace:i opcowner:i opcfamily:i opcintype:i opcdefault:b opckeytype:i"),
    PgIndex => ("pg_catalog", "pg_index", Catalog, Home, "indexrelid:i indrelid:i indnatts:i indnkeyatts:i indisunique:b indnullsnotdistinct:b indisprimary:b indisexclusion:b indimmediate:b indisclustered:b indisvalid:b indcheckxmin:b indisready:b indislive:b indisreplident:b indkey:li? indcollation:li? indclass:li? indoption:li? indexprs:s? indpred:s?"),
    TrieStats => ("xt", "trie_stats", StorageInventory, EveryPlace, "schema_name:s table_name:s trie_key:s level:i recency:date? trie_state:s data_file_size:l row_count:l? temporal_metadata:temporal?"),
    Indexes => ("xt", "indexes", Catalog, Home, "table:s name:s kind:s columns:ls partition_columns:ls generation:l options:tags"),
    LiveTrieArtefacts => ("xt", "live_trie_artefacts", StorageInventory, EveryPlace, "schema_name:s table_name:s object_key:s owner:s kind:s definition_name:s? generation:l format:s historical:b file_size:l?"),
    LiveTables => ("xt", "live_tables", LiveInventory, Home, "schema_name:s table_name:s row_count:l"),
    LiveColumns => ("xt", "live_columns", LiveInventory, Home, "schema_name:s table_name:s col_name:s col_type:s"),
    MetricsTimers => ("xt", "metrics_timers", Metrics, Home, "name:s tags:tags count:l mean_time:duration? p75_time:duration? p95_time:duration? p99_time:duration? p999_time:duration? max_time:duration?"),
    MetricsGauges => ("xt", "metrics_gauges", Metrics, Home, "name:s tags:tags value:f"),
    MetricsCounters => ("xt", "metrics_counters", Metrics, Home, "name:s tags:tags count:f"),
}

/// A validated user column name that cannot shadow any RTDB [`SystemColumn`] or [`rtdb_schema_vocab::Period`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct UserColumnName(String);

impl UserColumnName {
    pub fn try_new(name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        if !catalog_step::user_column_name_valid(name.is_empty(), SystemColumn::is_reserved_name(&name)) {
            return Err(Anomaly::from_code(crate::errors::RESERVED_COLUMN, format!("User column name cannot be empty or shadow a system column: {name}")));
        }
        Ok(Self(name))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl TryFrom<String> for UserColumnName {
    type Error = Anomaly;
    fn try_from(value: String) -> Result<Self> {
        Self::try_new(value)
    }
}

impl From<UserColumnName> for String {
    fn from(name: UserColumnName) -> Self {
        name.0
    }
}

impl AsRef<str> for UserColumnName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(from = "TableBindingData")]
pub struct TableBinding {
    pub name: QualifiedTable,
    pub oid: Option<i32>,
    /// The columns as a query reads them, backfills included.
    pub columns: StructFields<LogicalType>,
    #[serde(skip)]
    source: TableSource,
    /// The columns that show a backfill. A bound scan reads their stored cells, so an encoded one leaves them out.
    #[serde(skip)]
    pub(crate) backfilled: BTreeMap<String, crate::BackfilledColumn>,
    #[serde(skip)]
    pub(crate) dropped: crate::DroppedTable,
}

#[derive(Deserialize)]
struct TableBindingData {
    name: QualifiedTable,
    oid: Option<i32>,
    columns: StructFields<LogicalType>,
}

impl From<TableBindingData> for TableBinding {
    fn from(binding: TableBindingData) -> Self {
        Self::new(binding.name, binding.oid, binding.columns)
    }
}

impl TableBinding {
    pub fn new(name: QualifiedTable, oid: Option<i32>, columns: StructFields<LogicalType>) -> Self {
        let source = TableSource::resolve(&name.table);
        Self { name, oid, columns, source, backfilled: BTreeMap::new(), dropped: Default::default() }
    }

    pub fn source(&self) -> TableSource { self.source }

    pub fn system_relation(database: &str, id: SystemRelationId, columns: StructFields<LogicalType>) -> Self {
        let (schema, table) = id.name();
        let table = TableRef::new(schema, table);
        let oid = Some(rtdb_lang::pg_catalog::table_oid(None, &table));
        Self { name: QualifiedTable { database: database.into(), table }, oid, columns, source: TableSource::System(id), backfilled: BTreeMap::new(), dropped: Default::default() }
    }

    /// A table of an external catalog, which stands where a database stands in its name.
    pub fn external(name: QualifiedTable, columns: StructFields<LogicalType>) -> Self {
        Self { name, oid: None, columns, source: TableSource::External, backfilled: BTreeMap::new(), dropped: Default::default() }
    }

    /// Resolves the type of a column's stored cells, including system columns absent from document schemas.
    pub fn scan_column_type(&self, name: &str) -> LogicalType {
        if let Some(ty) = SystemColumn::from_name(name).and_then(SystemColumn::logical_type) {
            return ty;
        }
        self.stored_type(name).or_else(|| self.columns.get(name)).cloned().unwrap_or(LogicalType::Null)
    }
}

/// Implementations resolve names, OIDs, and column types from one retained catalog basis.
pub trait Catalog {
    fn default_database(&self) -> &str;
    fn databases(&self) -> BTreeSet<String>;
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>>;
    fn tables(&self, database: &str) -> Result<Vec<TableBinding>>;
    fn transaction_scoped(&self) -> bool { false }
}

fn build_table_candidates(catalog: &dyn Catalog, normalized: &[String], search_path: &[String]) -> Result<Vec<QualifiedTable>> {
    let default_database = catalog.default_database();
    match (catalog_step::table_name_arity(normalized.len()), normalized) {
        (TableNameArity::One, [table]) => Ok(search_path.iter()
            .map(|schema| QualifiedTable { database: default_database.to_owned(), table: TableRef::new(schema, table) })
            .chain(std::iter::once(QualifiedTable { database: default_database.to_owned(), table: TableRef::new("pg_catalog", table) }))
            .collect()),
        (TableNameArity::Two, [prefix, table]) => two_part_tables(catalog, default_database, prefix, table),
        (TableNameArity::Three, [database, schema, table]) => three_part_tables(catalog, default_database, database, schema, table),
        _ => Err(Anomaly::from_code(crate::errors::SQL_ERROR, "Table names have one, two, or three components")),
    }
}

pub fn resolve_table(catalog: &dyn Catalog, name: &[Identifier], search_path: &[String]) -> Result<TableBinding> {
    let normalized: Vec<_> = name.iter().map(Identifier::normalized).collect();
    let mut candidates = build_table_candidates(catalog, &normalized, search_path)?;
    let mut seen = BTreeSet::new();
    candidates.retain(|candidate| seen.insert(candidate.clone()));
    let mut matches = Vec::new();
    for candidate in candidates {
        match catalog_step::first_table_wins(normalized.len(), catalog.table(&candidate)?) {
            Ok(binding) => return Ok(binding),
            Err(binding) => matches.extend(binding),
        }
    }
    finish_table_resolution(catalog, &normalized, matches)
}

fn finish_table_resolution(catalog: &dyn Catalog, normalized: &[String], mut matches: Vec<TableBinding>) -> Result<TableBinding> {
    match catalog_step::table_match_verdict(matches.len()) {
        MatchVerdict::Unique => matches.pop().ok_or_else(|| Anomaly::from_code(crate::errors::NAME_RESOLUTION, "Resolved table disappeared")),
        MatchVerdict::Ambiguous => Err(Anomaly::from_code(crate::errors::AMBIGUOUS_TABLE, format!("Ambiguous table reference: {}", normalized.join(".")))),
        MatchVerdict::NotFound => {
            let default_database = catalog.default_database();
            let suffix = if catalog.transaction_scoped() {
                format!(" - a transaction resolves tables only within its own database ('{default_database}'), reading a two-part name as schema.table")
            } else { String::new() };
            Err(table_not_found(format!("Table not found: {}{suffix}", normalized.join("."))))
        }
    }
}

pub fn table_not_found(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::TABLE_NOT_FOUND, message)
}

/// Identifier components are normalized before construction.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ColumnQualifier {
    BaseTable { database: Arc<str>, schema: Arc<str>, alias: Arc<str> },
    Alias(Arc<str>),
    ScopedAlias { alias: Arc<str>, symbol: Arc<str> },
}

impl ColumnQualifier {
    pub fn alias(&self) -> &str { match self { Self::BaseTable { alias, .. } | Self::Alias(alias) | Self::ScopedAlias { alias, .. } => alias } }

    pub fn scope_symbol(&self) -> Option<&str> {
        match self { Self::ScopedAlias { symbol, .. } => Some(symbol), _ => None }
    }

    /// Includes this descriptor and its owned string capacities.
    pub fn retained_bytes(&self) -> Result<usize> {
        let mut bytes = std::mem::size_of::<Self>();
        let parts: &[&str] = match self {
            Self::BaseTable { database, schema, alias } => &[database, schema, alias],
            Self::Alias(alias) => &[alias],
            Self::ScopedAlias { alias, symbol } => &[alias, symbol],
        };
        for part in parts {
            bytes = catalog_step::checked_bytes_add(bytes, part.len())
                .ok_or_else(|| Anomaly::from_code(crate::errors::QUALIFIER_SIZE, "Column qualifier exceeds addressable memory"))?;
        }
        Ok(bytes)
    }

    fn matches(&self, parts: &[String]) -> bool {
        let Some(alias) = parts.last() else { return true; };
        let (is_base, schema_ok, db_ok) = self.qualifier_parts(parts);
        catalog_step::qualifier_matches_components(alias.as_str() == self.alias(), is_base, schema_ok, db_ok)
    }

    fn qualifier_parts(&self, parts: &[String]) -> (bool, bool, bool) {
        match self {
            Self::BaseTable { database, schema, .. } => (
                true,
                parts.iter().rev().nth(1).is_none_or(|part| part.as_str() == schema.as_ref()),
                parts.iter().rev().nth(2).is_none_or(|part| part.as_str() == database.as_ref()),
            ),
            Self::Alias(_) | Self::ScopedAlias { .. } => (false, true, true),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Field {
    pub id: ColumnId,
    pub name: String,
    pub qualifier: Option<ColumnQualifier>,
    /// Retained in wildcards and qualified lookup, excluded from one-part name lookup.
    #[serde(default)]
    pub qualified_only: bool,
    /// An internal table-column name; SQL projection assigns its public label.
    #[serde(default)]
    pub unnamed: bool,
    pub data_type: LogicalType,
}

impl Field {
    pub fn expression(&self) -> Expr { Expr::column(self.id, self.data_type.clone()) }
    pub fn unqualified(mut self) -> Self { self.qualifier = None; self.qualified_only = false; self }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Vec<Field>", into = "Vec<Field>")]
pub struct Schema(Arc<[Field]>);

fn empty_fields() -> Arc<[Field]> {
    static EMPTY: OnceLock<Arc<[Field]>> = OnceLock::new();
    Arc::clone(EMPTY.get_or_init(|| Arc::from(Vec::<Field>::new())))
}

impl Default for Schema {
    fn default() -> Self { Self(empty_fields()) }
}

impl Schema {
    pub fn new(fields: Vec<Field>) -> Result<Self> {
        if fields.is_empty() {
            return Ok(Self(empty_fields()));
        }
        let linear = catalog_step::schema_uses_linear_dup_check(fields.len());
        let mut ids = BTreeSet::new();
        fields.iter().enumerate().try_for_each(|(index, field)| {
            let duplicate = if linear {
                fields.iter().take(index).any(|prior| prior.id == field.id)
            } else {
                !ids.insert(field.id)
            };
            validate_schema_field(field, duplicate)
        })?;
        Ok(Self(Arc::from(fields)))
    }
    pub fn fields(&self) -> &[Field] { &self.0 }
    pub fn len(&self) -> usize { self.0.len() }
    pub fn is_empty(&self) -> bool { self.0.is_empty() }
    pub fn ids(&self) -> BTreeSet<ColumnId> { self.0.iter().map(|field| field.id).collect() }
    pub fn get(&self, id: ColumnId) -> Option<&Field> { self.0.iter().find(|field| field.id == id) }
    pub fn position(&self, id: ColumnId) -> Option<usize> { self.0.iter().position(|field| field.id == id) }
    /// Accepts left-to-right identifiers, matching up to database.schema.alias.column for base tables or alias.column for alias scopes.
    /// Earlier components are ignored; missing or multiple matches return a name-resolution anomaly.
    pub fn resolve(&self, name: &[Identifier]) -> Result<&Field> {
        self.lookup(name).map_err(|unresolved| unresolved.into_anomaly(name))
    }
    /// Resolves as `resolve` does, saying why a name matched no single field instead of raising.
    pub fn lookup(&self, name: &[Identifier]) -> std::result::Result<&Field, Unresolved> {
        let parts: Vec<_> = name.iter().map(Identifier::normalized).collect();
        let Some((column, qualifiers)) = parts.split_last() else { return Err(Unresolved::Missing); };
        let mut matches = self.0.iter().filter(|field| field_matches_parts(field, column, qualifiers));
        let first = matches.next();
        match catalog_step::schema_lookup_verdict(first.is_some(), matches.next().is_some()) {
            LookupVerdict::Unique => first.ok_or(Unresolved::Missing),
            LookupVerdict::Missing => Err(Unresolved::Missing),
            LookupVerdict::Ambiguous => Err(Unresolved::Ambiguous),
        }
    }

    /// The first field of `other` that repeats an identifier in this schema.
    pub(crate) fn first_shared_id(&self, other: &Self) -> Option<ColumnId> {
        if self.is_empty() || other.is_empty() { return None; }
        let mut incoming = other.fields().iter().map(|field| field.id);
        if catalog_step::schema_uses_linear_dup_check(self.len().min(other.len())) {
            return incoming.find(|id| self.get(*id).is_some());
        }
        if self.fields().is_sorted_by_key(|field| field.id) {
            let range = self.fields().first()?.id..=self.fields().last()?.id;
            return incoming.find(|id| range.contains(id) && self.fields().binary_search_by_key(id, |field| field.id).is_ok());
        }
        let ids = self.ids();
        incoming.find(|id| ids.contains(id))
    }

    /// Each input has already validated its types and its own identifiers.
    pub fn check_disjoint(&self, other: &Self) -> Result<()> {
        if let Some(id) = self.first_shared_id(other) { return Err(repeated_column_id(id)); }
        Ok(())
    }

    pub fn concat(&self, other: &Self) -> Result<Self> {
        if self.is_empty() { return Ok(other.clone()); }
        if other.is_empty() { return Ok(self.clone()); }
        self.check_disjoint(other)?;
        Ok(Self(self.0.iter().chain(other.0.iter()).cloned().collect()))
    }

    pub fn nullable(&self) -> Result<Self> {
        Self::new(self.0.iter().cloned().map(|mut field| { field.data_type = field.data_type.maybe(); field }).collect())
    }
}

fn field_matches_parts(field: &Field, column: &str, qualifiers: &[String]) -> bool {
    let qualifier_ok = field.qualifier.as_ref().is_some_and(|qualifier| qualifier.matches(qualifiers));
    catalog_step::field_matches_lookup(!qualifiers.is_empty(), field.qualified_only, field.name == column, qualifier_ok)
}

/// Why a column name matched no single field of a schema.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unresolved { Missing, Ambiguous }

impl Unresolved {
    pub fn into_anomaly(self, name: &[Identifier]) -> Anomaly {
        let parts = name.iter().map(Identifier::normalized).collect::<Vec<_>>().join(".");
        match self {
            Self::Missing => Anomaly::from_code(crate::errors::COLUMN_NOT_FOUND, format!("Column not found: {parts}")),
            Self::Ambiguous => Anomaly::from_code(crate::errors::AMBIGUOUS_COLUMN, format!("Ambiguous column: {parts}")),
        }
    }
}

impl TryFrom<Vec<Field>> for Schema { type Error = Anomaly; fn try_from(fields: Vec<Field>) -> Result<Self> { Self::new(fields) } }
impl From<Schema> for Vec<Field> { fn from(schema: Schema) -> Self { schema.0.to_vec() } }

#[derive(Default)]
pub struct Binder { next_column: u32, parameter_types: BTreeMap<usize, LogicalType> }

impl Binder {
    pub fn after(schema: &Schema) -> Result<Self> {
        let next_column = schema.fields().iter().map(|field| field.id.0).max().map(|id| rtdb_storage_encoding::counter::next_u32(id, crate::rewrite::exhausted)).transpose()?.unwrap_or(0);
        Ok(Self { next_column, parameter_types: BTreeMap::new() })
    }
    pub fn field(&mut self, name: impl Into<String>, qualifier: Option<String>, data_type: LogicalType) -> Result<Field> {
        let id = ColumnId(crate::rewrite::issue_column_step(&mut self.next_column, crate::rewrite::exhausted)?);
        Ok(Field { id, name: name.into(), qualifier: qualifier.map(|q| ColumnQualifier::Alias(Arc::from(q))), qualified_only: false, unnamed: false, data_type })
    }
    pub fn parameter(&mut self, index: usize, data_type: LogicalType) -> Expr {
        let data_type = self.parameter_types.entry(index).and_modify(|old| *old = old.join(&data_type)).or_insert(data_type).clone();
        Expr::Parameter { index, data_type }
    }
    pub fn parameter_types(&self) -> &BTreeMap<usize, LogicalType> { &self.parameter_types }
}

#[derive(Clone, Debug, PartialEq)]
enum Lookup {
    DefaultDatabase(String),
    Databases(BTreeSet<String>),
    Table(QualifiedTable, Option<TableBinding>),
    Tables(String, Vec<TableBinding>),
    TransactionScoped(bool),
}

fn catalog_lookup_overflow() -> Anomaly {
    Anomaly::from_code(crate::errors::CATALOG_SIZE, "Catalog lookup storage exceeds addressable memory")
}

fn qualified_name_bytes(name: &QualifiedTable) -> usize {
    name.database.capacity().saturating_add(name.table.schema.capacity()).saturating_add(name.table.table.capacity())
}

fn binding_retained_bytes(table: &TableBinding) -> Result<usize> {
    let mut size = catalog_step::checked_bytes_add(qualified_name_bytes(&table.name), table.backfill_bytes()?)
        .ok_or_else(catalog_lookup_overflow)?;
    for (name, ty) in &table.columns {
        size = catalog_step::lookup_column_entry_bytes(size, name.capacity(), ty.retained_bytes()?)
            .ok_or_else(catalog_lookup_overflow)?;
    }
    Ok(size)
}

fn lookup_entry_retained_bytes(lookup: &Lookup) -> Result<usize> {
    match lookup {
        Lookup::DefaultDatabase(database) => Ok(database.capacity()),
        Lookup::Databases(databases) => databases.iter().try_fold(0usize, |size, database| {
            catalog_step::lookup_db_entry_bytes(size, database.capacity()).ok_or_else(catalog_lookup_overflow)
        }),
        Lookup::Table(name, table) => table_lookup_bytes(name, table.as_ref()),
        Lookup::Tables(database, tables) => table_list_bytes(database, tables),
        Lookup::TransactionScoped(_) => Ok(0),
    }
}

/// What a planning read from its catalog: a later catalog that answers each lookup the same plans the statement the same way.
#[derive(Clone, Debug, PartialEq)]
pub struct CatalogLookups(Vec<Lookup>);
impl CatalogLookups {
    pub fn retained_bytes(&self) -> Result<usize> {
        let mut bytes = self.0.capacity().checked_mul(std::mem::size_of::<Lookup>()).ok_or_else(catalog_lookup_overflow)?;
        for lookup in &self.0 {
            bytes = catalog_step::checked_bytes_add(bytes, lookup_entry_retained_bytes(lookup)?)
                .ok_or_else(catalog_lookup_overflow)?;
        }
        Ok(bytes)
    }

    /// Whether any table was looked up.
    pub fn names_tables(&self) -> bool { self.0.iter().any(|lookup| matches!(lookup, Lookup::Table(..))) }

    /// Each table that a name of the statement reached, with the ones before it on the search path that were not there.
    /// A name that reached nothing is left out where the statement was `bound`, because XTQL reads a missing table as empty.
    /// One that could not be bound may have stopped at that name, so it is kept as a table that was not there.
    pub fn reached_tables(&self, bound: bool) -> Vec<(TableRef, bool)> {
        let mut reached = BTreeMap::new();
        let mut passed: Vec<&QualifiedTable> = Vec::new();
        for lookup in &self.0 {
            let Lookup::Table(name, binding) = lookup else { continue };
            passed.retain(|earlier| catalog_step::same_lookup_chain(earlier.table.table == name.table.table, earlier.database == name.database));
            record_reached(&mut reached, &mut passed, name, catalog_step::reached_table_action(bound, binding.is_some()));
        }
        reached.into_iter().collect()
    }

    pub fn replay(&self, catalog: &dyn Catalog) -> Result<bool> {
        crate::lookup_replay::replays_every(&self.0, |lookup| Ok(match lookup {
            Lookup::DefaultDatabase(database) => catalog.default_database() == database,
            Lookup::Databases(databases) => catalog.databases() == *databases,
            Lookup::Table(name, binding) => catalog.table(name)? == *binding,
            Lookup::Tables(database, tables) => catalog.tables(database)? == *tables,
            Lookup::TransactionScoped(scoped) => catalog.transaction_scoped() == *scoped,
        }))
    }
}

/// Whether the names of a statement reach in `catalog` the tables that they reached before ([`CatalogLookups::reached_tables`]).
pub fn reaches_the_same(tables: &[(TableRef, bool)], catalog: &dyn Catalog) -> Result<bool> {
    crate::lookup_replay::replays_every(tables, |(table, stood)| {
        let name = QualifiedTable { database: catalog.default_database().to_owned(), table: table.clone() };
        Ok(catalog.table(&name)?.is_some() == *stood)
    })
}

/// The names that one statement looks up, for all its argument rows. A name that reached nothing before the first row was
/// applied reaches nothing for the later ones either.
#[derive(Default)]
pub struct NamesOnce { missing: std::cell::RefCell<BTreeSet<QualifiedTable>>, applied: bool }

impl NamesOnce {
    /// Whether a row of the statement was planned already.
    pub fn applied(&self) -> bool { self.applied }

    /// The first row is planned, and what follows applies it.
    pub fn apply(&mut self) { self.applied = true; }

    /// `catalog`, as the statement's names reach it.
    pub fn over<'a>(&'a self, catalog: &'a dyn Catalog) -> StatementCatalog<'a> { StatementCatalog { catalog, names: self } }
}

pub struct StatementCatalog<'a> { catalog: &'a dyn Catalog, names: &'a NamesOnce }

impl Catalog for StatementCatalog<'_> {
    fn default_database(&self) -> &str { self.catalog.default_database() }
    fn databases(&self) -> BTreeSet<String> { self.catalog.databases() }
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> {
        let now = self.catalog.table(name)?;
        let mut missing = self.names.missing.borrow_mut();
        if stays_missing(self.names.applied, now.is_some()) { missing.insert(name.clone()); }
        Ok(reaches(missing.contains(name), now))
    }
    fn tables(&self, database: &str) -> Result<Vec<TableBinding>> { self.catalog.tables(database) }
    fn transaction_scoped(&self) -> bool { self.catalog.transaction_scoped() }
}

/// A catalog that records each answer it gives; a lookup that fails leaves nothing to replay, so `finish` returns none.
pub struct RecordingCatalog<'a> { catalog: &'a dyn Catalog, lookups: std::cell::RefCell<Option<Vec<Lookup>>> }
impl<'a> RecordingCatalog<'a> {
    pub fn new(catalog: &'a dyn Catalog) -> Self { Self { catalog, lookups: std::cell::RefCell::new(Some(Vec::new())) } }
    pub fn finish(self) -> Option<CatalogLookups> { self.lookups.into_inner().map(CatalogLookups) }
    fn record(&self, lookup: Lookup) { if let Some(lookups) = self.lookups.borrow_mut().as_mut() { lookups.push(lookup); } }
    fn recorded<T>(&self, answer: Result<T>, lookup: impl FnOnce(&T) -> Lookup) -> Result<T> {
        match &answer { Ok(value) => self.record(lookup(value)), Err(_) => *self.lookups.borrow_mut() = None }
        answer
    }
}
impl Catalog for RecordingCatalog<'_> {
    fn default_database(&self) -> &str {
        let database = self.catalog.default_database();
        self.record(Lookup::DefaultDatabase(database.to_owned()));
        database
    }
    fn databases(&self) -> BTreeSet<String> {
        let databases = self.catalog.databases();
        self.record(Lookup::Databases(databases.clone()));
        databases
    }
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> {
        self.recorded(self.catalog.table(name), |binding| Lookup::Table(name.clone(), binding.clone()))
    }
    fn tables(&self, database: &str) -> Result<Vec<TableBinding>> {
        self.recorded(self.catalog.tables(database), |tables| Lookup::Tables(database.to_owned(), tables.clone()))
    }
    fn transaction_scoped(&self) -> bool {
        let scoped = self.catalog.transaction_scoped();
        self.record(Lookup::TransactionScoped(scoped));
        scoped
    }
}

/// The side of the first operand of `condition` where it is an equality that is a key of a join of `left` with `right`.
pub fn key_side_of(condition: &Expr, left: &Schema, right: &Schema) -> Option<Side> {
    let Expr::Binary { op: BinaryOp::Eq, left: first, right: second } = condition else { return None };
    let side = |expression: &Expr| {
        let mut operand = Operand { volatile: false, reads: false, of_left: true, of_right: true };
        let mut read = |id| {
            operand.reads = true;
            operand.of_left = operand.of_left && left.get(id).is_some();
            operand.of_right = operand.of_right && right.get(id).is_some();
        };
        if let Some(id) = expression.direct_column_id() {
            read(id);
        } else {
            expression.visit_column_ids(false, &mut read);
            operand.volatile = expression.is_volatile();
        }
        side_of(operand)
    };
    key_side(side(first), side(second))
}

#[test]
fn join_key_scope_includes_row_copies_and_excludes_correlated_and_volatile_operands() {
    let ty = LogicalType::Scalar(ScalarType::I64);
    let mut binder = Binder::default();
    let a = binder.field("k", None, ty.clone()).unwrap();
    let b = binder.field("k", None, ty.clone()).unwrap();
    let left = Schema::new(vec![a.clone()]).unwrap();
    let right = Schema::new(vec![b.clone()]).unwrap();
    let side = |first, second| key_side_of(&Expr::binary(BinaryOp::Eq, first, second), &left, &right);
    assert!(matches!(side(b.expression(), a.expression()), Some(Side::Right)));
    let row = Expr::RowCopy(vec![a.clone()]);
    assert!(matches!(side(row, Expr::RowCopy(vec![b.clone()])), Some(Side::Left)));
    assert!(side(Expr::RowCopy(vec![a.clone(), b.clone()]), b.expression()).is_none());
    let outer = Expr::Correlated { depth: 1, id: b.id, data_type: ty.clone() };
    assert!(side(outer.clone(), a.expression()).is_none());
    let repeated = Expr::Coalesce(vec![a.expression(), outer, a.expression()]);
    assert!(matches!(side(repeated, b.expression()), Some(Side::Left)));
    assert!(side(Expr::column(ColumnId(99), ty), b.expression()).is_none());
    let random = Expr::call(rtdb_lang::ScalarId::Random, vec![]).unwrap();
    assert!(side(Expr::binary(BinaryOp::Add, a.expression(), random), b.expression()).is_none());
}

#[cfg(test)]
mod user_column_name_tests {
    use super::*;
    use rtdb_schema_vocab::Period;

    #[test]
    fn user_column_name_refuses_system_and_period_spellings() {
        for &col in SystemColumn::ALL {
            assert!(UserColumnName::try_new(col.name()).is_err(), "{}", col.name());
        }
        for &period in Period::ALL {
            assert!(UserColumnName::try_new(period.name()).is_err(), "{}", period.name());
        }
        assert!(UserColumnName::try_new("").is_err());
        assert_eq!(UserColumnName::try_new("amount").unwrap().as_str(), "amount");
    }

    #[test]
    fn system_catalog_columns_are_ordered_alphabetically_and_place_demands_match_families() {
        let catalog = SystemCatalog::rtdb();
        for entry in catalog.entries() {
            let names: Vec<_> = entry.columns().keys().cloned().collect();
            let mut sorted = names.clone();
            sorted.sort();
            assert_eq!(names, sorted, "{}.{} columns must be sorted alphabetically", entry.schema, entry.table);
            let expected_demand = match entry.family {
                SystemRelationFamily::StorageInventory => PlaceDemand::EveryPlace,
                _ => PlaceDemand::Home,
            };
            assert_eq!(entry.place_demand, expected_demand);
        }
        assert_eq!(catalog.resolve(&TableRef::new("xt", "txs")), TableSource::Stored);
        assert_eq!(catalog.resolve(&TableRef::new("xt", "trie_stats")), TableSource::System(SystemRelationId::TrieStats));
        assert_eq!(catalog.place_demand(SystemRelationId::TrieStats), PlaceDemand::EveryPlace);
        assert_eq!(catalog.place_demand(SystemRelationId::LiveTrieArtefacts), PlaceDemand::EveryPlace);
        assert_eq!(catalog.place_demand(SystemRelationId::Indexes), PlaceDemand::Home);
    }
}

fn system_number(base: catalog_step::SystemType) -> Option<ScalarType> {
    use catalog_step::SystemType;
    match base {
        SystemType::I16 => Some(ScalarType::I16),
        SystemType::I32 => Some(ScalarType::I32),
        SystemType::I64 => Some(ScalarType::I64),
        SystemType::F64 => Some(ScalarType::F64),
        _ => None,
    }
}

#[allow(clippy::unreachable, reason = "The field list is a literal of this file, never input.")]
fn system_clock(base: catalog_step::SystemType) -> LogicalType {
    use catalog_step::SystemType;
    match base {
        SystemType::Date => LogicalType::Scalar(ScalarType::DateDay),
        SystemType::Duration => LogicalType::Scalar(ScalarType::Duration(TimeUnit::Nanosecond)),
        SystemType::Instant => system_instant_type(),
        SystemType::Temporal => system_temporal_type(),
        _ => unreachable!("catalog field type"),
    }
}

fn validate_schema_field(field: &Field, duplicate: bool) -> Result<()> {
    if duplicate { return Err(repeated_column_id(field.id)); }
    field.data_type.validate()?;
    Ok(())
}

fn repeated_column_id(id: ColumnId) -> Anomaly {
    Anomaly::from_code(crate::errors::DUPLICATE_COLUMN_ID, format!("Repeated column {}", id.0))
}

#[test]
fn joining_validated_schemas_preserves_field_order_and_the_first_repeated_id() {
    let mut binder = Binder::default();
    let fields = (0..96).map(|id| binder.field(format!("f{id}"), None, LogicalType::Scalar(ScalarType::Utf8)).unwrap()).collect::<Vec<_>>();
    for count in [1, 16, 17, 32] {
        for reverse in [false, true] {
            let mut first = fields[..count].to_vec();
            if reverse { first.reverse(); }
            let left = Schema::new(first).unwrap();
            let right = Schema::new(fields[count..2 * count].to_vec()).unwrap();
            assert!(std::ptr::eq(left.concat(&Schema::default()).unwrap().fields(), left.fields()));
            assert!(std::ptr::eq(Schema::default().concat(&right).unwrap().fields(), right.fields()));
            for (a, b) in [(&left, &right), (&right, &left)] {
                assert!(a.concat(b).unwrap().fields().iter().eq(a.fields().iter().chain(b.fields())));
            }
            let mut repeated = right.fields().to_vec();
            repeated.extend(left.fields().iter().rev().cloned());
            let repeated = Schema::new(repeated).unwrap();
            let last = left.fields().last().unwrap().id;
            assert_eq!(left.first_shared_id(&repeated), Some(last));
            assert_eq!(left.concat(&repeated).unwrap_err(), repeated_column_id(last));
        }
    }
}

fn two_part_tables(catalog: &dyn Catalog, default_database: &str, prefix: &String, table: &str) -> Result<Vec<QualifiedTable>> {
    let mut candidates = vec![QualifiedTable { database: default_database.to_owned(), table: TableRef::new(prefix, table) }];
    if catalog_step::two_part_checks_database(catalog.transaction_scoped(), catalog.databases().contains(prefix)) {
        candidates.push(QualifiedTable { database: prefix.clone(), table: TableRef::new("public", table) });
    }
    Ok(candidates)
}

fn three_part_tables(catalog: &dyn Catalog, default_database: &str, database: &String, schema: &str, table: &str) -> Result<Vec<QualifiedTable>> {
    match catalog_step::three_part_database_check(
        catalog.transaction_scoped(), database == default_database, catalog.databases().contains(database),
    ) {
        ThreePartVerdict::CrossDbInTransaction => Err(table_not_found(format!("A transaction resolves tables only within its own database ('{default_database}')"))),
        ThreePartVerdict::UnknownDatabase => Err(Anomaly::from_code(crate::errors::UNKNOWN_DB, format!("Unknown database: {database}"))),
        ThreePartVerdict::Allowed => Ok(vec![QualifiedTable { database: database.clone(), table: TableRef::new(schema, table) }]),
    }
}

fn table_list_bytes(database: &String, tables: &Vec<TableBinding>) -> Result<usize> {
    let base = tables.capacity().checked_mul(std::mem::size_of::<TableBinding>())
        .and_then(|n| catalog_step::checked_bytes_add(n, database.capacity()))
        .ok_or_else(catalog_lookup_overflow)?;
    tables.iter().try_fold(base, |size, table| {
        catalog_step::checked_bytes_add(size, binding_retained_bytes(table)?).ok_or_else(catalog_lookup_overflow)
    })
}

fn record_reached<'a>(
    reached: &mut BTreeMap<TableRef, bool>, passed: &mut Vec<&'a QualifiedTable>, name: &'a QualifiedTable, action: ReachedAction,
) {
    match action {
        ReachedAction::RecordMissingAndPass => { reached.entry(name.table.clone()).or_insert(false); passed.push(name); }
        ReachedAction::PassOnly => { passed.push(name); }
        ReachedAction::RecordFoundAndDrainPassed => {
            reached.insert(name.table.clone(), true);
            for earlier in passed.drain(..) { reached.insert(earlier.table.clone(), false); }
        }
    }
}

fn table_lookup_bytes(name: &QualifiedTable, table: Option<&TableBinding>) -> Result<usize> {
    let table_size = match table { Some(table) => binding_retained_bytes(table)?, None => 0 };
    catalog_step::checked_bytes_add(qualified_name_bytes(name), table_size).ok_or_else(catalog_lookup_overflow)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn catalog_codes_and_search_path_resolution() {
    assert_eq!(parse_system_field("v:i16").1, LogicalType::Scalar(ScalarType::I16));
    assert_eq!(parse_system_field("v:ls").1, LogicalType::list(LogicalType::Scalar(ScalarType::Utf8)));
    assert_eq!(catalog_step::first_table_wins(1, Some(7)), Ok(7));
    assert_eq!(catalog_step::first_table_wins(2, Some(7)), Err(Some(7)));
}
