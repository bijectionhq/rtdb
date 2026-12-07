use rtdb_value::ordered::StructFields;
use rtdb_plan::{InspectionTable, SystemTable, TableBinding, TableSource};
use rtdb_value::{logical::{ListKind, LogicalType as L, ScalarType as S, TimeUnit}, id::TableRef};

pub struct Definition { source: TableSource, fields: &'static str }
pub fn allocation_bound(database: &str) -> rtdb_value::error::Result<usize> {
    DEFINITIONS.iter().try_fold(4096usize, |bytes, definition| {
        bytes.checked_add(definition.allocation_bound(database)?).ok_or_else(system_schema_size)
    })
}
fn system_schema_size() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect("rtdb.query/catalog-size", "System schema allocation exceeds addressable memory")
}
pub const DEFINITIONS: &[Definition] = &[
    Definition { source: TableSource::System(SystemTable::Tables), fields: "table_catalog:s table_schema:s table_name:s table_type:s" },
    Definition { source: TableSource::System(SystemTable::Columns), fields: "table_catalog:s table_schema:s table_name:s column_name:s data_type:s udt_schema:s udt_name:s ordinal_position:i column_default:s? is_nullable:s is_identity:s is_generated:s generation_expression:s? character_maximum_length:i? character_octet_length:i? numeric_precision:i? numeric_scale:i? datetime_precision:i? numeric_precision_radix:i? character_set_catalog:s? character_set_schema:s? character_set_name:s? collation_catalog:s? collation_name:s? xt_type:s" },
    Definition { source: TableSource::System(SystemTable::Schemata), fields: "catalog_name:s schema_name:s schema_owner:s" },
    Definition { source: TableSource::System(SystemTable::TableConstraints), fields: "constraint_catalog:s? constraint_schema:s? constraint_name:s? table_catalog:s? table_schema:s? table_name:s? constraint_type:s? is_deferrable:s? initially_deferred:s?" },
    Definition { source: TableSource::System(SystemTable::KeyColumnUsage), fields: "constraint_catalog:s? constraint_schema:s? constraint_name:s? table_catalog:s? table_schema:s? table_name:s? column_name:s? ordinal_position:i? position_in_unique_constraint:i?" },
    Definition { source: TableSource::System(SystemTable::ConstraintColumnUsage), fields: "table_catalog:s? table_schema:s? table_name:s? column_name:s? constraint_catalog:s? constraint_schema:s? constraint_name:s?" },
    Definition { source: TableSource::System(SystemTable::PgTables), fields: "schemaname:s tablename:s tableowner:s tablespace:null" },
    Definition { source: TableSource::System(SystemTable::PgType), fields: "oid:i typname:s typnamespace:i typowner:i typcategory:s typtype:s typbasetype:i typnotnull:b typtypmod:i typsend:s typreceive:s typinput:s typoutput:s typrelid:i typelem:i typarray:i typlen:i? typbyval:b? typalign:s? typstorage:s? typcollation:i? typdefault:s? typndims:i? typdelim:s? typispreferred:b? typisdefined:b?" },
    Definition { source: TableSource::System(SystemTable::PgClass), fields: "oid:i relname:s relnamespace:i relowner:i relkind:s relam:i relchecks:i relhasindex:b relhasrules:b relhastriggers:b relrowsecurity:b relforcerowsecurity:b relispartition:b reltablespace:i reloftype:i relpersistence:s relreplident:s reltoastrelid:i reltype:i? reltuples:f? relpages:i? relallvisible:i? relnatts:i? relhassubclass:b? relpartbound:s? reloptions:ls?" },
    Definition { source: TableSource::System(SystemTable::PgDescription), fields: "objoid:i classoid:i objsubid:i16 description:s" },
    Definition { source: TableSource::System(SystemTable::PgViews), fields: "schemaname:s viewname:s viewowner:s" },
    Definition { source: TableSource::System(SystemTable::PgMatviews), fields: "schemaname:s matviewname:s matviewowner:s" },
    Definition { source: TableSource::System(SystemTable::PgAttribute), fields: "attrelid:i attname:s atttypid:i attlen:i attnum:i attisdropped:b attnotnull:b atttypmod:i attidentity:s attgenerated:s attcompression:s attstorage:s? attalign:s? atthasdef:b? attcollation:i? attislocal:b? attinhcount:i? atthasmissing:b? attndims:i?" },
    Definition { source: TableSource::System(SystemTable::PgNamespace), fields: "oid:i nspname:s nspowner:i nspacl:null" },
    Definition { source: TableSource::System(SystemTable::PgProc), fields: "oid:i proname:s pronamespace:i" },
    Definition { source: TableSource::System(SystemTable::PgDatabase), fields: "oid:i datname:s datallowconn:b datistemplate:b datcollate:s" },
    Definition { source: TableSource::System(SystemTable::PgStatUserTables), fields: "relid:i schemaname:s relname:s n_live_tup:l" },
    Definition { source: TableSource::System(SystemTable::PgSettings), fields: "name:s setting:s" },
    Definition { source: TableSource::System(SystemTable::PgRange), fields: "rngtypid:i rngsubtype:i rngmultitypid:i rngcollation:i rngsubopc:i rngcanonical:s rngsubdiff:s" },
    Definition { source: TableSource::System(SystemTable::PgAm), fields: "oid:i amname:s amhandler:s amtype:s" },
    Definition { source: TableSource::System(SystemTable::PgUser), fields: "usename:s usesuper:b passwd:s?" },
    Definition { source: TableSource::System(SystemTable::PgRoles), fields: "oid:i rolname:s rolsuper:b rolcanlogin:b" },
    Definition { source: TableSource::System(SystemTable::PgAuthMembers), fields: "roleid:i member:i grantor:i? admin_option:b" },
    Definition { source: TableSource::System(SystemTable::PgDepend), fields: "classid:i objid:i objsubid:i refclassid:i refobjid:i refobjsubid:i deptype:s" },
    Definition { source: TableSource::System(SystemTable::PgEnum), fields: "oid:i enumtypid:i enumsortorder:f enumlabel:s" },
    Definition { source: TableSource::System(SystemTable::PgConstraint), fields: "oid:i conname:s connamespace:i contype:s condeferrable:b condeferred:b convalidated:b conrelid:i contypid:i conindid:i conparentid:i confrelid:i confupdtype:s confdeltype:s confmatchtype:s conislocal:b coninhcount:i connoinherit:b conkey:li? confkey:li?" },
    Definition { source: TableSource::System(SystemTable::PgExtension), fields: "oid:i extname:s extowner:i extnamespace:i extrelocatable:b extversion:s extconfig:li? extcondition:ls?" },
    Definition { source: TableSource::System(SystemTable::PgAttrdef), fields: "oid:i adrelid:i adnum:i adbin:s?" },
    Definition { source: TableSource::System(SystemTable::PgSequence), fields: "seqrelid:i seqtypid:i seqstart:l seqincrement:l seqmax:l seqmin:l seqcache:l seqcycle:b" },
    Definition { source: TableSource::System(SystemTable::PgCollation), fields: "oid:i collname:s collnamespace:i collowner:i collprovider:s collisdeterministic:b collencoding:i collcollate:s? collctype:s? colliculocale:s? collversion:s?" },
    Definition { source: TableSource::System(SystemTable::PgOpclass), fields: "oid:i opcmethod:i opcname:s opcnamespace:i opcowner:i opcfamily:i opcintype:i opcdefault:b opckeytype:i" },
    Definition { source: TableSource::System(SystemTable::PgIndex), fields: "indexrelid:i indrelid:i indnatts:i indnkeyatts:i indisunique:b indnullsnotdistinct:b indisprimary:b indisexclusion:b indimmediate:b indisclustered:b indisvalid:b indcheckxmin:b indisready:b indislive:b indisreplident:b indkey:li? indcollation:li? indclass:li? indoption:li? indexprs:s? indpred:s?" },
    Definition { source: TableSource::System(SystemTable::TrieStats), fields: "schema_name:s table_name:s trie_key:s level:i recency:date? trie_state:s data_file_size:l row_count:l? temporal_metadata:temporal?" },
    Definition { source: TableSource::System(SystemTable::Indexes), fields: "table:s name:s kind:s columns:ls partition_columns:ls generation:l options:tags" },
    Definition { source: TableSource::System(SystemTable::LiveTrieArtefacts), fields: "schema_name:s table_name:s object_key:s kind:s definition_name:s? definition_ordinal:l encoding:s definition_version:l historical:b file_size:l?" },
    Definition { source: TableSource::System(SystemTable::LiveOrderedIndexStorage), fields: "schema_name:s table_name:s index_name:s definition_version:l through_block:l file_bytes:l" },
    Definition { source: TableSource::System(SystemTable::LiveTables), fields: "schema_name:s table_name:s row_count:l" },
    Definition { source: TableSource::System(SystemTable::LiveColumns), fields: "schema_name:s table_name:s col_name:s col_type:s" },
    Definition { source: TableSource::System(SystemTable::MetricsTimers), fields: "name:s tags:tags count:l mean_time:duration? p75_time:duration? p95_time:duration? p99_time:duration? p999_time:duration? max_time:duration?" },
    Definition { source: TableSource::System(SystemTable::MetricsGauges), fields: "name:s tags:tags value:f" },
    Definition { source: TableSource::System(SystemTable::MetricsCounters), fields: "name:s tags:tags count:f" },
    Definition { source: TableSource::Inspection(InspectionTable::SourceLogMsgs), fields: "msg_id:l log_offset:l log_timestamp:instant msg_type:s msg:s tx_ops:s?" },
    Definition { source: TableSource::Inspection(InspectionTable::ReplicaLogMsgs), fields: "msg_id:l log_offset:l log_timestamp:instant msg_type:s msg:s" },
];

pub fn definition(table: &TableRef) -> Option<&'static Definition> { definition_for(TableSource::resolve(table)) }

pub fn definition_for(source: TableSource) -> Option<&'static Definition> {
    DEFINITIONS.iter().find(|entry| entry.source == source)
}
impl Definition {
    pub fn name(&self) -> (&'static str, &'static str) { self.source.catalog_name().expect("catalog definition has a catalog source") }

    pub fn allocation_bound(&self, database: &str) -> rtdb_value::error::Result<usize> {
        let (schema, table) = self.name();
        database.len().checked_add(schema.len()).and_then(|n| n.checked_add(table.len()))
            .and_then(|n| n.checked_add(self.fields.len())).and_then(|n| n.checked_mul(256))
            .and_then(|n| n.checked_add(4096)).ok_or_else(system_schema_size)
    }
    pub fn columns(&self) -> StructFields<L> {
        // Upstream `xtdb.sql/xform-table-info` orders every catalog table's columns alphabetically for `SELECT *`.
        let mut fields: Vec<(String, L)> = self.fields.split_ascii_whitespace().map(|field| {
            let (name, ty) = field.split_once(':').expect("catalog field delimiter");
            let base = ty.strip_suffix('?').unwrap_or(ty);
            let value = match base {
                "s" => L::Scalar(S::Utf8), "i" => L::Scalar(S::I32), "l" => L::Scalar(S::I64), "i16" => L::Scalar(S::I16),
                "b" => L::Scalar(S::Bool), "f" => L::Scalar(S::F64), "null" => L::Null,
                "li" => L::list(L::Scalar(S::I32)), "ls" => L::list(L::Scalar(S::Utf8)),
                "date" => L::Scalar(S::DateDay), "duration" => L::Scalar(S::Duration(TimeUnit::Nanosecond)),
                "instant" => instant(),
                "tags" => L::List { kind: ListKind::Map { sorted: false }, element: Box::new(L::Struct(StructFields::from([("key".into(), L::Scalar(S::Utf8)), ("value".into(), L::Scalar(S::Utf8))]))) },
                "temporal" => L::Struct(["min_valid_from", "max_valid_from", "min_valid_to", "max_valid_to", "min_system_from", "max_system_from"].into_iter().map(|name| (name.into(), instant())).collect()),
                _ => unreachable!("catalog field type"),
            };
            (name.to_owned(), if ty.ends_with('?') { value.maybe() } else { value })
        }).collect();
        fields.sort_by(|(left, _), (right, _)| left.cmp(right));
        fields.into_iter().collect()
    }
    pub fn binding(&self, database: &str) -> TableBinding {
        TableBinding::catalog(database, self.source, self.columns()).expect("catalog definition has a catalog source")
    }
}
pub fn instant() -> L { L::Scalar(S::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) }) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_table_columns_are_ordered_alphabetically_like_upstream() {
        for entry in DEFINITIONS {
            let names: Vec<_> = entry.columns().keys().cloned().collect();
            let mut sorted = names.clone();
            sorted.sort();
            assert_eq!(names, sorted, "{}.{} columns must be sorted alphabetically", entry.name().0, entry.name().1);
        }
        assert_eq!(
            definition(&TableRef::new("information_schema", "key_column_usage")).unwrap().columns().keys().map(String::as_str).collect::<Vec<_>>(),
            ["column_name", "constraint_catalog", "constraint_name", "constraint_schema", "ordinal_position", "position_in_unique_constraint", "table_catalog", "table_name", "table_schema"],
        );
        assert_eq!(
            definition(&TableRef::new("information_schema", "table_constraints")).unwrap().columns().keys().map(String::as_str).collect::<Vec<_>>(),
            ["constraint_catalog", "constraint_name", "constraint_schema", "constraint_type", "initially_deferred", "is_deferrable", "table_catalog", "table_name", "table_schema"],
        );
    }
}
