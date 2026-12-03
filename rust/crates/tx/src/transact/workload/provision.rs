use super::*;

/// A branch-line provisioning authority. In-database branches are retired (OD-ST2), so a
/// provisioning request refuses [`BRANCHES_RETIRED`]; the type stays so the request still decodes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LineProvision {
    pub branch: String,
    pub registry: TableRef,
    pub generation: [u8; 16],
    pub owner: Point,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub clear_source_tables: Vec<TableRef>,
}

pub(super) fn application_table(table: &TableRef) -> bool {
    !matches!(
        table.schema.as_str(),
        "xt" | "information_schema" | "pg_catalog"
    ) && bounded(&table.schema)
        && bounded(&table.table)
}
