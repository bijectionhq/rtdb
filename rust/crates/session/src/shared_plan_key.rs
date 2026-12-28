use std::collections::BTreeMap;

use rtdb_storage_encoding::logical::LogicalType;

/// Everything besides its catalog lookups that planning a SQL statement reads.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SharedPlanKey {
    pub source: String,
    pub search_path: Vec<String>,
    pub parameter_types: BTreeMap<usize, LogicalType>,
    pub timezone: String,
    pub generate_series_end_exclusive: bool,
}
