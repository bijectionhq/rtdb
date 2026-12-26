use crate::{ColumnId, Expr, QualifiedTable, Relation, Schema, TemporalFilter};
use crate::statement_step::{Charge, query_width, retain};
use rtdb_value::{logical::LogicalType, value::Value};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Dml {
    Insert { table: QualifiedTable, input: Arc<Relation>, returning: Option<Returning> },
    Update { table: QualifiedTable, input: Arc<Relation>, assignments: Vec<(String, Expr)>, valid_time: TemporalFilter, returning: Option<Returning> },
    Delete { table: QualifiedTable, input: Arc<Relation>, valid_time: TemporalFilter, returning: Option<Returning> },
    Erase { table: QualifiedTable, input: Arc<Relation> },
    /// `records` says for each row of `input`, in order, which fields its record names. The row holds null in every other
    /// column, and the patch leaves the stored value there.
    Patch { table: QualifiedTable, input: Arc<Relation>, valid_time: TemporalFilter, records: Vec<RecordFields> },
    Assert { input: Arc<Relation>, message: Option<String> },
}

/// Which fields a record names.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordFields {
    Literal(BTreeSet<String>),
    /// Those of the value that the argument at this position holds. Its type can cover the arguments of other rows, so
    /// the plan does not know them.
    Argument(usize),
}

/// The projected response fields and the row image used to stage the mutation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Returning {
    pub schema: Schema,
    pub source_columns: BTreeSet<ColumnId>,
}

impl Dml {
    pub fn returning(&self) -> Option<&Returning> {
        match self {
            Self::Insert { returning, .. } | Self::Update { returning, .. } | Self::Delete { returning, .. } => returning.as_ref(),
            Self::Erase { .. } | Self::Patch { .. } | Self::Assert { .. } => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PrepareIndexLease {
    pub owner: Vec<u8>,
    pub expires_at_micros: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Ddl {
    /// `placement` is Home unless the statement placed the table (SHARD-v1 §7).
    CreateTable {
        table: QualifiedTable, columns: Vec<(String, LogicalType)>,
        #[serde(default)]
        placement: rtdb_value::id::PlacementClass,
    },
    /// `history` is false when the index covers only the current side (fts.allium: SearchIndexDefinition).
    CreateSearchIndex {
        name: String, table: QualifiedTable, columns: Vec<String>,
        #[serde(with = "crate::relation::analyzer_name")]
        analyzer: rtdb_text::Analyzer,
        history: bool, if_not_exists: bool, prepare: Option<PrepareIndexLease>,
    },
    DropSearchIndex { name: String },
    CreateOrderedIndex { name: String, table: QualifiedTable, columns: Vec<String>, if_not_exists: bool },
    DropOrderedIndex { name: String },
    /// An approximate nearest-neighbour index over one vector column, partitioned by `partition` (vector.allium: VectorIndexDefinition).
    CreateVectorIndex { name: String, table: QualifiedTable, column: String, partition: Vec<String>, dimensions: i64, method: String, recall: f64, if_not_exists: bool, prepare: Option<PrepareIndexLease> },
    DropVectorIndex { name: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Statement {
    Query(Arc<Relation>),
    Dml(Dml),
    Explain { relation: Arc<Relation>, mode: crate::ExplainMode },
    Control(Box<crate::ControlStatement>),
    Ddl(Ddl),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// A planning warning, rendered by PostgreSQL as WARNING with SQLSTATE 01000.
pub struct SqlNotice { pub message: String }

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct QuerySettings {
    pub clock_time: Option<SettingValue>,
    pub snapshot_token: Option<SettingValue>,
    pub snapshot_time: Option<SettingValue>,
}

/// Prepared query metadata resolves literal values and parameters without evaluating scalar forms.
/// Unevaluated forms retain their parameter count after syntax and literal validation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum SettingValue {
    Literal(Value),
    /// A SQL timestamp literal retained before Arrow admission for CLOCK_TIME resolution.
    TimestampLiteral(String),
    Parameter { index: usize },
    Unevaluated { parameter_count: usize },
}

impl SettingValue {
    pub fn parameter_count(&self) -> usize {
        match self {
            Self::Literal(_) | Self::TimestampLiteral(_) => 0,
            Self::Parameter { index } => crate::relation_step::relation_parameter_count(Some(*index)),
            Self::Unevaluated { parameter_count } => *parameter_count,
        }
    }
}

impl QuerySettings {
    /// Bounds owned setting values, including unadmitted literal text, for the lifetime of the prepared query.
    /// Size overflow returns an allocation anomaly.
    pub fn retained_bytes(&self) -> rtdb_value::error::Result<usize> {
        let overflow = || rtdb_value::error::Anomaly::from_code(crate::errors::SETTINGS_SIZE, "Query setting allocation overflow");
        [&self.clock_time, &self.snapshot_token, &self.snapshot_time].into_iter().flatten().try_fold(size_of::<Self>(), |bytes, value| {
            let item = match value {
                SettingValue::Literal(value) => Charge::Literal(value.retained_bytes()),
                SettingValue::TimestampLiteral(text) => Charge::Timestamp(text.capacity()),
                SettingValue::Parameter { .. } | SettingValue::Unevaluated { .. } => Charge::Inline,
            };
            retain(bytes, item)?.ok_or_else(overflow)
        })
    }
    pub fn parameter_count(&self) -> usize {
        let width = |setting: &Option<SettingValue>| setting.as_ref().map(SettingValue::parameter_count);
        query_width(width(&self.clock_time), width(&self.snapshot_token), width(&self.snapshot_time))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PreparedStatement {
    pub statement: Statement,
    pub parameter_types: BTreeMap<usize, LogicalType>,
    pub source: String,
    #[serde(default)]
    pub notices: Vec<SqlNotice>,
    #[serde(default)]
    pub settings: QuerySettings,
}
