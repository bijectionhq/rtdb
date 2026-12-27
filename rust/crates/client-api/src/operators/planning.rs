//! Plan reads from their declared properties without opening a snapshot.

mod engine;

use engine::explain;
use super::{
    algebra::{AccessPredicate, MaintainedAdmissionEvidence, Properties, ValidTime},
    join::{JoinAccess, JoinStrategy, window::WindowOp},
};
use crate::{filter::{OrderKey, Predicate}, model::{TableDef, TableName}, query::{Query, equijoin::Mode}};
use rtdb_typed_model::operators::{
    planning::{self as native, ShownReceipt as _},
    query::window::{WindowSeekInputs, plan_window_with_receipt},
    seek::{RangeAccess, aggregate_index, range_access},
};

/// What a read touches to find its rows.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AccessClass {
    /// An empty answer, an order of joins or work on rows already held.
    None,
    /// The entries of an index or of a key range.
    Indexed,
    /// Every row of a place, a table or a vector column.
    Scan,
    /// Candidates of an approximate index.
    Approximate,
}

/// A caller may branch on access class and exactness.
/// The detail is diagnostic text and may change with the planner.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadExplain {
    pub access: AccessClass,
    pub exact: bool,
    /// Absent for a choice made before any row was read.
    pub rows_examined: Option<u64>,
    /// Absent when the engine does not count bytes.
    pub bytes_read: Option<u64>,
    pub detail: Option<String>,
}

impl ReadExplain {
    /// Remove the entire detail because it can name costs and statistics.
    #[must_use]
    pub fn redacted(mut self) -> Self {
        self.detail = None;
        self
    }
}

/// How a join reads the partners of a left window.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JoinAccessPlan {
    pub access: JoinAccess,
    pub explain: ReadExplain,
}

/// Choose the access of a join to its right side, from the properties of that side.
pub fn plan_join_access(
    mode: Mode, right: &Properties, unique_point: bool, staged: bool, residual: bool, allow_cost_alternatives: bool,
) -> JoinAccessPlan {
    let choice = native::plan_join_access(mode, right, unique_point, staged, residual, allow_cost_alternatives);
    JoinAccessPlan { access: choice.plan, explain: explain(&choice.receipt) }
}

/// Summarize how a join page found its partners across probe windows.
pub fn plan_join_probe_summary(
    dominant: Option<JoinStrategy>, run_reads: usize, scope: &AccessPredicate, allow_cost_alternatives: bool,
) -> ReadExplain {
    explain(&native::plan_join_probe_summary(dominant, run_reads, scope, allow_cost_alternatives))
}

/// What a grouped read allows.
#[derive(Clone, Copy, Debug)]
pub struct GroupPlanInputs<'a> {
    pub properties: &'a Properties,
    pub guard_context: bool,
    pub allow_cost_alternatives: bool,
    pub staged: bool,
    /// Whether a maintained view could answer this shape.
    pub maintained_eligible_shape: bool,
    /// The admission of the view that does answer it.
    pub maintained_evidence: Option<MaintainedAdmissionEvidence>,
    pub retainable_shape: bool,
    pub retained_hit: bool,
    pub paged_resume: bool,
    pub estimated_group_bytes: Option<u64>,
    pub retained_budget_remaining: u64,
}

/// How a grouped read is answered.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GroupPlan {
    /// Whether the read folds its groups and keeps them for the next page.
    pub retains_fold: bool,
    pub explain: ReadExplain,
}

/// Choose a grouped plan and report whether it retains the fold for reuse.
pub fn plan_group(inputs: GroupPlanInputs<'_>) -> GroupPlan {
    let choice = native::plan_group(native::GroupPlanInputs {
        properties: inputs.properties,
        seek: None,
        guard_context: inputs.guard_context,
        allow_cost_alternatives: inputs.allow_cost_alternatives,
        staged: inputs.staged,
        has_index_only_aggregate: false,
        maintained_eligible_shape: inputs.maintained_eligible_shape,
        maintained_available: inputs.maintained_evidence.is_some(),
        maintained_evidence: inputs.maintained_evidence,
        retainable_shape: inputs.retainable_shape,
        retained_hit: inputs.retained_hit,
        paged_resume: inputs.paged_resume,
        estimated_group_bytes: inputs.estimated_group_bytes,
        retained_budget_remaining: Some(inputs.retained_budget_remaining),
    });
    let retains_fold = match choice.plan {
        native::GroupStrategy::MaterializedFold { retain_result } => retain_result,
        native::GroupStrategy::IndexOnlyAggregate | native::GroupStrategy::MaintainedDelta
        | native::GroupStrategy::RetainedPages | native::GroupStrategy::OrderedSeek { .. } => false,
    };
    GroupPlan { retains_fold, explain: explain(&choice.receipt) }
}

/// Plan a complete window fold that checks the row bound before the first page.
pub fn plan_folded_window(
    op: WindowOp, has_any_of: bool, scope: &AccessPredicate, allow_cost_alternatives: bool,
) -> ReadExplain {
    let choice = plan_window_with_receipt(WindowSeekInputs {
        index_fields: &[],
        lead_partition_field: None,
        op,
        has_any_of,
        lead_excludes_null: false,
        require_eager_bound_check: true,
        has_fallible_eval: false,
        ordered_seek_allowed: false,
    });
    explain(&choice.receipt.sanitize_for_scope(scope, allow_cost_alternatives))
}

/// What an index says about the rows of one join key.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IndexShape {
    UniqueExactKey,
    OrderedFullKey,
    OrderedPrefixKey,
    MaterializedKeyed,
    MaterializedUnkeyed,
}

impl From<IndexShape> for native::IndexShape {
    fn from(shape: IndexShape) -> Self {
        match shape {
            IndexShape::UniqueExactKey => Self::UniqueExactKey,
            IndexShape::OrderedFullKey => Self::OrderedFullKey,
            IndexShape::OrderedPrefixKey => Self::OrderedPrefixKey,
            IndexShape::MaterializedKeyed => Self::MaterializedKeyed,
            IndexShape::MaterializedUnkeyed => Self::MaterializedUnkeyed,
        }
    }
}

/// The right side of one relationship.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JoinOrderTarget {
    Table {
        table: TableName,
        index: String,
        /// The key columns of the right side in index order.
        key_columns: Vec<String>,
        index_shape: IndexShape,
        /// A column of this table that the side filters by equality.
        filter_column: Option<String>,
        /// Whether another predicate also filters this side.
        has_residual_filter: bool,
    },
    /// Rows this request already holds.
    Materialized {
        rows: u64,
        distinct_keys: Option<u64>,
        max_key_fanout: Option<u64>,
        index_shape: IndexShape,
    },
}

impl From<JoinOrderTarget> for native::JoinOrderTarget {
    fn from(target: JoinOrderTarget) -> Self {
        match target {
            JoinOrderTarget::Table { table, index, key_columns, index_shape, filter_column, has_residual_filter } => {
                Self::Table { table, index, key_columns, index_shape: index_shape.into(), filter_column, has_residual_filter }
            },
            JoinOrderTarget::Materialized { rows, distinct_keys, max_key_fanout, index_shape } => {
                Self::Materialized { rows, distinct_keys, max_key_fanout, index_shape: index_shape.into() }
            },
        }
    }
}

/// One relationship of a join, in declared order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JoinOrderStep {
    /// The relations its left key reads, with zero denoting the base relation.
    pub parents: Vec<usize>,
    /// Whether the step may run before or after another.
    pub commutes: bool,
    pub mode: Mode,
    pub unique: bool,
    pub right_admission: AccessPredicate,
    pub right_valid_time: ValidTime,
    pub staged: bool,
    /// The base column its key reads, when the base is a table and its only parent.
    pub base_key_column: Option<String>,
    pub target: JoinOrderTarget,
}

impl From<JoinOrderStep> for native::JoinOrderStepSpec {
    fn from(step: JoinOrderStep) -> Self {
        Self {
            parents: step.parents,
            must_precede_by: Vec::new(),
            commutes: step.commutes,
            mode: step.mode,
            unique: step.unique,
            right_admission: step.right_admission,
            right_valid_time: step.right_valid_time,
            staged: step.staged,
            base_key_column: step.base_key_column,
            target: step.target.into(),
        }
    }
}

/// The relationships of a join over one base relation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JoinOrderRequest {
    pub base_table: Option<TableName>,
    pub base_admission: AccessPredicate,
    pub base_valid_time: ValidTime,
    pub base_staged: bool,
    pub allow_cost_alternatives: bool,
    pub steps: Vec<JoinOrderStep>,
}

/// The order that the relationships run in.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JoinOrderPlan {
    pub order: Vec<usize>,
    pub explain: ReadExplain,
}

impl JoinOrderRequest {
    /// Order the relationships by declaration without reading table statistics.
    pub fn plan(self) -> rtdb_value::error::Result<JoinOrderPlan> {
        let choice = native::JoinOrderPlanRequest {
            base_table: self.base_table,
            base_admission: self.base_admission,
            base_valid_time: self.base_valid_time,
            base_staged: self.base_staged,
            protected_order_fixed: false,
            allow_cost_alternatives: self.allow_cost_alternatives,
            steps: self.steps.into_iter().map(Into::into).collect(),
        }
        .plan_without_snapshot()?;
        Ok(JoinOrderPlan { order: choice.plan, explain: explain(&choice.receipt) })
    }
}

/// The index order for a complete range, or `None` for primary keys or a scan.
pub fn range_order(table: &TableDef, predicate: &Predicate) -> Option<Vec<OrderKey>> {
    match range_access(table, predicate) {
        RangeAccess::Ordered { order, .. } => Some(order),
        RangeAccess::PrimaryKeys | RangeAccess::Scan => None,
    }
}

/// Whether a covering index can answer the aggregate without reading the rows.
pub fn groups_are_indexed(table: &TableDef, query: &Query) -> bool {
    aggregate_index(table, query, None).is_some()
}
