#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod access;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod access_step;
mod allocation;
mod backfill;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod backfill_span;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod binary_op;
mod can_fail;
mod candidates;
pub use candidates::{CandidateIids, IidScope};
mod catalog;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod catalog_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decorrelate_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lookup_replay;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod names_once;
mod expr;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod expr_step;
mod relation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod relation_step;
mod physical;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod physical_step;
mod statement;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod statement_step;
mod control;
mod embedded;
mod patch;
pub mod parameters;
pub mod side_index;
pub mod index_read;
mod explain;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod explain_step;

pub use allocation::{expression_allocation_bound, local_relation_allocation_bound, relation_allocation_bound, schema_allocation_bound};
pub use backfill::{BackfilledColumn, DroppedTable};
pub use can_fail::{decides, infallible, tested_in_order};
pub use catalog::{
    Binder, Catalog, CatalogLookups, ColumnQualifier, Field, Identifier, NamesOnce, QualifiedTable,
    RecordingCatalog, Schema, StatementCatalog, SystemCatalog, SystemRelationFamily, SystemRelationId,
    SystemRelationSpec, TableBinding, TableSource, Unresolved, UserColumnName, key_side_of, reaches_the_same,
    resolve_table, system_instant_type, table_not_found,
};
pub use expr::{
    BinaryOp, ColumnId, Expr, SourceSpan, SubscriptBase, UnaryOp, between_type, bind_clock_timezone, call_analyzer,
    checked_membership_type, conjuncts, field_type,
};
pub use rtdb_lang::{
    CastPlan, CastTarget, CastTimezone, ComputeDispatch, EffectDispatch, IntervalField,
    IntervalQualifier, ScalarId, Volatility, analyzer_index, default_decimal_type,
    fractional_precision, names_object, range_bin_element_type, truncation_zone, validate_comparison_types, validate_predicate_comparison_types,
    validate_equality_types,
};
pub use rtdb_text::Analyzer;
pub use relation::{
    AggregateExpr, AggregateFunction, AggregateOp, ApplyKind, JoinKind, LiteralArrowPages, LiteralPageSource,
    MaterializedBinding, NamedExpr, OrdinalityScope, PercentileFraction, PercentileKind, Relation, RelationNode,
    Scan, ScanAccess, SetOperator, SortExpr, TemporalFilter, WindowExpr, WindowFunction, unnest_element_type,
};
pub use access_step::{PlaceDemand, ScanPath};
pub use physical::{
    EmissionMode, PhysicalNode, PhysicalOperator, WindowInputOrder, WindowKeyLayout,
};
pub use physical_step::{SchemaAppend, SchemaDependent, SchemaMap, SchemaPair, SchemaRule, SchemaSource, schema_step};
pub use physical_step::{WindowNumericOrder, WindowNumericOrderColumn, WindowRowNumberLimit};
pub use statement::{
    Ddl, Dml, PreparedStatement, QuerySettings, RecordFields, Returning, SettingValue, SqlNotice, Statement,
};
pub use control::{
    ControlAccessOptions, ControlStatement, ControlValue, ReadOnlyOptions, ReadWriteOptions, ResetTarget,
    TransactionOptions,
};
pub use embedded::{EmbeddedLanguage, EmbeddedQuery, EmbeddedScope};
pub use patch::{PatchDateTime, PatchEndpoint};
pub use parameters::{BoundParameters, Fixed, ParameterIndex, ParameterSlot};
pub use side_index::{AccessClaim, ClaimContext, ClaimProvider, ClaimShape, attach_claims, select_claim};
pub use explain::{ExplainMode, ExplainPlan, explain_analyze_schema};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod apply_push;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod apply_shapes;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bound_reach;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod column_need;
mod constants;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod equal_columns;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod failure_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod filter_carry;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod group_filter;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod implied_constants;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_evidence;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_push;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_sides;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod node_walk;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod number_bound;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod one_page;
mod optimize;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod output_sources;
pub mod pushdown;
mod rewrite;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_estimate;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_need;
mod rules;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rules_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selection_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod test_places;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod plan_shape;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rule_shapes;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sorted_prefix;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod test_stages;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tests_beneath;
pub mod errors;

pub use join_evidence::{JoinBuildReason, JoinPlanEvidence};
pub use join_push::{condition_moves, extends_side};
pub use key_sides::Side as KeySide;
pub use rules::filtered_left_unnest_source;
pub use constants::{Assuming, prepare_assuming_constants};
pub use optimize::{TableStatistics, decorrelate, order_with_statistics, prepare};
pub use rewrite::{Ids, with_children};
