//! A relation operator owns its edges independently of its scalar, schema and storage payloads.
//! The planner supplies those payloads in relation.rs. Traversal only borrows the edges.

use std::sync::Arc;
use serde::{Deserialize, Serialize};

/// An immutable lexical binding; references retain this definition and are opened within its `Let` scope.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MaterializedBinding<Relation> { pub name: String, pub relation: Arc<Relation> }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum RelationNode<
    Relation, Expr, Field, PageRows, OrdinalityScope, Scan, NamedExpr, JoinKind, ApplyKind,
    AggregateExpr, ColumnId, SortExpr, WindowExpr, SetOperator, PatchEndpoint, EffectDispatch, LiteralArrowPages,
> {
    Values { rows: Vec<Vec<Expr>> },
    /// Rows from an explicit sequence of input pages, including empty pages.
    LiteralPages { pages: Vec<Vec<Vec<Expr>>> },
    List { expr: Expr, element: Field, #[serde(default = "Option::default")] page_rows: Option<PageRows> },
    /// Materializes the selected list during opening and publishes one page, including an empty page.
    /// Statically non-list scalar payloads are not demanded; null and non-list results produce an empty page.
    ColumnTable { expr: Expr, element: Field },
    #[serde(alias = "PageOrdinality")]
    Ordinality { input: Arc<Relation>, field: Field, #[serde(default)] scope: OrdinalityScope },
    Scan(Scan),
    Project { input: Arc<Relation>, expressions: Vec<NamedExpr> },
    /// Appends new fields to the input schema in expression order.
    /// Each expression reads the original input fields.
    Extend { input: Arc<Relation>, expressions: Vec<NamedExpr> },
    Rename { input: Arc<Relation>, prefix: String, expressions: Vec<NamedExpr> },
    Let { binding: Arc<MaterializedBinding<Relation>>, body: Arc<Relation> },
    Reference { binding: Arc<MaterializedBinding<Relation>> },
    Filter { input: Arc<Relation>, predicate: Expr },
    Join { left: Arc<Relation>, right: Arc<Relation>, kind: JoinKind, condition: Option<Expr> },
    Apply { input: Arc<Relation>, dependent: Arc<Relation>, arguments: Vec<(usize, Expr)>, kind: ApplyKind, output: Option<Field> },
    /// Appends a nullable Boolean mark to each input row.
    /// - `dependent` has one candidate column; `arguments` bind unique zero-based dependent parameters from input expressions.
    /// - `comparison` reads the combined input/candidate schema and returns Boolean or null.
    /// - `output` has nullable Boolean type and is appended to the input schema.
    /// - A match yields true, an unmatched unknown comparison yields null, and an empty or all-false comparison set yields false.
    /// Empty arguments select a shared build before input evaluation, with scalar equality hash selection and whole-build null facts.
    /// Correlated builds evaluate their complete comparison batch for each input row; shared comparisons stop at true.
    Mark { input: Arc<Relation>, dependent: Arc<Relation>, arguments: Vec<(usize, Expr)>, #[serde(default = "Option::default")] condition: Option<Expr>, comparison: Expr, output: Field },
    Aggregate { input: Arc<Relation>, groups: Vec<NamedExpr>, aggregates: Vec<AggregateExpr> },
    Window { input: Arc<Relation>, partition_by: Vec<ColumnId>, order_by: Vec<SortExpr>, expressions: Vec<WindowExpr> },
    Sort { input: Arc<Relation>, order_by: Vec<SortExpr> },
    SortLimit { input: Arc<Relation>, order_by: Vec<SortExpr>, offset: Option<Expr>, fetch: Option<Expr> },
    Limit { input: Arc<Relation>, offset: Option<Expr>, fetch: Option<Expr> },
    Distinct { input: Arc<Relation> },
    Set { left: Arc<Relation>, right: Arc<Relation>, operator: SetOperator, all: bool },
    Unnest { input: Arc<Relation>, expr: Expr, element: Field, ordinality: Option<Field>, outer: bool },
    /// Input is ordered by IID then valid-from, with nonoverlapping intervals per IID.
    PatchGaps { input: Arc<Relation>, iid: ColumnId, valid_from: ColumnId, valid_to: ColumnId, document: ColumnId, from: PatchEndpoint, to: PatchEndpoint },
    /// Hoisted suspending effect overload (`sleep`, `pg_sleep`, `pg_sleep_for`, host effect extensions)
    /// awaited by the executor through pass G's effect port (Pass I §3.3, M12a).
    Effect { input: Arc<Relation>, dispatch: EffectDispatch, args: Vec<Expr>, output: Field },
    #[serde(rename(serialize = "LiteralPages"), skip_deserializing)]
    ArrowLiteralPages { pages: LiteralArrowPages },
}
