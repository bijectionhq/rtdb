use std::num::NonZeroUsize;
use std::sync::Arc;

use crate::{
    AggregateExpr, ApplyKind, ColumnId, Expr, Field, JoinKind, LiteralArrowPages, MaterializedBinding, NamedExpr,
    OrdinalityScope, Relation, RelationNode, Scan, Schema, SetOperator, SortExpr, WindowExpr,
};

/// The route chosen during lowering. Stored routes are opened against the execution's captured read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanAccess {
    Stored(StoredAccess),
    Catalog(CatalogAccess),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatalogAccess {
    System,
    Inspection,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoredAccess {
    Direct(TableScan),
    Ordered { fallback: TableScan },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableScan {
    Adaptive,
    Points,
    Match,
    RankedText,
}

impl StoredAccess {
    pub fn fallback(self) -> TableScan {
        match self {
            Self::Direct(scan) | Self::Ordered { fallback: scan } => scan,
        }
    }
}

/// A lowered operator tree with operator arguments and schemas backed by the bound relation.
#[derive(Debug)]
pub struct PhysicalNode {
    relation: Arc<Relation>,
    inputs: Inputs,
}

#[derive(Debug)]
enum Inputs {
    Scan(ScanAccess),
    Leaf,
    Unary([Arc<PhysicalNode>; 1]),
    Binary([Arc<PhysicalNode>; 2]),
}

/// The execution parameters for one operator. Inputs are in the same order as `PhysicalNode::children`.
#[derive(Clone, Copy)]
pub enum PhysicalOperator<'a> {
    Values { rows: &'a Vec<Vec<Expr>> },
    LiteralPages { pages: &'a Vec<Vec<Vec<Expr>>> },
    ArrowLiteralPages { pages: &'a LiteralArrowPages },
    List { expr: &'a Expr, element: &'a Field, page_rows: Option<NonZeroUsize> },
    ColumnTable { expr: &'a Expr, element: &'a Field },
    Ordinality { field: &'a Field, scope: OrdinalityScope },
    Scan { scan: &'a Scan, access: ScanAccess },
    Project { expressions: &'a Vec<NamedExpr> },
    Extend { expressions: &'a Vec<NamedExpr> },
    Rename { prefix: &'a str, expressions: &'a Vec<NamedExpr> },
    Let { binding: &'a Arc<MaterializedBinding> },
    Reference { binding: &'a Arc<MaterializedBinding> },
    Filter { predicate: &'a Expr },
    Join { kind: JoinKind, condition: &'a Option<Expr> },
    Apply { arguments: &'a Vec<(usize, Expr)>, kind: ApplyKind, output: &'a Option<Field> },
    Mark { arguments: &'a Vec<(usize, Expr)>, condition: &'a Option<Expr>, comparison: &'a Expr, output: &'a Field },
    Aggregate { groups: &'a Vec<NamedExpr>, aggregates: &'a Vec<AggregateExpr> },
    Window { partition_by: &'a Vec<ColumnId>, order_by: &'a Vec<SortExpr>, expressions: &'a Vec<WindowExpr> },
    Sort { order_by: &'a Vec<SortExpr> },
    SortLimit { order_by: &'a Vec<SortExpr>, offset: &'a Option<Expr>, fetch: &'a Option<Expr> },
    Limit { offset: &'a Option<Expr>, fetch: &'a Option<Expr> },
    Distinct,
    Set { operator: SetOperator, all: bool },
    Unnest { expr: &'a Expr, element: &'a Field, ordinality: &'a Option<Field>, outer: bool },
    PatchGaps { iid: ColumnId, valid_from: ColumnId, valid_to: ColumnId, document: ColumnId, from: &'a Expr, to: &'a Expr },
}

impl PhysicalNode {
    pub fn lower(relation: Arc<Relation>, scan_access: &impl Fn(&Scan) -> ScanAccess) -> Arc<Self> {
        stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || {
            let lower = |input: &Arc<Relation>| Self::lower(Arc::clone(input), scan_access);
            let inputs = match relation.node() {
                RelationNode::Scan(scan) => Inputs::Scan(scan_access(scan)),
                _ => match relation.children().as_slice() {
                    [] => Inputs::Leaf,
                    [input] => Inputs::Unary([lower(input)]),
                    [left, right] => Inputs::Binary([lower(left), lower(right)]),
                    _ => unreachable!("a relation has at most two inputs"),
                },
            };
            Arc::new(Self { relation, inputs })
        })
    }

    pub fn logical(&self) -> &Arc<Relation> { &self.relation }
    pub fn schema(&self) -> &Schema { self.relation.schema() }

    pub fn children(&self) -> &[Arc<Self>] {
        match &self.inputs {
            Inputs::Scan(_) | Inputs::Leaf => &[],
            Inputs::Unary(children) => children,
            Inputs::Binary(children) => children,
        }
    }

    pub fn operator(&self) -> PhysicalOperator<'_> {
        use PhysicalOperator as Op;

        match self.relation.node() {
            RelationNode::Scan(scan) => {
                let Inputs::Scan(access) = &self.inputs else { unreachable!("scan access is selected during lowering") };
                Op::Scan { scan, access: *access }
            }
            RelationNode::Values { rows } => Op::Values { rows },
            RelationNode::LiteralPages { pages } => Op::LiteralPages { pages },
            RelationNode::ArrowLiteralPages { pages } => Op::ArrowLiteralPages { pages },
            RelationNode::List { expr, element, page_rows } => Op::List { expr, element, page_rows: *page_rows },
            RelationNode::ColumnTable { expr, element } => Op::ColumnTable { expr, element },
            RelationNode::Ordinality { field, scope, .. } => Op::Ordinality { field, scope: *scope },
            RelationNode::Project { expressions, .. } => Op::Project { expressions },
            RelationNode::Extend { expressions, .. } => Op::Extend { expressions },
            RelationNode::Rename { prefix, expressions, .. } => Op::Rename { prefix, expressions },
            RelationNode::Let { binding, .. } => Op::Let { binding },
            RelationNode::Reference { binding } => Op::Reference { binding },
            RelationNode::Filter { predicate, .. } => Op::Filter { predicate },
            RelationNode::Join { kind, condition, .. } => Op::Join { kind: *kind, condition },
            RelationNode::Apply { arguments, kind, output, .. } => Op::Apply { arguments, kind: *kind, output },
            RelationNode::Mark { arguments, condition, comparison, output, .. } => Op::Mark { arguments, condition, comparison, output },
            RelationNode::Aggregate { groups, aggregates, .. } => Op::Aggregate { groups, aggregates },
            RelationNode::Window { partition_by, order_by, expressions, .. } => Op::Window { partition_by, order_by, expressions },
            RelationNode::Sort { order_by, .. } => Op::Sort { order_by },
            RelationNode::SortLimit { order_by, offset, fetch, .. } => Op::SortLimit { order_by, offset, fetch },
            RelationNode::Limit { offset, fetch, .. } => Op::Limit { offset, fetch },
            RelationNode::Distinct { .. } => Op::Distinct,
            RelationNode::Set { operator, all, .. } => Op::Set { operator: *operator, all: *all },
            RelationNode::Unnest { expr, element, ordinality, outer, .. } => Op::Unnest { expr, element, ordinality, outer: *outer },
            RelationNode::PatchGaps { iid, valid_from, valid_to, document, from, to, .. } => Op::PatchGaps {
                iid: *iid, valid_from: *valid_from, valid_to: *valid_to, document: *document, from, to,
            },
        }
    }
}

impl PhysicalOperator<'_> {
    pub fn name(self) -> &'static str {
        match self {
            Self::Values { .. } | Self::ColumnTable { .. } => "table",
            Self::LiteralPages { .. } | Self::ArrowLiteralPages { .. } => "pages",
            Self::Scan { .. } => "scan",
            Self::Project { .. } | Self::Extend { .. } => "project",
            Self::Rename { .. } => "rename",
            Self::Let { .. } => "let",
            Self::Reference { .. } => "relation",
            Self::Filter { .. } => "select",
            Self::Limit { .. } => "top",
            Self::Distinct => "distinct",
            Self::Sort { .. } => "order-by",
            Self::SortLimit { .. } => "sort",
            Self::Join { kind, .. } => match kind {
                JoinKind::Inner => "inner-join",
                JoinKind::Cross => "cross-join",
                JoinKind::Left | JoinKind::Right => "left-join",
                JoinKind::Full => "full-join",
                JoinKind::Semi => "semi-join",
                JoinKind::Anti => "anti-join",
                JoinKind::Single => "single-join",
            },
            Self::Aggregate { .. } => "group-by",
            Self::Window { .. } => "window",
            Self::Set { operator, .. } => match operator {
                SetOperator::Union => "union-all",
                SetOperator::Intersect => "intersection",
                SetOperator::Except => "difference",
            },
            Self::Unnest { .. } => "unnest",
            Self::List { .. } => "list",
            Self::Ordinality { .. } => "map",
            Self::Mark { arguments, .. } if arguments.is_empty() => "mark-join",
            Self::Mark { .. } => "apply-mark-join",
            Self::Apply { kind, .. } => match kind {
                ApplyKind::Inner => "apply-cross-join",
                ApplyKind::Left | ApplyKind::LeftUnnest => "apply-left-join",
                ApplyKind::Semi => "apply-semi-join",
                ApplyKind::Anti => "apply-anti-join",
                ApplyKind::Exists | ApplyKind::Mark => "apply-mark-join",
                ApplyKind::Single | ApplyKind::Scalar | ApplyKind::Pull | ApplyKind::PullMany => "apply-single-join",
            },
            Self::PatchGaps { .. } => "patch-gaps",
        }
    }
}
