//! A relation operator owns its edges independently of its scalar, schema and storage payloads.
//! The planner supplies those payloads in relation.rs. Traversal only borrows the edges.

#![allow(unexpected_cfgs)]

use crate::node_walk::{ChildInputs, Rooted, push_children};
use std::sync::Arc;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only the planner can pair a schema with an operator. The walk is independent of every payload.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub struct Relation<
    Schema, Expr, Field, PageRows, OrdinalityScope, Scan, NamedExpr, JoinKind, ApplyKind,
    AggregateExpr, ColumnId, SortExpr, WindowExpr, SetOperator, PatchEndpoint, EffectDispatch, LiteralArrowPages,
> {
    pub(super) schema: Schema,
    pub(super) node: RelationNode<
        Self, Expr, Field, PageRows, OrdinalityScope, Scan, NamedExpr, JoinKind, ApplyKind,
        AggregateExpr, ColumnId, SortExpr, WindowExpr, SetOperator, PatchEndpoint, EffectDispatch, LiteralArrowPages,
    >,
}

/// An immutable lexical binding; references retain this definition and are opened within its `Let` scope.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Serialize, Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub struct MaterializedBinding<Relation> { pub name: String, pub relation: Arc<Relation> }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Serialize, Deserialize))]
#[cfg_attr(verus_keep_ghost, verifier::accept_recursive_types(Relation))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub enum RelationNode<
    Relation, Expr, Field, PageRows, OrdinalityScope, Scan, NamedExpr, JoinKind, ApplyKind,
    AggregateExpr, ColumnId, SortExpr, WindowExpr, SetOperator, PatchEndpoint, EffectDispatch, LiteralArrowPages,
> {
    Values { rows: Vec<Vec<Expr>> },
    /// Rows from an explicit sequence of input pages, including empty pages.
    LiteralPages { pages: Vec<Vec<Vec<Expr>>> },
    List { expr: Expr, element: Field, #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default = "Option::default"))] page_rows: Option<PageRows> },
    /// Materializes the selected list during opening and publishes one page, including an empty page.
    /// Statically non-list scalar payloads are not demanded; null and non-list results produce an empty page.
    ColumnTable { expr: Expr, element: Field },
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(alias = "PageOrdinality"))]
    Ordinality { input: Arc<Relation>, field: Field, #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default))] scope: OrdinalityScope },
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
    Mark { input: Arc<Relation>, dependent: Arc<Relation>, arguments: Vec<(usize, Expr)>, #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default = "Option::default"))] condition: Option<Expr>, comparison: Expr, output: Field },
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
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename(serialize = "LiteralPages"), skip_deserializing))]
    ArrowLiteralPages { pages: LiteralArrowPages },
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn projected<T>(children: ChildInputs<&Arc<T>>) -> Seq<T> {
    match children {
        ChildInputs::Leaf => Seq::empty(),
        ChildInputs::One(child) => seq![**child],
        ChildInputs::Pair(first, second) => seq![**first, **second],
    }
}

impl<C, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>
    Relation<C, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>
{
    /// Count occurrences, so sharing a subtree does not change the measure of either edge.
    spec fn weight(&self) -> nat
        decreases *self,
    {
        match self.node {
            RelationNode::Values { .. } | RelationNode::LiteralPages { .. } | RelationNode::ArrowLiteralPages { .. }
            | RelationNode::List { .. } | RelationNode::ColumnTable { .. } | RelationNode::Scan(_)
            | RelationNode::Reference { .. } => 1,
            RelationNode::Join { left, right, .. } | RelationNode::Set { left, right, .. } =>
                1 + left.weight() + right.weight(),
            RelationNode::Apply { input, dependent, .. } | RelationNode::Mark { input, dependent, .. } =>
                1 + input.weight() + dependent.weight(),
            RelationNode::Let { binding, body } => 1 + binding.relation.weight() + body.weight(),
            RelationNode::Ordinality { input, .. } | RelationNode::Project { input, .. }
            | RelationNode::Extend { input, .. } | RelationNode::Rename { input, .. }
            | RelationNode::Filter { input, .. } | RelationNode::Aggregate { input, .. }
            | RelationNode::Window { input, .. } | RelationNode::Sort { input, .. }
            | RelationNode::SortLimit { input, .. } | RelationNode::Limit { input, .. }
            | RelationNode::Distinct { input } | RelationNode::Unnest { input, .. }
            | RelationNode::PatchGaps { input, .. } | RelationNode::Effect { input, .. } => 1 + input.weight(),
        }
    }

    /// Only filters and column projections preserve a single unmerged probe source.
    pub closed spec fn probe_source(&self) -> Option<S>
        decreases *self,
    {
        match self.node {
            RelationNode::Scan(scan) => Some(scan),
            RelationNode::Filter { input, .. } | RelationNode::Project { input, .. }
            | RelationNode::Rename { input, .. } | RelationNode::Extend { input, .. } => input.probe_source(),
            _ => None,
        }
    }

    proof fn edge_decreases(&self, at: int)
        requires 0 <= at < self.node.inputs().len(),
        ensures self.node.inputs()[at].weight() < self.weight(),
    {
        match self.node {
            RelationNode::Join { .. } | RelationNode::Set { .. } | RelationNode::Apply { .. }
            | RelationNode::Mark { .. } | RelationNode::Let { .. } => {
                if at != 0 { assert(at == 1); }
            },
            _ => { assert(at == 0); },
        }
    }
}

impl<C, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L> Rooted for
    Relation<C, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>
{
    closed spec fn inputs(&self) -> Seq<Self> { self.node.inputs() }

    closed spec fn height(&self) -> nat { self.weight() }

    proof fn falls(&self) {
        assert forall|at: int| 0 <= at < self.inputs().len() implies
            (#[trigger] self.inputs()[at]).height() < self.height() by {
            self.edge_decreases(at);
        }
    }
}

impl<R, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>
    RelationNode<R, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>
{
    /// A binding is visited at its definition. A reference never reopens the binding.
    pub(crate) open spec fn inputs(&self) -> Seq<R> {
        match *self {
            Self::Values { .. } | Self::LiteralPages { .. } | Self::ArrowLiteralPages { .. }
            | Self::List { .. } | Self::ColumnTable { .. } | Self::Scan(_) | Self::Reference { .. } => Seq::empty(),
            Self::Join { left, right, .. } | Self::Set { left, right, .. } => seq![*left, *right],
            Self::Apply { input, dependent, .. } | Self::Mark { input, dependent, .. } => seq![*input, *dependent],
            Self::Let { binding, body } => seq![*binding.relation, *body],
            Self::Ordinality { input, .. } | Self::Project { input, .. } | Self::Extend { input, .. }
            | Self::Rename { input, .. } | Self::Filter { input, .. } | Self::Aggregate { input, .. }
            | Self::Window { input, .. } | Self::Sort { input, .. } | Self::SortLimit { input, .. }
            | Self::Limit { input, .. } | Self::Distinct { input } | Self::Unnest { input, .. }
            | Self::PatchGaps { input, .. } | Self::Effect { input, .. } => seq![*input],
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<R, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>
    RelationNode<R, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>
{
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Self::Values { rows } => rows@.len() == 0,
            _ => false,
        },
    ))]
    pub(crate) fn empty_values() -> Self {
        Self::Values { rows: Vec::new() }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Self::Values { rows } => rows@.len() == 1 && rows@[0]@.len() == 0,
            _ => false,
        },
    ))]
    pub(crate) fn unit_values() -> Self {
        let mut rows = Vec::new();
        rows.push(Vec::new());
        Self::Values { rows }
    }

    /// The visitor and the stack walk borrow the same edges, including repeated uses of one child.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures projected(out) == self.inputs()))]
    pub(crate) fn child_inputs(&self) -> ChildInputs<&Arc<R>> {
        match self {
            Self::Values { .. } | Self::LiteralPages { .. } | Self::ArrowLiteralPages { .. }
            | Self::List { .. } | Self::ColumnTable { .. } | Self::Scan(_) | Self::Reference { .. } => ChildInputs::Leaf,
            Self::Project { input, .. } | Self::Extend { input, .. } | Self::Rename { input, .. } | Self::Filter { input, .. }
            | Self::Aggregate { input, .. } | Self::Window { input, .. } | Self::Sort { input, .. } | Self::SortLimit { input, .. }
            | Self::Limit { input, .. } | Self::Distinct { input } | Self::Unnest { input, .. }
            | Self::Ordinality { input, .. } | Self::PatchGaps { input, .. } | Self::Effect { input, .. } => ChildInputs::One(input),
            Self::Join { left, right, .. } | Self::Set { left, right, .. } => ChildInputs::Pair(left, right),
            Self::Apply { input, dependent, .. } | Self::Mark { input, dependent, .. } => ChildInputs::Pair(input, dependent),
            Self::Let { binding, body } => ChildInputs::Pair(&binding.relation, body),
        }
    }

    /// The pushdown pass must leave the input of a patch or a hoisted effect untouched.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> ((*self) is PatchGaps || (*self) is Effect),
    ))]
    pub(crate) fn pushdown_barrier(&self) -> bool {
        matches!(self, Self::PatchGaps { .. } | Self::Effect { .. })
    }

    /// A slice observes probe order even through a stable sort whose keys can tie.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match *self {
            Self::Limit { offset, fetch, .. } | Self::SortLimit { offset, fetch, .. } =>
                offset is Some || fetch is Some,
            _ => false,
        },
    ))]
    pub(crate) fn observes_join_order(&self) -> bool {
        match self {
            Self::Limit { offset, fetch, .. } | Self::SortLimit { offset, fetch, .. } =>
                offset.is_some() || fetch.is_some(),
            Self::Values { .. } | Self::LiteralPages { .. } | Self::ArrowLiteralPages { .. }
            | Self::List { .. } | Self::ColumnTable { .. } | Self::Ordinality { .. } | Self::Scan(_)
            | Self::Project { .. } | Self::Extend { .. } | Self::Rename { .. } | Self::Let { .. }
            | Self::Reference { .. } | Self::Filter { .. } | Self::Join { .. } | Self::Apply { .. }
            | Self::Mark { .. } | Self::Aggregate { .. } | Self::Window { .. } | Self::Sort { .. }
            | Self::Distinct { .. } | Self::Set { .. } | Self::Unnest { .. } | Self::PatchGaps { .. }
            | Self::Effect { .. } => false,
        }
    }

    /// A rewrite changes a lexical body without reopening its shared definition.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        projected(out) == match *self {
            Self::Let { body, .. } => seq![*body],
            _ => self.inputs(),
        },
    ))]
    pub(crate) fn rewrite_inputs_step(&self) -> ChildInputs<&Arc<R>> {
        match self {
            Self::Let { body, .. } => ChildInputs::One(body),
            _ => self.child_inputs(),
        }
    }

    /// Install new edges without changing the operator or any of its non-edge arguments.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match (self, edges) {
            (RelationNode::Ordinality { field, scope, .. }, ChildInputs::One(input)) =>
                Some(RelationNode::Ordinality { input, field, scope }),
            (RelationNode::Project { expressions, .. }, ChildInputs::One(input)) =>
                Some(RelationNode::Project { input, expressions }),
            (RelationNode::Extend { expressions, .. }, ChildInputs::One(input)) =>
                Some(RelationNode::Extend { input, expressions }),
            (RelationNode::Rename { prefix, expressions, .. }, ChildInputs::One(input)) =>
                Some(RelationNode::Rename { input, prefix, expressions }),
            (RelationNode::Let { binding, .. }, ChildInputs::One(body)) =>
                Some(RelationNode::Let { binding, body }),
            (RelationNode::Filter { predicate, .. }, ChildInputs::One(input)) =>
                Some(RelationNode::Filter { input, predicate }),
            (RelationNode::Join { kind, condition, .. }, ChildInputs::Pair(left, right)) =>
                Some(RelationNode::Join { left, right, kind, condition }),
            (RelationNode::Apply { arguments, kind, output, .. }, ChildInputs::Pair(input, dependent)) =>
                Some(RelationNode::Apply { input, dependent, arguments, kind, output }),
            (RelationNode::Mark { arguments, condition, comparison, output, .. }, ChildInputs::Pair(input, dependent)) =>
                Some(RelationNode::Mark { input, dependent, arguments, condition, comparison, output }),
            (RelationNode::Aggregate { groups, aggregates, .. }, ChildInputs::One(input)) =>
                Some(RelationNode::Aggregate { input, groups, aggregates }),
            (RelationNode::Window { partition_by, order_by, expressions, .. }, ChildInputs::One(input)) =>
                Some(RelationNode::Window { input, partition_by, order_by, expressions }),
            (RelationNode::Sort { order_by, .. }, ChildInputs::One(input)) =>
                Some(RelationNode::Sort { input, order_by }),
            (RelationNode::SortLimit { order_by, offset, fetch, .. }, ChildInputs::One(input)) =>
                Some(RelationNode::SortLimit { input, order_by, offset, fetch }),
            (RelationNode::Limit { offset, fetch, .. }, ChildInputs::One(input)) =>
                Some(RelationNode::Limit { input, offset, fetch }),
            (RelationNode::Distinct { .. }, ChildInputs::One(input)) =>
                Some(RelationNode::Distinct { input }),
            (RelationNode::Set { operator, all, .. }, ChildInputs::Pair(left, right)) =>
                Some(RelationNode::Set { left, right, operator, all }),
            (RelationNode::Unnest { expr, element, ordinality, outer, .. }, ChildInputs::One(input)) =>
                Some(RelationNode::Unnest { input, expr, element, ordinality, outer }),
            (RelationNode::PatchGaps { iid, valid_from, valid_to, document, from, to, .. }, ChildInputs::One(input)) =>
                Some(RelationNode::PatchGaps { input, iid, valid_from, valid_to, document, from, to }),
            (RelationNode::Effect { dispatch, args, output, .. }, ChildInputs::One(input)) =>
                Some(RelationNode::Effect { input, dispatch, args, output }),
            _ => None,
        },
    ))]
    pub(crate) fn rewrite_step(self, edges: ChildInputs<Arc<R>>) -> Option<Self> {
        match (self, edges) {
            (Self::Ordinality { field, scope, .. }, ChildInputs::One(input)) =>
                Some(Self::Ordinality { input, field, scope }),
            (Self::Project { expressions, .. }, ChildInputs::One(input)) =>
                Some(Self::Project { input, expressions }),
            (Self::Extend { expressions, .. }, ChildInputs::One(input)) =>
                Some(Self::Extend { input, expressions }),
            (Self::Rename { prefix, expressions, .. }, ChildInputs::One(input)) =>
                Some(Self::Rename { input, prefix, expressions }),
            (Self::Let { binding, .. }, ChildInputs::One(body)) =>
                Some(Self::Let { binding, body }),
            (Self::Filter { predicate, .. }, ChildInputs::One(input)) =>
                Some(Self::Filter { input, predicate }),
            (Self::Join { kind, condition, .. }, ChildInputs::Pair(left, right)) =>
                Some(Self::Join { left, right, kind, condition }),
            (Self::Apply { arguments, kind, output, .. }, ChildInputs::Pair(input, dependent)) =>
                Some(Self::Apply { input, dependent, arguments, kind, output }),
            (Self::Mark { arguments, condition, comparison, output, .. }, ChildInputs::Pair(input, dependent)) =>
                Some(Self::Mark { input, dependent, arguments, condition, comparison, output }),
            (Self::Aggregate { groups, aggregates, .. }, ChildInputs::One(input)) =>
                Some(Self::Aggregate { input, groups, aggregates }),
            (Self::Window { partition_by, order_by, expressions, .. }, ChildInputs::One(input)) =>
                Some(Self::Window { input, partition_by, order_by, expressions }),
            (Self::Sort { order_by, .. }, ChildInputs::One(input)) =>
                Some(Self::Sort { input, order_by }),
            (Self::SortLimit { order_by, offset, fetch, .. }, ChildInputs::One(input)) =>
                Some(Self::SortLimit { input, order_by, offset, fetch }),
            (Self::Limit { offset, fetch, .. }, ChildInputs::One(input)) =>
                Some(Self::Limit { input, offset, fetch }),
            (Self::Distinct { .. }, ChildInputs::One(input)) =>
                Some(Self::Distinct { input }),
            (Self::Set { operator, all, .. }, ChildInputs::Pair(left, right)) =>
                Some(Self::Set { left, right, operator, all }),
            (Self::Unnest { expr, element, ordinality, outer, .. }, ChildInputs::One(input)) =>
                Some(Self::Unnest { input, expr, element, ordinality, outer }),
            (Self::PatchGaps { iid, valid_from, valid_to, document, from, to, .. }, ChildInputs::One(input)) =>
                Some(Self::PatchGaps { input, iid, valid_from, valid_to, document, from, to }),
            (Self::Effect { dispatch, args, output, .. }, ChildInputs::One(input)) =>
                Some(Self::Effect { input, dispatch, args, output }),
            _ => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        crate::node_walk::on_top(old(pending)@, final(pending)@, self.inputs()),
    ))]
    pub(crate) fn push_edges<'a>(&'a self, pending: &mut Vec<&'a R>) {
        let borrowed = match self.child_inputs() {
            ChildInputs::Leaf => ChildInputs::Leaf,
            ChildInputs::One(child) => ChildInputs::One(&**child),
            ChildInputs::Pair(first, second) => ChildInputs::Pair(&**first, &**second),
        };
        push_children(borrowed, pending);
    }
}

#[cfg(not(verus_keep_ghost))]
impl<C, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L> Rooted for
    Relation<C, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>
{}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<C, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L> crate::node_walk::Inputs for
    Relation<C, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>
{
    fn push_inputs<'a>(&'a self, pending: &mut Vec<&'a Self>) {
        self.node.push_edges(pending);
    }
}

/// The scan whose database and IID statistics apply to this probe, if it has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> relation.probe_source() is None,
    out matches Some(scan) ==> relation.probe_source() == Some(*scan),
))]
pub fn probe_scan<C, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>(
    relation: &Relation<C, E, F, P, O, S, N, J, A, G, I, K, W, U, B, D, L>,
) -> Option<&S> {
    let mut cursor = relation;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant cursor.probe_source() == relation.probe_source(),
        decreases cursor.weight(),
    ))]
    loop {
        cursor = match &cursor.node {
            RelationNode::Scan(scan) => return Some(scan),
            RelationNode::Filter { input, .. } | RelationNode::Project { input, .. }
            | RelationNode::Rename { input, .. } | RelationNode::Extend { input, .. } => &**input,
            _ => return None,
        };
    }
}
