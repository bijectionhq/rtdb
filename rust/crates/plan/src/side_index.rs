use std::{collections::BTreeMap, sync::Arc};

use rtdb_schema_vocab::index_declaration::{IndexDeclaration, KindId};
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

use crate::bound_reach::{OrderStep, child_order, literal_rows, scan_rows};
use crate::column_need::order_source;
use crate::{
    ColumnId, Expr, Field, JoinKind, MaterializedBinding, NamedExpr, Relation, RelationNode,
    SortExpr, TableBinding,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_step;

/// The shape of a side-index access claim placed on a `Scan`.
///
/// The ordinary `SortLimit` above the scan applies the final ordering, offset and fetch.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ClaimShape {
    /// Narrows the scan to a superset of candidate IIDs; the host resolves visibility and re-checks every predicate.
    Narrow,
    /// Produces a bound-ordered stream of `(iid, OrderBound)` over the exact `order_key` expression.
    Ordered {
        order_key: Expr,
        descending: bool,
        nulls_first: bool,
    },
}

/// One costed claim proposed by a plug-in's [`ClaimProvider`] and attached to a `Scan`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AccessClaim {
    pub kind: KindId,
    pub declaration_name: String,
    pub declaration_generation: u64,
    pub shape: ClaimShape,
    pub cost: u64,
    /// Opaque plug-in claim payload (for example, a bound query term).
    pub payload: Vec<u8>,
}

/// The bound plan context visible to a [`ClaimProvider`] during claim selection.
pub struct ClaimContext<'a> {
    pub table: &'a TableBinding,
    pub columns: &'a [Field],
    pub predicates: &'a [Expr],
    pub order_by: Option<&'a [SortExpr]>,
    /// A finite sort requested this order, even if a filter prevents a posting count cutoff.
    pub bounded_sort: bool,
    /// The literal offset plus fetch for an unfiltered bounded sort.
    pub top_k: Option<usize>,
    /// Whether the scan is already restricted to literal primary keys.
    pub points: bool,
    pub declarations: &'a [IndexDeclaration],
}

impl<'a> ClaimContext<'a> {
    /// Resolves a scanned column [`ColumnId`] to its stored column name in this scan.
    pub fn column_name(&self, id: ColumnId) -> Option<&'a str> {
        self.columns
            .iter()
            .find(|field| field.id == id)
            .map(|field| field.name.as_str())
    }
}

/// Passive claim provider port implemented by each side-index plug-in.
pub trait ClaimProvider: Send + Sync {
    fn kind(&self) -> KindId;
    fn propose(&self, context: &ClaimContext<'_>) -> Vec<AccessClaim>;

    /// Only a joining probe can nominate a dependent lookup.
    /// Providers with inline filters may additionally consult all the predicates in the context.
    fn propose_join(&self, context: &ClaimContext<'_>, probes: &[Expr]) -> Vec<AccessClaim> {
        self.propose(&ClaimContext { predicates: probes, ..*context })
    }
}

/// Selects at most one lowest-cost claim across all registered providers, breaking ties deterministically.
pub fn select_claim(providers: &[&dyn ClaimProvider], context: &ClaimContext<'_>) -> Option<AccessClaim> {
    select_proposals(providers, context, |provider| provider.propose(context))
}

fn select_proposals(
    providers: &[&dyn ClaimProvider], context: &ClaimContext<'_>,
    propose: impl Fn(&dyn ClaimProvider) -> Vec<AccessClaim>,
) -> Option<AccessClaim> {
    providers.iter()
        .flat_map(|provider| {
            let kind = provider.kind();
            propose(*provider).into_iter().filter(move |claim| {
                let own_claim = claim.kind == kind;
                context.declarations.iter().any(|decl| {
                    crate::access_step::declared_claim(
                        own_claim, decl.table == context.table.name.table, decl.kind == kind,
                        decl.name == claim.declaration_name, decl.generation, claim.declaration_generation,
                    )
                })
            })
        })
        .min_by(|left, right| {
            crate::access_step::claim_order(
                left.cost, right.cost, left.kind.cmp(&right.kind),
                left.declaration_name.cmp(&right.declaration_name),
                left.declaration_generation, right.declaration_generation,
            )
        })
}

/// Walks a bound plan top-down and attaches at most one costed [`AccessClaim`] to each [`crate::Scan`].
///
/// Propagates enclosing `Sort` / `SortLimit` order keys downward through `Filter`, `Project`, `Extend`,
/// and `Rename` (substituting projected column references back to their input expressions so plug-ins
/// see the underlying order-key expression over scan columns).
/// The ordinary `SortLimit` operator always applies the final offset and fetch.
pub fn attach_claims(
    relation: Arc<Relation>,
    providers: &[&dyn ClaimProvider],
    declarations: &BTreeMap<crate::QualifiedTable, Vec<IndexDeclaration>>,
) -> Result<Arc<Relation>> {
    attach_claims_where(relation, providers, declarations, &|_| true)
}

/// Applies the same planner with the scan restrictions of a captured catalog.
pub fn attach_claims_where(
    relation: Arc<Relation>,
    providers: &[&dyn ClaimProvider],
    declarations: &BTreeMap<crate::QualifiedTable, Vec<IndexDeclaration>>,
    eligible: &impl Fn(&crate::Scan) -> bool,
) -> Result<Arc<Relation>> {
    ClaimPlanner { providers, declarations, eligible, bindings: Vec::new() }
        .attach_claims_inner(&relation, ClaimRequest::default())
}

fn literal_top_k<'a>(keys: &'a [SortExpr], offset: Option<&Expr>, fetch: Option<&Expr>) -> OrderStep<&'a [SortExpr]> {
    let rows = |expr: &Expr| match expr {
        Expr::Literal(value) => rtdb_storage_encoding::numeric::integer(value),
        _ => None,
    };
    let parameter = matches!(fetch, Some(Expr::Parameter { .. }));
    let positive = crate::bound_reach::positive_fetch_step(fetch.and_then(rows));
    let count = literal_rows(offset.map(rows), positive);
    crate::bound_reach::sort_limit_step(keys, parameter, positive.is_some(), count)
}

#[derive(Clone, Copy, Default)]
struct ClaimRequest<'a> {
    order: Option<(&'a [SortExpr], Option<usize>)>,
    bounded_sort: bool,
    filter: Option<&'a Expr>,
}

fn projected_filter(filter: Option<&Expr>, expressions: &[NamedExpr]) -> Option<Expr> {
    let mut test = spatial_step::through_projection(expressions.iter().all(NamedExpr::is_positional), filter)?.clone();
    test.rewrite(&mut |expr| {
        if let Expr::Column { id, .. } = expr
            && let Some(named) = expressions.iter().find(|named| named.field.id == *id)
        {
            *expr = named.expr.clone();
        }
    });
    Some(test)
}

struct ClaimPlanner<'a, F> {
    providers: &'a [&'a dyn ClaimProvider],
    declarations: &'a BTreeMap<crate::QualifiedTable, Vec<IndexDeclaration>>,
    eligible: &'a F,
    bindings: Vec<(Arc<MaterializedBinding>, Arc<MaterializedBinding>)>,
}

impl<F: Fn(&crate::Scan) -> bool> ClaimPlanner<'_, F> {
    fn attach_claims_inner(&mut self, relation: &Arc<Relation>, request: ClaimRequest<'_>) -> Result<Arc<Relation>> {
        stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || match relation.node() {
            RelationNode::Let { binding, body } => self.plan_binding(relation, binding, body),
            RelationNode::Reference { binding } => self.plan_reference(relation, binding),
            RelationNode::Scan(scan) => {
                self.plan_scan(relation, scan, request)
            }
            RelationNode::Sort { .. } | RelationNode::SortLimit { .. } | RelationNode::Filter { .. }
            | RelationNode::Project { .. } | RelationNode::Extend { .. } | RelationNode::Rename { .. }
            | RelationNode::Values { .. } | RelationNode::LiteralPages { .. } | RelationNode::ArrowLiteralPages { .. }
            | RelationNode::List { .. } | RelationNode::ColumnTable { .. } | RelationNode::Ordinality { .. }
            | RelationNode::Join { .. } | RelationNode::Apply { .. } | RelationNode::Mark { .. } | RelationNode::Aggregate { .. }
            | RelationNode::Window { .. } | RelationNode::Limit { .. } | RelationNode::Distinct { .. }
            | RelationNode::Set { .. } | RelationNode::Unnest { .. } | RelationNode::PatchGaps { .. }
            | RelationNode::Effect { .. } => self.plan_children(relation, request),
        })
    }

    fn plan_scan(&self, relation: &Arc<Relation>, scan: &crate::Scan, request: ClaimRequest<'_>) -> Result<Arc<Relation>> {
        let declared = self.declarations.get(&scan.table.name).filter(|_| (self.eligible)(scan)).map(Vec::as_slice);
        claim_scan(relation, scan, self.providers, declared, request)
    }

    fn plan_children(&mut self, relation: &Arc<Relation>, request: ClaimRequest<'_>) -> Result<Arc<Relation>> {
        let ClaimRequest { order, bounded_sort, filter } = request;
        let translated;
        let rewritten;
        let (step, predicate) = match relation.node() {
            RelationNode::Project { expressions, .. } | RelationNode::Extend { expressions, .. }
            | RelationNode::Rename { expressions, .. } => {
                rewritten = projected_filter(filter, expressions);
                translated = order.map(|(keys, _)| translate_order(keys, expressions));
                (crate::bound_reach::projected_order_step(translated.as_deref()), rewritten.as_ref())
            }
            _ => order_request(relation),
        };
        let bounded_sort = crate::bound_reach::bounded_sort_step(&step, bounded_sort);
        let request = ClaimRequest { order: child_order(order, step), bounded_sort, filter: predicate };
        let planned = crate::with_children(relation, |child| self.attach_claims_inner(child, request))?;
        self.plan_join(planned)
    }

    fn plan_binding(
        &mut self, relation: &Arc<Relation>, binding: &Arc<MaterializedBinding>, body: &Arc<Relation>,
    ) -> Result<Arc<Relation>> {
        // The definition sees the enclosing scope. Only the body sees the new binding.
        let definition = self.attach_claims_inner(&binding.relation, ClaimRequest::default())?;
        let updated = if Arc::ptr_eq(&definition, &binding.relation) {
            Arc::clone(binding)
        } else {
            Arc::new(MaterializedBinding { name: binding.name.clone(), relation: definition })
        };
        self.bindings.push((Arc::clone(binding), Arc::clone(&updated)));
        let planned = self.attach_claims_inner(body, ClaimRequest::default());
        self.bindings.pop();
        let planned = planned?;
        if crate::bound_reach::reuse_let_step(Arc::ptr_eq(binding, &updated), Arc::ptr_eq(body, &planned)) {
            return Ok(Arc::clone(relation));
        }
        Ok(Arc::new(Relation::new(relation.schema().clone(), RelationNode::Let { binding: updated, body: planned })?))
    }

    fn plan_reference(&self, relation: &Arc<Relation>, binding: &Arc<MaterializedBinding>) -> Result<Arc<Relation>> {
        let nearest = self.bindings.iter().rev().find(|(old, _)| old.name == binding.name);
        if let Some((original, updated)) = nearest
            && crate::bound_reach::rebind_step(Arc::ptr_eq(original, updated), Arc::ptr_eq(original, binding), || original == binding)
        {
            return Ok(Arc::new(Relation::new(relation.schema().clone(), RelationNode::Reference {
                binding: Arc::clone(updated),
            })?));
        }
        Ok(Arc::clone(relation))
    }

    fn plan_join(&self, planned: Arc<Relation>) -> Result<Arc<Relation>> {
        let RelationNode::Join { left, right, kind, condition: Some(condition) } = planned.node() else {
            return Ok(planned);
        };
        let probe = |outer, inner, kind| {
            spatial_join(outer, inner, kind, condition, self.providers, self.declarations, self.eligible)
        };
        if let Some(direct) = probe(left, right, *kind)? { return Ok(direct); }
        let reversed_kind = spatial_step::reverse_kind(*kind);
        if let Some(reversed) = spatial_step::reverse_step(*kind, || probe(right, left, reversed_kind))? {
            let outputs = planned.schema().fields().iter().map(|field| NamedExpr {
                field: field.clone(), expr: field.expression(),
            }).collect();
            return Ok(Arc::new(reversed.project(outputs)?));
        }
        Ok(planned)
    }
}

type Projection<'a> = (&'a Arc<Relation>, &'a [NamedExpr]);

struct ProbeSource<'a> {
    base: &'a Relation,
    scan: &'a crate::Scan,
    projections: Vec<Projection<'a>>,
    declared: &'a [IndexDeclaration],
}

fn positional_base(mut base: &Arc<Relation>) -> Option<(&Relation, Vec<Projection<'_>>)> {
    let mut projections = Vec::new();
    while let RelationNode::Rename { input, expressions, .. } | RelationNode::Project { input, expressions } = base.node() {
        if !expressions.iter().all(NamedExpr::is_positional) { return None; }
        projections.push((base, expressions.as_slice()));
        base = input;
    }
    Some((base, projections))
}

fn probe_source<'a>(
    right: &'a Arc<Relation>, declarations: &'a BTreeMap<crate::QualifiedTable, Vec<IndexDeclaration>>,
    provider: &dyn ClaimProvider, eligible: &impl Fn(&crate::Scan) -> bool,
) -> Option<ProbeSource<'a>> {
    let (base, projections) = positional_base(right)?;
    let RelationNode::Scan(scan) = base.node() else { return None; };
    let declared = declarations.get(&scan.table.name)?;
    if !spatial_step::scan_step(scan.table.source().is_stored(), scan.access.points().is_some(), !scan.nullness.is_empty()) {
        return None;
    }
    declared.iter().find(|d| d.kind == provider.kind())?;
    if !eligible(scan) { return None; }
    Some(ProbeSource { base, scan, projections, declared })
}

// A new outer row changes the meaning of an existing depth reference.
// RowCopy retains field ids instead of column expressions.
fn can_bind_probe(source: &Relation, condition: &Expr) -> bool {
    if condition.is_volatile() { return false; }
    let mut unsupported = false;
    for expr in source.expressions().into_iter().chain([condition]) {
        expr.visit(&mut |part| unsupported |= matches!(part, Expr::Correlated { .. } | Expr::RowCopy(_)));
    }
    !unsupported
}

struct BoundProbe {
    first: usize,
    arguments: Vec<(usize, Expr)>,
    exact: Expr,
}

fn probe_column(mut id: ColumnId, projections: &[Projection<'_>]) -> ColumnId {
    for (_, layer) in projections {
        if let Some(named) = layer.iter().find(|named| named.field.id == id)
            && let Expr::Column { id: input, .. } = &named.expr
        {
            id = *input;
        }
    }
    id
}

fn bind_probe(left: &Relation, source: &ProbeSource<'_>, condition: &Expr) -> Option<BoundProbe> {
    if !can_bind_probe(source.base, condition) { return None; }
    let first = spatial_step::first_slot_step(condition.parameter_count(), source.base.parameter_count());
    let mut arguments = Vec::new();
    let mut slots = BTreeMap::new();
    for id in condition.referenced_columns() {
        if let Some(field) = left.schema().get(id) {
            let index = spatial_step::slot_step(first, arguments.len())?;
            slots.insert(id, index);
            arguments.push((index, field.expression()));
        }
    }
    let exact = bound_condition(condition, &slots, &source.projections);
    Some(BoundProbe { first, arguments, exact })
}

// Retain hash joins unless every equality key can filter this declaration's postings.
fn partition_keys<'a>(
    left: &Relation, right: &Relation, base: &'a Relation, condition: &Expr, terms: &[Expr], first: usize,
) -> Option<Vec<&'a String>> {
    let mut keys = Vec::new();
    for (original, term) in crate::conjuncts(condition.clone()).iter().zip(terms) {
        if crate::key_side_of(original, left.schema(), right.schema()).is_none() { continue; }
        let id = partition_column(term, first)?;
        keys.push(&base.schema().get(id)?.name);
    }
    Some(keys)
}

fn spatial_claim(
    provider: &dyn ClaimProvider, source: &ProbeSource<'_>, probe: &BoundProbe,
    left: &Relation, right: &Relation, condition: &Expr,
) -> Option<AccessClaim> {
    let terms = crate::conjuncts(probe.exact.clone());
    let probes = terms.iter().cloned().filter_map(|term| spatial_probe(term, probe.first)).collect::<Vec<_>>();
    if probes.is_empty() { return None; }
    let keys = partition_keys(left, right, source.base, condition, &terms, probe.first)?;
    let scan = source.scan;
    let mut predicates = scan.predicates.clone();
    predicates.extend(terms);
    let context = ClaimContext {
        table: &scan.table, columns: &scan.columns, predicates: &predicates, order_by: None,
        bounded_sort: false, top_k: None, points: false, declarations: source.declared,
    };
    let claim = propose_spatial(provider, &context, &probes, &keys)?;
    spatial_step::cost_step(scan.access.claim().map(|existing| existing.cost), claim.cost).then_some(claim)
}

/// A dependent scan must be nominated by the joining conjunct itself.
/// An independent claim on the right would repeat the same lookup for every left row.
fn spatial_join(
    left: &Arc<Relation>, right: &Arc<Relation>, kind: JoinKind, condition: &Expr,
    providers: &[&dyn ClaimProvider], declarations: &BTreeMap<crate::QualifiedTable, Vec<IndexDeclaration>>,
    eligible: &impl Fn(&crate::Scan) -> bool,
) -> Result<Option<Arc<Relation>>> {
    let Some(kind) = spatial_step::join_step(kind) else { return Ok(None); };
    let Some((provider, source)) = spatial_source(right, providers, declarations, eligible) else { return Ok(None); };
    let Some((probe, claim)) = bound_claim(provider, &source, left, right, condition) else { return Ok(None); };
    build_spatial_apply(left, right, kind, source, probe, claim).map(Some)
}

fn fixed_operand(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(_) | Expr::Parameter { .. })
}

/// A fixed constructor must depend on this outer row, even when some operands are SQL parameters.
fn captured_region(expr: &Expr, first: usize) -> bool {
    let captured = |expr: &Expr| match expr {
        Expr::Parameter { index, .. } => spatial_step::captured_slot(*index, first),
        _ => false,
    };
    let Expr::Call { dispatch, args, .. } = expr else { return captured(expr); };
    spatial_step::region_step(dispatch.scalar_id(), args.len(), args.iter().all(fixed_operand), args.iter().any(captured))
}

fn probe_call(term: &mut Expr) -> Option<(&mut Expr, bool)> {
    use spatial_step::DistanceSide;
    match term {
        Expr::Binary { op, left, right } => {
            let side = spatial_step::distance_step(*op, fixed_operand(left), fixed_operand(right))?;
            let call = match side { DistanceSide::Left => left, DistanceSide::Right => right };
            Some((call.as_mut(), true))
        }
        call @ Expr::Call { .. } => Some((call, false)),
        _ => None,
    }
}

/// SPATIAL_MATCH names the indexed value first, so reverse only its candidate test.
fn orient_match(a: &mut Expr, b: &mut Expr, tail: &mut [Expr]) -> Option<()> {
    use rtdb_storage_encoding::value::Value;
    let (op, rest) = tail.split_first_mut()?;
    normalize_distance(b, op);
    let Expr::Literal(Value::Utf8(name)) = op else { return None; };
    let inverse = spatial_step::inverse_step(name, rest.len(), fixed_tail(rest))?;
    if matches!(b, Expr::Column { .. }) {
        *name = inverse.to_owned();
        std::mem::swap(a, b);
    }
    Some(())
}

fn spatial_probe(mut term: Expr, first: usize) -> Option<Expr> {
    let region = probe_region(&mut term)?;
    captured_region(region, first).then_some(term)
}

fn claim_scan(
    relation: &Arc<Relation>, scan: &crate::Scan, providers: &[&dyn ClaimProvider], declarations: Option<&[IndexDeclaration]>,
    request: ClaimRequest<'_>,
) -> Result<Arc<Relation>> {
    let ClaimRequest { order, bounded_sort, filter } = request;
    let predicates = scan_predicates(&scan.predicates, filter);
    let points = scan.access.points().is_some();
    let context = ClaimContext {
        table: &scan.table,
        columns: &scan.columns,
        predicates,
        order_by: order.map(|(keys, _)| keys),
        bounded_sort: spatial_step::scan_bound(bounded_sort, points),
        top_k: scan_rows(predicates.len(), points, order.and_then(|(_, count)| count)),
        points,
        declarations: declarations.unwrap_or_default(),
    };
    let next_claim = if context.declarations.is_empty() { None } else { select_claim(providers, &context) };
    update_claim(relation, scan, next_claim)
}

fn update_claim(relation: &Arc<Relation>, scan: &crate::Scan, next_claim: Option<AccessClaim>) -> Result<Arc<Relation>> {
    if scan.access.claim() == next_claim.as_ref() {
        return Ok(Arc::clone(relation));
    }
    let mut updated = scan.clone();
    updated.access.set_claim(next_claim);
    Ok(Arc::new(Relation::new(relation.schema().clone(), RelationNode::Scan(updated))?))
}

fn translate_order(order_by: &[SortExpr], expressions: &[NamedExpr]) -> Vec<SortExpr> {
    order_by
        .iter()
        .map(|sort| SortExpr {
            expr: substitute_named(&sort.expr, expressions),
            descending: sort.descending,
            nulls_first: sort.nulls_first,
        })
        .collect()
}

fn substitute_named(expr: &Expr, expressions: &[NamedExpr]) -> Expr {
    match expr {
        Expr::Column { id, .. } => {
            let source = rtdb_storage_encoding::walks::find(expressions.iter(), |named| order_source(id.0, named.field.id.0, &named.expr));
            crate::bound_reach::substitution_step(source, expr).clone()
        }
        Expr::Unary { op, expr } => Expr::unary(*op, substitute_named(expr, expressions)),
        Expr::Binary { op, left, right } => Expr::binary(
            *op, substitute_named(left, expressions), substitute_named(right, expressions),
        ),
        _ => substitute_container(expr, expressions),
    }
}

fn substitute_container(expr: &Expr, expressions: &[NamedExpr]) -> Expr {
    match expr {
        Expr::Call { dispatch, args, return_type } => Expr::Call {
            dispatch: dispatch.clone(),
            args: args.iter().map(|arg| substitute_named(arg, expressions)).collect(),
            return_type: return_type.clone(),
        },
        Expr::Cast { expr, plan } => Expr::Cast {
            expr: Box::new(substitute_named(expr, expressions)),
            plan: plan.clone(),
        },
        Expr::List(items) => Expr::List(
            items.iter().map(|item| substitute_named(item, expressions)).collect(),
        ),
        _ => expr.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::{
        id::TableRef,
        logical::{LogicalType, ScalarType},
        ordered::StructFields,
        value::Value,
    };
    use crate::{ApplyKind, BinaryOp, QualifiedTable, ScalarId, Scan, ScanAccess, TemporalFilter};

    #[test]
    fn order_translation_uses_the_first_identity_once_and_preserves_both_flags() {
        let field = |id| Field {
            id: ColumnId(id),
            name: "same".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        };
        let outputs = [
            NamedExpr { field: field(1), expr: Expr::Literal(Value::I64(10)) },
            NamedExpr { field: field(2), expr: field(1).expression() },
            NamedExpr { field: field(2), expr: Expr::Literal(Value::I64(20)) },
        ];
        let key = |id, descending, nulls_first| SortExpr {
            expr: field(id).expression(), descending, nulls_first,
        };
        let order = [key(2, false, true), key(3, true, false)];
        assert_eq!(translate_order(&order, &outputs), vec![key(1, false, true), key(3, true, false)]);
        let nested = |id| Expr::List(vec![
            Expr::unary(crate::UnaryOp::Not, Expr::binary(
                crate::BinaryOp::Eq, field(id).expression(), field(3).expression(),
            )),
            Expr::Coalesce(vec![field(2).expression(), field(1).expression()]),
        ]);
        assert_eq!(substitute_named(&nested(2), &outputs), nested(1));
    }

    struct StaticProvider {
        kind: KindId,
        claim: Option<AccessClaim>,
    }

    impl ClaimProvider for StaticProvider {
        fn kind(&self) -> KindId { self.kind.clone() }
        fn propose(&self, _: &ClaimContext<'_>) -> Vec<AccessClaim> {
            self.claim.clone().into_iter().collect()
        }
    }

    struct OrderAwareProvider;

    impl ClaimProvider for OrderAwareProvider {
        fn kind(&self) -> KindId { KindId::literal("search") }

        fn propose(&self, context: &ClaimContext<'_>) -> Vec<AccessClaim> {
            let Some([first, ..]) = context.order_by else {
                return Vec::new();
            };
            let Expr::Call { dispatch, args, .. } = &first.expr else {
                return Vec::new();
            };
            if dispatch.scalar_id() != crate::ScalarId::SearchScore {
                return Vec::new();
            }
            let Some(Expr::Column { id, .. }) = args.first() else {
                return Vec::new();
            };
            if context.column_name(*id) != Some("body") {
                return Vec::new();
            }
            vec![AccessClaim {
                kind: KindId::literal("search"),
                declaration_name: "docs_body".into(),
                declaration_generation: 1,
                shape: ClaimShape::Ordered {
                    order_key: first.expr.clone(),
                    descending: first.descending,
                    nulls_first: first.nulls_first,
                },
                cost: 10,
                payload: vec![context.top_k.unwrap_or(0) as u8, u8::from(context.bounded_sort)],
            }]
        }
    }

    #[test]
    fn select_claim_chooses_the_lowest_cost_deterministically() {
        let table = TableBinding::new(
            QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "docs") },
            None,
            StructFields::new(),
        );
        let cheap = AccessClaim {
            kind: KindId::literal("search"),
            declaration_name: "docs_body".into(),
            declaration_generation: 3,
            shape: ClaimShape::Narrow,
            cost: 10,
            payload: vec![1],
        };
        let pricey = AccessClaim {
            kind: KindId::literal("ordered"),
            declaration_name: "docs_a".into(),
            declaration_generation: 1,
            shape: ClaimShape::Narrow,
            cost: 50,
            payload: vec![2],
        };
        let a = StaticProvider { kind: KindId::literal("ordered"), claim: Some(pricey) };
        let b = StaticProvider { kind: KindId::literal("search"), claim: Some(cheap.clone()) };
        let declarations = [&cheap, a.claim.as_ref().unwrap()].map(|claim| IndexDeclaration {
            table: table.name.table.clone(),
            name: claim.declaration_name.clone(),
            kind: claim.kind.clone(),
            columns: vec!["body".into()],
            partition_columns: vec![],
            generation: claim.declaration_generation,
            spec: vec![],
        });
        let context = ClaimContext {
            table: &table,
            columns: &[],
            predicates: &[],
            order_by: None,
            bounded_sort: false, top_k: None, points: false,
            declarations: &declarations,
        };
        assert_eq!(select_claim(&[&a, &b], &context), Some(cheap.clone()));
        let tie = StaticProvider {
            kind: a.kind(), claim: Some(AccessClaim { cost: cheap.cost, ..a.claim.clone().unwrap() }),
        };
        assert_eq!(select_claim(&[&b, &tie], &context), tie.claim);
        assert_eq!(select_claim(&[&tie, &b], &context), tie.claim);
        let mut restricted = crate::ScanAccess::from_points(Some(Default::default()));
        assert_eq!(crate::ScanPath::planned(&restricted), crate::ScanPath::Points);
        restricted.set_claim(select_claim(&[&a, &b], &context));
        assert_eq!(crate::ScanPath::planned(&restricted), crate::ScanPath::Claimed);
        let mut unrelated = declarations[0].clone();
        unrelated.table = TableRef::new("other", "docs");
        let mut renamed = declarations[0].clone();
        renamed.name = "docs_title".into();
        let mut different_kind = declarations[0].clone();
        different_kind.kind = a.kind();
        let mismatches = [unrelated, renamed, different_kind];
        assert_eq!(select_claim(&[&b], &ClaimContext { declarations: &mismatches, ..context }), None);
        let foreign = StaticProvider { kind: a.kind(), claim: Some(cheap.clone()) };
        let stale = StaticProvider {
            kind: b.kind(), claim: Some(AccessClaim { declaration_generation: 2, ..cheap }),
        };
        assert_eq!(select_claim(&[&foreign, &stale, &a], &context), a.claim);
    }

    #[test]
    fn planned_point_lookups_expose_points_flag_to_claim_providers() {
        struct YieldOnPoints(AccessClaim);
        impl ClaimProvider for YieldOnPoints {
            fn kind(&self) -> KindId { self.0.kind.clone() }
            fn propose(&self, context: &ClaimContext<'_>) -> Vec<AccessClaim> {
                if context.points { Vec::new() } else { vec![self.0.clone()] }
            }
        }
        let table = QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "places") };
        let spatial = KindId::literal("spatial");
        let declaration = IndexDeclaration {
            table: table.table.clone(), name: "geo".into(), kind: spatial.clone(),
            columns: vec!["shape".into()], partition_columns: vec![], generation: 1, spec: vec![],
        };
        let provider = YieldOnPoints(AccessClaim {
            kind: spatial, declaration_name: declaration.name.clone(), declaration_generation: 1,
            shape: ClaimShape::Narrow, cost: 25, payload: vec![],
        });
        let declarations = BTreeMap::from([(table.clone(), vec![declaration])]);
        let mut scan = Scan {
            table: TableBinding::new(table, None, StructFields::new()), columns: vec![],
            valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
            clamp_valid_time: false, access: ScanAccess::default(), predicates: vec![],
            nullness: Default::default(), includes_expired: false,
        };
        for expected in [crate::ScanPath::Claimed, crate::ScanPath::Points] {
            let attached = attach_claims(Arc::new(Relation::scan(scan.clone()).unwrap()), &[&provider], &declarations).unwrap();
            let RelationNode::Scan(planned) = attached.node() else { panic!() };
            assert_eq!(crate::ScanPath::planned(&planned.access), expected);
            scan.access.restrict([rtdb_storage_encoding::id::Iid([1; 16])].into());
        }
    }

    #[test]
    fn parameterized_distance_order_has_a_fetch_without_a_posting_count() {
        struct Distance;
        impl ClaimProvider for Distance {
            fn kind(&self) -> KindId { KindId::literal("spatial") }

            fn propose(&self, context: &ClaimContext<'_>) -> Vec<AccessClaim> {
                let [key] = context.order_by.unwrap() else { panic!() };
                let Expr::Call { dispatch, args, .. } = &key.expr else { panic!() };
                assert_eq!(dispatch.scalar_id(), ScalarId::StDistance);
                assert!(matches!(args.as_slice(), [Expr::Column { .. }, Expr::Parameter { index: 0, .. }]));
                assert!(context.bounded_sort);
                assert_eq!(context.top_k, None);
                vec![AccessClaim {
                    kind: self.kind(), declaration_name: "geo".into(), declaration_generation: 1,
                    shape: ClaimShape::Ordered { order_key: key.expr.clone(), descending: false, nulls_first: false },
                    cost: 15, payload: vec![],
                }]
            }
        }

        let table = QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "places") };
        let declaration = IndexDeclaration {
            table: table.table.clone(), name: "geo".into(), kind: Distance.kind(),
            columns: vec!["shape".into()], partition_columns: vec![], generation: 1, spec: vec![],
        };
        let shape = Field {
            id: ColumnId(1), name: "shape".into(), data_type: LogicalType::Scalar(ScalarType::Binary),
            qualifier: None, qualified_only: false, unnamed: false,
        };
        let input = Arc::new(Relation::scan(Scan {
            table: TableBinding::new(table.clone(), None, StructFields::from([("shape".into(), shape.data_type.clone())])),
            columns: vec![shape.clone()], valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
            clamp_valid_time: false, access: ScanAccess::default(), predicates: vec![],
            nullness: Default::default(), includes_expired: false,
        }).unwrap());
        let target = Expr::Parameter { index: 0, data_type: shape.data_type.clone() };
        let expr = Expr::call(ScalarId::StDistance, vec![shape.expression(), target]).unwrap();
        let sorted = Arc::new(Relation::new(input.schema().clone(), RelationNode::SortLimit {
            input, order_by: vec![SortExpr { expr, descending: false, nulls_first: false }],
            offset: None, fetch: Some(Expr::Parameter { index: 1, data_type: LogicalType::Scalar(ScalarType::I64) }),
        }).unwrap());
        let attached = attach_claims(sorted, &[&Distance], &BTreeMap::from([(table, vec![declaration])])).unwrap();
        let RelationNode::SortLimit { input, .. } = attached.node() else { panic!() };
        let RelationNode::Scan(scan) = input.node() else { panic!() };
        assert!(matches!(scan.access.claim().map(|claim| &claim.shape), Some(ClaimShape::Ordered { .. })));
    }

    #[test]
    fn spatial_probes_require_a_row_dependent_target_and_a_bounded_operation() {
        let parameter = |index, ty| Expr::Parameter { index, data_type: LogicalType::Scalar(ty) };
        let column = Expr::Column { id: ColumnId(8), data_type: LogicalType::Scalar(ScalarType::Binary) };
        let shape = parameter(1, ScalarType::Binary);
        let text = parameter(1, ScalarType::Utf8);
        let x = parameter(1, ScalarType::F64);
        let y = parameter(0, ScalarType::F64);
        let zero = Expr::Literal(Value::I64(0));
        let point = |x, y| Expr::call(ScalarId::StMakePoint, vec![x, y]).unwrap();
        let intersects = |target| Expr::call(ScalarId::StIntersects, vec![target, column.clone()]).unwrap();
        for target in [
            shape.clone(), point(x.clone(), y.clone()),
            Expr::call(ScalarId::StGeomFromText, vec![text.clone()]).unwrap(),
            Expr::call(ScalarId::StGeomFromGeoJson, vec![text.clone()]).unwrap(),
            Expr::call(ScalarId::StGeomFromWkb, vec![shape.clone()]).unwrap(),
            Expr::call(ScalarId::StMakeEnvelope, vec![zero.clone(), y.clone(), x.clone(), parameter(2, ScalarType::F64)]).unwrap(),
        ] {
            let on = intersects(target.clone());
            assert_eq!(spatial_probe(on.clone(), 1), Some(on));
            for scalar in [ScalarId::StDistance, ScalarId::SpatialDistance] {
                let d = Expr::call(scalar, vec![column.clone(), target.clone()]).unwrap();
                for (op, a, b) in [
                    (BinaryOp::Lt, &d, &y), (BinaryOp::LtEq, &d, &zero),
                    (BinaryOp::Gt, &y, &d), (BinaryOp::GtEq, &zero, &d),
                ] {
                    let on = Expr::binary(op, a.clone(), b.clone());
                    assert_eq!(spatial_probe(on.clone(), 1), Some(on));
                    assert!(spatial_probe(Expr::binary(op, b.clone(), a.clone()), 1).is_none());
                }
            }
            let metric = Expr::call(ScalarId::SpatialDistance, vec![
                column.clone(), target, Expr::Literal(Value::Utf8("wgs84_geometry_m".into())),
            ]).unwrap();
            assert!(spatial_probe(Expr::binary(BinaryOp::LtEq, metric, zero.clone()), 1).is_none());
        }
        let varying = Expr::Column { id: ColumnId(9), data_type: LogicalType::Scalar(ScalarType::F64) };
        for probe in [point(y, zero), point(x, varying), parameter(0, ScalarType::Binary)] {
            assert!(spatial_probe(intersects(probe), 1).is_none());
        }
        let literal = |name: &str| Expr::Literal(Value::Utf8(name.into()));
        for (a, b, expected) in [(&column, &shape, "contains"), (&shape, &column, "within")] {
            let call = |op| Expr::call(ScalarId::SpatialMatch, vec![a.clone(), b.clone(), op]).unwrap();
            for op in [literal("disjoint"), literal("all"), literal("nearest"), literal("within_distance"), text.clone()] {
                assert!(spatial_probe(call(op), 1).is_none());
            }
            let candidate = spatial_probe(call(literal("contains")), 1).unwrap();
            let Expr::Call { args, .. } = candidate else { panic!() };
            assert_eq!(args, [column.clone(), shape.clone(), literal(expected)]);
        }
    }

    #[test]
    fn spatial_apply_needs_a_join_probe_and_preserves_the_sql_parameter_scope() {
        use crate::Schema;

        let field = |id| Field {
            id: ColumnId(id), name: "shape".into(), data_type: LogicalType::Scalar(ScalarType::Binary).maybe(),
            qualifier: None, qualified_only: false, unnamed: false,
        };
        let (outer, stored, alias) = (field(1), field(2), field(3));
        let table = QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "places") };
        let declaration = IndexDeclaration {
            table: table.table.clone(), name: "geo".into(), kind: KindId::literal("spatial"),
            columns: vec!["shape".into()], partition_columns: vec![], generation: 1, spec: vec![],
        };
        let provider = StaticProvider {
            kind: declaration.kind.clone(),
            claim: Some(AccessClaim {
                kind: declaration.kind.clone(), declaration_name: declaration.name.clone(), declaration_generation: 1,
                shape: ClaimShape::Narrow, cost: 25, payload: vec![],
            }),
        };
        let declarations = BTreeMap::from([(table.clone(), vec![declaration])]);
        let left = Arc::new(Relation::empty(Schema::new(vec![outer.clone()]).unwrap()));
        let scan = Arc::new(Relation::scan(Scan {
            table: TableBinding::new(table, None, StructFields::from([("shape".into(), stored.data_type.clone())])),
            columns: vec![stored.clone()], valid_time: TemporalFilter::All, system_time: TemporalFilter::All,
            clamp_valid_time: false, access: ScanAccess::default(), predicates: vec![],
            nullness: Default::default(), includes_expired: false,
        }).unwrap());
        let right = Arc::new(scan.project(vec![NamedExpr { field: alias.clone(), expr: stored.expression() }]).unwrap());
        let join = |kind, condition| Arc::new(Relation::join(Arc::clone(&left), Arc::clone(&right), kind, Some(condition)).unwrap());
        let on = Expr::call(ScalarId::StIntersects, vec![outer.expression(), alias.expression()]).unwrap();
        for (kind, expected_apply) in [
            (JoinKind::Inner, Some(ApplyKind::Inner)),
            (JoinKind::Right, Some(ApplyKind::Left)),
            (JoinKind::Left, None),
            (JoinKind::Full, None),
        ] {
            let reversed = Arc::new(Relation::join(Arc::clone(&right), Arc::clone(&left), kind, Some(on.clone())).unwrap());
            let plan = attach_claims(Arc::clone(&reversed), &[&provider], &declarations).unwrap();
            assert_eq!(plan.schema(), reversed.schema());
            let Some(expected_apply) = expected_apply else {
                assert!(matches!(plan.node(), RelationNode::Join { .. }));
                continue;
            };
            let RelationNode::Project { input, expressions } = plan.node() else { panic!() };
            assert_eq!(expressions.iter().map(|named| named.expr.clone()).collect::<Vec<_>>(),
                       reversed.schema().fields().iter().map(Field::expression).collect::<Vec<_>>());
            let RelationNode::Apply { input, dependent, kind: actual, .. } = input.node() else { panic!() };
            assert_eq!(*actual, expected_apply);
            assert!(Arc::ptr_eq(input, &left));
            assert_eq!(dependent.schema(), right.schema());
        }
        // Non-nullable left & right fields with distinct qualifiers keep exact nullability and qualifiers on RIGHT JOIN reversal.
        let strict_left = Field {
            id: ColumnId(10), name: "shape".into(), data_type: LogicalType::Scalar(ScalarType::Binary),
            qualifier: Some(crate::ColumnQualifier::Alias("b".into())), qualified_only: false, unnamed: false,
        };
        let strict_right = Field {
            id: ColumnId(11), name: "shape".into(), data_type: LogicalType::Scalar(ScalarType::Binary),
            qualifier: Some(crate::ColumnQualifier::Alias("a".into())), qualified_only: false, unnamed: false,
        };
        let strict_scan = Arc::new(Relation::scan(Scan {
            table: TableBinding::new(
                QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "places") },
                None,
                StructFields::from([("shape".into(), strict_left.data_type.clone())]),
            ),
            columns: vec![strict_left.clone()], valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
            clamp_valid_time: false, access: ScanAccess::default(), predicates: vec![],
            nullness: Default::default(), includes_expired: false,
        }).unwrap());
        let strict_outer = Arc::new(Relation::empty(Schema::new(vec![strict_right.clone()]).unwrap()));
        let strict_on = Expr::binary(
            BinaryOp::LtEq,
            Expr::call(ScalarId::SpatialDistance, vec![strict_left.expression(), strict_right.expression()]).unwrap(),
            Expr::Literal(Value::I64(100)),
        );
        let strict_right_join = Arc::new(Relation::join(
            Arc::clone(&strict_scan), Arc::clone(&strict_outer), JoinKind::Right, Some(strict_on),
        ).unwrap());
        let strict_plan = attach_claims(Arc::clone(&strict_right_join), &[&provider], &declarations).unwrap();
        assert_eq!(strict_plan.schema(), strict_right_join.schema());
        assert_eq!(strict_plan.schema().fields()[0].qualifier.as_ref().map(crate::ColumnQualifier::alias), Some("b"));
        assert_eq!(strict_plan.schema().fields()[0].data_type, strict_left.data_type.clone().maybe());
        assert_eq!(strict_plan.schema().fields()[1].qualifier.as_ref().map(crate::ColumnQualifier::alias), Some("a"));
        assert_eq!(strict_plan.schema().fields()[1].data_type, strict_right.data_type);
        let RelationNode::Project { input: strict_apply, .. } = strict_plan.node() else { panic!() };
        assert!(matches!(strict_apply.node(), RelationNode::Apply { kind: ApplyKind::Left, .. }));
        let cheap = StaticProvider {
            kind: KindId::literal("ordered"),
            claim: Some(AccessClaim {
                kind: KindId::literal("ordered"), declaration_name: "cheap".into(), cost: 5,
                ..provider.claim.clone().unwrap()
            }),
        };
        let mut both = declarations.clone();
        let declared = both.values_mut().next().unwrap();
        declared.push(IndexDeclaration { kind: cheap.kind(), name: "cheap".into(), ..declared[0].clone() });
        let plan = attach_claims(join(JoinKind::Inner, on), &[&provider, &cheap], &both).unwrap();
        let RelationNode::Join { right, .. } = plan.node() else { panic!() };
        let RelationNode::Project { input, .. } = right.node() else { panic!() };
        let RelationNode::Scan(stored_scan) = input.node() else { panic!() };
        assert_eq!(stored_scan.access.claim(), cheap.claim.as_ref());

        for (kind, expected) in [(JoinKind::Inner, ApplyKind::Inner), (JoinKind::Left, ApplyKind::Left)] {
            for scalar in [ScalarId::StIntersects, ScalarId::StDWithin] {
                let mut args = vec![outer.expression(), alias.expression()];
                let distance = scalar == ScalarId::StDWithin;
                if distance { args.push(Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::F64) }); }
                let on = Expr::call(scalar, args).unwrap();
                let original = join(kind, on.clone());
                let planned = attach_claims(Arc::clone(&original), &[&provider], &declarations).unwrap();
                assert_eq!(planned.schema(), original.schema());
                assert_eq!(planned.parameter_indices(), original.parameter_indices());
                let RelationNode::Apply { arguments, kind, dependent, .. } = planned.node() else { panic!() };
                assert_eq!(*kind, expected);
                let slot = usize::from(distance);
                assert_eq!(arguments, &vec![(slot, outer.expression())]);
                let RelationNode::Project { input, .. } = dependent.node() else { panic!() };
                let RelationNode::Scan(scan) = input.node() else { panic!() };
                assert_eq!(scan.access.claim(), provider.claim.as_ref());
                assert!(matches!(scan.valid_time, TemporalFilter::All) && matches!(scan.system_time, TemporalFilter::All));
                let [Expr::Call { args, .. }] = scan.predicates.as_slice() else { panic!() };
                assert_eq!(args[0], Expr::Parameter { index: slot, data_type: outer.data_type.clone() });
                assert_eq!(args[1], stored.expression());

                let equality = Expr::binary(BinaryOp::Eq, outer.expression(), alias.expression());
                for condition in [Expr::binary(BinaryOp::And, on.clone(), equality),
                                  Expr::binary(BinaryOp::Or, on.clone(), Expr::Literal(Value::Bool(true)))] {
                    let plan = attach_claims(join(JoinKind::Inner, condition), &[&provider], &declarations).unwrap();
                    assert!(matches!(plan.node(), RelationNode::Join { .. }));
                }
                let without_provider = attach_claims(original, &[], &declarations).unwrap();
                assert!(matches!(without_provider.node(), RelationNode::Join { .. }));
            }
        }
    }

    #[test]
    fn materialized_claims_rebind_shared_references_including_shadowing_definitions() {
        use crate::{ExplainPlan, PhysicalNode, SetOperator};
        let table = QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "places") };
        let shape = Field {
            id: ColumnId(1), name: "shape".into(), data_type: LogicalType::Scalar(ScalarType::Binary),
            qualifier: None, qualified_only: false, unnamed: false,
        };
        let scan = Arc::new(Relation::scan(Scan {
            table: TableBinding::new(table.clone(), None, StructFields::from([("shape".into(), shape.data_type.clone())])),
            columns: vec![shape.clone()], valid_time: TemporalFilter::Default, system_time: TemporalFilter::Default,
            clamp_valid_time: false, access: ScanAccess::default(), predicates: vec![],
            nullness: Default::default(), includes_expired: false,
        }).unwrap());
        let schema = scan.schema().clone();
        let binding = |relation| Arc::new(MaterializedBinding { name: "c".into(), relation });
        let node = |node| Arc::new(Relation::new(schema.clone(), node).unwrap());
        let reference = |binding| node(RelationNode::Reference { binding });
        let outer = binding(scan);
        let inner = binding(reference(Arc::clone(&outer)));
        let body = node(RelationNode::Set {
            left: reference(Arc::clone(&inner)), right: reference(Arc::new((*inner).clone())),
            operator: SetOperator::Union, all: true,
        });
        let root = node(RelationNode::Let {
            binding: Arc::clone(&outer), body: node(RelationNode::Let { binding: inner, body }),
        });
        let geo = KindId::literal("spatial");
        let declarations = BTreeMap::from([(table.clone(), vec![IndexDeclaration {
            table: table.table, name: "geo".into(), kind: geo.clone(), columns: vec!["shape".into()],
            partition_columns: vec![], generation: 1, spec: vec![],
        }])]);
        let provider = StaticProvider { kind: geo.clone(), claim: Some(AccessClaim {
            kind: geo, declaration_name: "geo".into(), declaration_generation: 1,
            shape: ClaimShape::Narrow, cost: 25, payload: vec![],
        }) };
        let unchanged = attach_claims_where(root.clone(), &[&provider], &declarations, &|_| false).unwrap();
        assert!(Arc::ptr_eq(&root, &unchanged));
        let claimed = attach_claims(root.clone(), &[&provider], &declarations).unwrap();
        let RelationNode::Let { binding: updated, body } = claimed.node() else { panic!() };
        assert!(!Arc::ptr_eq(&outer, updated));
        let RelationNode::Scan(scan) = updated.relation.node() else { panic!() };
        assert_eq!(scan.access.claim(), provider.claim.as_ref());
        let RelationNode::Let { binding: nested, body } = body.node() else { panic!() };
        let RelationNode::Reference { binding: source } = nested.relation.node() else { panic!() };
        assert!(Arc::ptr_eq(source, updated));
        for child in body.children() {
            let RelationNode::Reference { binding: used } = child.node() else { panic!() };
            assert!(Arc::ptr_eq(used, nested));
        }
        let report = ExplainPlan::with_access(
            &PhysicalNode::lower(root), &PhysicalNode::lower(claimed), &rtdb_budget::memory::MemoryBudget::new(32 << 20),
        ).unwrap();
        assert!(report.rows().iter().any(|row| matches!(&row[2], Value::Struct(fields)
            if matches!(fields.get("access-path"), Some(Value::Utf8(path)) if path == "side-index"))));
    }

    #[test]
    fn attach_claims_propagates_sort_limit_order_through_project_to_scan() {
        let body_field = Field {
            id: ColumnId(0),
            name: "body".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::Utf8),
        };
        let score_field = Field {
            id: ColumnId(1),
            name: "score".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::F64).maybe(),
        };
        let scan = Scan {
            table: TableBinding::new(
                QualifiedTable { database: "xtdb".into(), table: TableRef::new("public", "docs") },
                None,
                StructFields::from([("body".into(), LogicalType::Scalar(ScalarType::Utf8))]),
            ),
            columns: vec![body_field.clone()],
            valid_time: TemporalFilter::Default,
            system_time: TemporalFilter::Default,
            clamp_valid_time: false,
            access: ScanAccess::default(),
            predicates: Vec::new(),
            nullness: Default::default(),
            includes_expired: false,
        };
        let scan_rel = Arc::new(Relation::scan(scan).unwrap());
        let score_expr = Expr::call(
            crate::ScalarId::SearchScore,
            vec![body_field.expression(), Expr::Literal(Value::Utf8("rust".into()))],
        )
        .unwrap();
        let projected = Arc::new(
            scan_rel
                .project(vec![
                    NamedExpr { field: body_field.clone(), expr: body_field.expression() },
                    NamedExpr { field: score_field.clone(), expr: score_expr },
                ])
                .unwrap(),
        );
        let top_k = Arc::new(
            Relation::new(
                projected.schema().clone(),
                RelationNode::SortLimit {
                    input: projected,
                    order_by: vec![SortExpr {
                        expr: score_field.expression(),
                        descending: true,
                        nulls_first: false,
                    }],
                    offset: Some(Expr::Literal(Value::I64(7))),
                    fetch: Some(Expr::Literal(Value::I64(10))),
                },
            )
            .unwrap(),
        );
        let declaration = IndexDeclaration {
            table: TableRef::new("public", "docs"),
            name: "docs_body".into(),
            kind: KindId::literal("search"),
            columns: vec!["body".into()],
            partition_columns: vec![],
            generation: 1,
            spec: vec![1],
        };
        let provider = OrderAwareProvider;
        let mut table = QualifiedTable { database: "other".into(), table: declaration.table.clone() };
        let foreign = BTreeMap::from([(table.clone(), vec![declaration.clone()])]);
        let untouched = attach_claims(Arc::clone(&top_k), &[&provider], &foreign).unwrap();
        assert!(Arc::ptr_eq(&untouched, &top_k));
        table.database = "xtdb".into();
        let declarations = BTreeMap::from([(table, vec![declaration])]);
        let RelationNode::SortLimit { input, order_by, offset, fetch } = top_k.node() else { panic!() };
        let parameter = Expr::Parameter { index: 1, data_type: LogicalType::Scalar(ScalarType::I64) };
        for (skip, take) in [(offset.clone(), Some(parameter.clone())), (Some(parameter), fetch.clone())] {
            let sorted = Arc::new(Relation::new(input.schema().clone(), RelationNode::SortLimit {
                input: Arc::clone(input), order_by: order_by.clone(), offset: skip, fetch: take,
            }).unwrap());
            let attached = attach_claims(sorted, &[&provider], &declarations).unwrap();
            let RelationNode::SortLimit { input, .. } = attached.node() else { panic!() };
            let RelationNode::Project { input, .. } = input.node() else { panic!() };
            let RelationNode::Scan(scan) = input.node() else { panic!() };
            assert_eq!(scan.access.claim().unwrap().payload, [0, 1]);
        }
        let filtered = Arc::new(Arc::clone(input).filter(Expr::Literal(Value::Bool(true))).unwrap());
        for (limit, expected) in [(fetch.clone(), 1), (Some(Expr::Literal(Value::I64(0))), 0), (None, 0)] {
            let sorted = Arc::new(Relation::new(filtered.schema().clone(), RelationNode::SortLimit {
                input: Arc::clone(&filtered), order_by: order_by.clone(), offset: offset.clone(), fetch: limit,
            }).unwrap());
            let attached = attach_claims(sorted, &[&provider], &declarations).unwrap();
            let RelationNode::SortLimit { input, .. } = attached.node() else { panic!() };
            let RelationNode::Filter { input, .. } = input.node() else { panic!() };
            let RelationNode::Project { input, .. } = input.node() else { panic!() };
            let RelationNode::Scan(scan) = input.node() else { panic!() };
            assert_eq!(scan.access.claim().unwrap().payload, [0, expected]);
        }
        let RelationNode::Project { input: child, expressions } = input.node() else { panic!() };
        let RelationNode::Scan(scan) = child.node() else { panic!() };
        let mut points = scan.clone();
        points.access = ScanAccess::from_points(Some([rtdb_storage_encoding::id::Iid([1; 16])].into()));
        let keys = translate_order(order_by, expressions);
        let restricted = claim_scan(
            &Arc::new(Relation::scan(points.clone()).unwrap()), &points, &[&provider],
            Some(&declarations[&points.table.name]), ClaimRequest {
                order: Some((&keys, Some(1))), bounded_sort: true, filter: None,
            },
        ).unwrap();
        let RelationNode::Scan(scan) = restricted.node() else { panic!() };
        assert_eq!(scan.access.claim().unwrap().payload, [0, 0]);
        let attached = attach_claims(top_k, &[&provider], &declarations).unwrap();
        let replaced = StaticProvider { kind: KindId::literal("search"), claim: None };
        let cleared = attach_claims(Arc::clone(&attached), &[&replaced], &declarations).unwrap();
        let RelationNode::SortLimit { input, .. } = cleared.node() else { panic!("expected SortLimit"); };
        let RelationNode::Project { input, .. } = input.node() else { panic!("expected Project"); };
        let RelationNode::Scan(scan) = input.node() else { panic!("expected Scan"); };
        assert!(scan.access.claim().is_none());
        let RelationNode::SortLimit { input, .. } = attached.node() else { panic!("expected SortLimit"); };
        let RelationNode::Project { input, .. } = input.node() else { panic!("expected Project"); };
        let RelationNode::Scan(attached_scan) = input.node() else { panic!("expected Scan"); };
        let claim = attached_scan.access.claim().expect("ordered claim attached across Project");
        assert_eq!(claim.declaration_name, "docs_body");
        assert_eq!(claim.payload, [17, 1]);
        assert!(matches!(claim.shape, ClaimShape::Ordered { descending: true, .. }));
    }
}

fn order_request(relation: &Relation) -> (OrderStep<&[SortExpr]>, Option<&Expr>) {
    match relation.node() {
        RelationNode::Sort { order_by, .. } => (OrderStep::Sort(order_by.as_slice(), None), None),
        RelationNode::SortLimit { order_by, offset, fetch, .. } => {
            (literal_top_k(order_by, offset.as_ref(), fetch.as_ref()), None)
        }
        // Offer the nearest stable filter without removing its exact evaluation.
        RelationNode::Filter { predicate, .. } => {
            (OrderStep::Filter, crate::bound_reach::filter_step(predicate, predicate.is_volatile()))
        }
        _ => (OrderStep::Stop, None),
    }
}

fn bound_condition(condition: &Expr, slots: &BTreeMap<ColumnId, usize>, projections: &[Projection<'_>]) -> Expr {
    let mut exact = condition.clone();
    exact.rewrite(&mut |expr| {
        let Expr::Column { id, data_type } = expr else { return; };
        if let Some(&index) = slots.get(id) {
            *expr = Expr::Parameter { index, data_type: data_type.clone() };
        } else {
            *id = probe_column(*id, projections);
        }
    });
    exact
}

fn partition_column(term: &Expr, first: usize) -> Option<ColumnId> {
    let Expr::Binary { left, right, .. } = term else { return None; };
    match (left.as_ref(), right.as_ref()) {
        (Expr::Column { id, .. }, Expr::Parameter { index, .. })
        | (Expr::Parameter { index, .. }, Expr::Column { id, .. }) => spatial_step::key_step(*id, *index, first),
        _ => None,
    }
}

fn covers_partition(declared: &[IndexDeclaration], claim: &AccessClaim, keys: &[&String]) -> bool {
    declared.iter().any(|d| spatial_step::partition_step(
        d.name == claim.declaration_name, d.generation, claim.declaration_generation,
        || keys.iter().all(|key| d.partition_columns.contains(key)),
    ))
}

fn build_spatial_apply(
    left: &Arc<Relation>, right: &Arc<Relation>, kind: crate::ApplyKind, source: ProbeSource<'_>, probe: BoundProbe, claim: AccessClaim,
) -> Result<Arc<Relation>> {
    let mut scan = source.scan.clone();
    scan.access.set_claim(Some(claim));
    scan.predicates.push(probe.exact);
    let mut dependent = Arc::new(Relation::scan(scan)?);
    for (parent, _) in source.projections.into_iter().rev() {
        dependent = crate::with_children(parent, |_| Ok(Arc::clone(&dependent)))?;
    }
    let schema = kind.result_schema(left.schema(), right.schema(), None)?;
    Ok(Arc::new(Relation::new(schema, RelationNode::Apply {
        input: Arc::clone(left), dependent, arguments: probe.arguments, kind, output: None,
    })?))
}

fn normalize_distance(second: &mut Expr, operator: &mut Expr) {
    use rtdb_storage_encoding::value::Value;
    if matches!(second, Expr::Literal(Value::Utf8(name)) if name == "within_distance") {
        std::mem::swap(second, operator);
    }
}

fn probe_region(term: &mut Expr) -> Option<&Expr> {
    let (call, comparison) = probe_call(term)?;
    let Expr::Call { dispatch, args, .. } = call else { return None; };
    let [a, b, tail @ ..] = args.as_mut_slice() else { return None; };
    check_orientation(dispatch.scalar_id(), comparison, a, b, tail)?;
    let region = match (&*a, &*b) {
        (Expr::Column { .. }, region) | (region, Expr::Column { .. }) => region,
        _ => return None,
    };
    Some(region)
}

fn check_orientation(id: crate::ScalarId, comparison: bool, a: &mut Expr, b: &mut Expr, tail: &mut [Expr]) -> Option<()> {
    let fixed = fixed_tail(tail);
    if let spatial_step::Probe::Named = spatial_step::probe_step(id, comparison, tail.len(), fixed)? {
        orient_match(a, b, tail)?;
    }
    Some(())
}

fn spatial_source<'a, 'p>(
    right: &'a Arc<Relation>, providers: &[&'p dyn ClaimProvider],
    declarations: &'a BTreeMap<crate::QualifiedTable, Vec<IndexDeclaration>>, eligible: &impl Fn(&crate::Scan) -> bool,
) -> Option<(&'p dyn ClaimProvider, ProbeSource<'a>)> {
    let provider = providers.iter().copied().find(|p| p.kind() == KindId::literal("spatial"))?;
    Some((provider, probe_source(right, declarations, provider, eligible)?))
}

fn bound_claim(
    provider: &dyn ClaimProvider, source: &ProbeSource<'_>, left: &Relation, right: &Relation, condition: &Expr,
) -> Option<(BoundProbe, AccessClaim)> {
    let probe = bind_probe(left, source, condition)?;
    let claim = spatial_claim(provider, source, &probe, left, right, condition)?;
    Some((probe, claim))
}

fn propose_spatial(
    provider: &dyn ClaimProvider, context: &ClaimContext<'_>, probes: &[Expr], keys: &[&String],
) -> Option<AccessClaim> {
    select_proposals(&[provider], context, |provider| {
        provider.propose_join(context, probes).into_iter()
            .filter(|claim| covers_partition(context.declarations, claim, keys)).collect()
    })
}

fn fixed_tail(tail: &[Expr]) -> bool {
    tail.first().is_some_and(fixed_operand)
}

fn scan_predicates<'a>(predicates: &'a [Expr], filter: Option<&'a Expr>) -> &'a [Expr] {
    let nearest = match filter { Some(expr) => std::slice::from_ref(expr), None => &[] };
    spatial_step::claim_predicates(predicates.is_empty(), predicates, nearest)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn point_scans_keep_their_own_predicates_and_drop_sort_bounds() {
    assert!(!spatial_step::scan_bound(true, true));
    assert_eq!(spatial_step::claim_predicates(false, 1, 2), 1);
    assert_eq!(spatial_step::claim_predicates(true, 1, 2), 2);
    assert_eq!(spatial_step::reverse_kind(JoinKind::Right), JoinKind::Left);
    assert!(spatial_step::captured_slot(5, 5));
}
