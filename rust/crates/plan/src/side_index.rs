use std::{collections::BTreeMap, sync::Arc};

use rtdb_schema_vocab::index_declaration::{IndexDeclaration, KindId};
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

use crate::bound_reach::{OrderStep, child_order, literal_rows, scan_rows};
use crate::column_need::order_source;
use crate::{ColumnId, Expr, Field, NamedExpr, Relation, RelationNode, SortExpr, TableBinding};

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
}

/// Selects at most one lowest-cost claim across all registered providers, breaking ties deterministically.
pub fn select_claim(providers: &[&dyn ClaimProvider], context: &ClaimContext<'_>) -> Option<AccessClaim> {
    providers.iter()
        .flat_map(|provider| {
            let kind = provider.kind();
            provider.propose(context).into_iter().filter(move |claim| {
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
    attach_claims_inner(relation, providers, declarations, None, false)
}

fn literal_top_k(offset: Option<&Expr>, fetch: Option<&Expr>) -> Option<usize> {
    let rows = |expr: &Expr| match expr {
        Expr::Literal(value) => rtdb_value::numeric::integer(value),
        _ => None,
    };
    let fetch = fetch.and_then(rows).filter(|&count| count > 0);
    literal_rows(offset.map(rows), fetch)
}

fn attach_claims_inner(
    relation: Arc<Relation>,
    providers: &[&dyn ClaimProvider],
    declarations: &BTreeMap<crate::QualifiedTable, Vec<IndexDeclaration>>,
    order: Option<(&[SortExpr], Option<usize>)>,
    bounded_sort: bool,
) -> Result<Arc<Relation>> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || {
        let translated;
        let step = match relation.node() {
            RelationNode::Sort { order_by, .. } => OrderStep::Sort(order_by.as_slice(), None),
            RelationNode::SortLimit { order_by, offset, fetch, .. } => {
                OrderStep::Sort(order_by.as_slice(), literal_top_k(offset.as_ref(), fetch.as_ref()))
            }
            RelationNode::Filter { .. } => OrderStep::Filter,
            RelationNode::Project { expressions, .. } | RelationNode::Extend { expressions, .. }
            | RelationNode::Rename { expressions, .. } => {
                translated = order.map(|(keys, _)| translate_order(keys, expressions));
                crate::bound_reach::projected_order_step(translated.as_deref())
            }
            RelationNode::Scan(scan) => {
                let declared = declarations.get(&scan.table.name).map(Vec::as_slice);
                return claim_scan(&relation, scan, providers, declared, order, bounded_sort);
            }
            RelationNode::Values { .. } | RelationNode::LiteralPages { .. } | RelationNode::ArrowLiteralPages { .. }
            | RelationNode::List { .. } | RelationNode::ColumnTable { .. } | RelationNode::Ordinality { .. }
            | RelationNode::Let { .. } | RelationNode::Reference { .. } | RelationNode::Join { .. }
            | RelationNode::Apply { .. } | RelationNode::Mark { .. } | RelationNode::Aggregate { .. }
            | RelationNode::Window { .. } | RelationNode::Limit { .. } | RelationNode::Distinct { .. }
            | RelationNode::Set { .. } | RelationNode::Unnest { .. } | RelationNode::PatchGaps { .. }
            | RelationNode::Effect { .. } => OrderStep::Stop,
        };
        let bounded_sort = crate::bound_reach::bounded_sort_step(&step, bounded_sort);
        let request = child_order(order, step);
        crate::with_children(&relation, |child| {
            attach_claims_inner(Arc::clone(child), providers, declarations, request, bounded_sort)
        })
    })
}

fn claim_scan(
    relation: &Arc<Relation>, scan: &crate::Scan, providers: &[&dyn ClaimProvider], declarations: Option<&[IndexDeclaration]>,
    order: Option<(&[SortExpr], Option<usize>)>, bounded_sort: bool,
) -> Result<Arc<Relation>> {
    let points = scan.access.points().is_some();
    let context = ClaimContext {
        table: &scan.table,
        columns: &scan.columns,
        predicates: &scan.predicates,
        order_by: order.map(|(keys, _)| keys),
        bounded_sort: bounded_sort && !points,
        top_k: scan_rows(scan.predicates.len(), points, order.and_then(|(_, count)| count)),
        points,
        declarations: declarations.unwrap_or_default(),
    };
    let next_claim = if context.declarations.is_empty() { None } else { select_claim(providers, &context) };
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
            let source = rtdb_value::walks::find(expressions.iter(), |named| order_source(id.0, named.field.id.0, &named.expr));
            crate::bound_reach::substitution_step(source, expr).clone()
        }
        Expr::Unary { op, expr } => Expr::unary(*op, substitute_named(expr, expressions)),
        Expr::Binary { op, left, right } => Expr::binary(
            *op, substitute_named(left, expressions), substitute_named(right, expressions),
        ),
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
        Expr::Literal(_) | Expr::Parameter { .. } | Expr::Correlated { .. } | Expr::DurationLiteral(_)
        | Expr::Case { .. } | Expr::SimpleCase { .. } | Expr::Between { .. } | Expr::Coalesce(_)
        | Expr::Field { .. } | Expr::Subscript { .. } | Expr::Struct(_) | Expr::RowCopy(_)
        | Expr::In { .. } | Expr::Like { .. } => expr.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::{
        id::TableRef,
        logical::{LogicalType, ScalarType},
        ordered::StructFields,
        value::Value,
    };
    use crate::{QualifiedTable, Scan, ScanAccess, TemporalFilter};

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
            Some(&declarations[&points.table.name]), Some((&keys, Some(1))), true,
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
