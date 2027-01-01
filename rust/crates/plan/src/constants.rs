//! Constants of a statement: expressions that read no row, such as `UUID '...'`, `$1::uuid` or `now() - INTERVAL 'P1D'`.
//!
//! One can fail, and a predicate that can fail does not run in front of others. But a constant has one value or one failure
//! for the whole execution. So the optimizer plans as if each had a value, and an execution evaluates them once as it opens.
//! Where one fails, that execution runs a plan made without the assumption, in which the constant fails only if a row asks
//! for it. A plan holds no constant's value, so it serves every parameter, session zone and statement time.

#[path = "constants_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod constants_step;

#[cfg(verus_keep_ghost)]
use vstd::prelude::verus_spec;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};
use crate::{Expr, NamedExpr, Relation, RelationNode, with_children};
use crate::can_fail::infallible;
use rtdb_value::error::{Anomaly, Result};

/// A plan that keeps the query's rows and failures in each execution in which every one of `constants` has a value.
pub struct Assuming { pub plan: Arc<Relation>, pub constants: Vec<Expr> }

/// The plan of [`crate::prepare`], with the constants that it assumes to have a value.
pub fn prepare_assuming_constants(relation: Arc<Relation>, decorrelates: bool) -> Result<Assuming> {
    if !has_candidate_constant(&relation, false) {
        return without_constants(relation, decorrelates);
    }
    let mut held = Held::over(&relation)?;
    let assumed = held.hold(&relation, false)?;
    held.finish(relation, assumed, decorrelates)
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (inherited || mark_dependent),
))]
fn candidate_scope(inherited: bool, mark_dependent: bool) -> bool {
    if mark_dependent { true } else { inherited }
}

fn local_candidate(node: &RelationNode, candidates: bool) -> bool {
    match node {
        RelationNode::Mark { condition, comparison, .. } =>
            condition.iter().chain([comparison]).any(expr_has_fallible_constant),
        RelationNode::Filter { predicate, .. } | RelationNode::Join { condition: Some(predicate), .. } =>
            expr_has_fallible_constant(predicate),
        RelationNode::Values { rows } => candidate_values(rows, candidates),
        _ => false,
    }
}

/// Zero-allocation pre-check: whether `relation` contains any expression where [`Held::hold`] could possibly hold a
/// fallible row-independent constant. If `false`, [`prepare_assuming_constants`] skips cloning the relation tree.
fn has_candidate_constant(relation: &Relation, candidates: bool) -> bool {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || {
        local_candidate(relation.node(), candidates) || child_candidate(relation, candidates)
    })
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (seen || column || correlated || row_copy),
))]
fn reads_row(seen: bool, column: bool, correlated: bool, row_copy: bool) -> bool {
    seen || column || correlated || row_copy
}

fn expr_has_fallible_constant(expression: &Expr) -> bool {
    let mut found = false;
    expression.visit(&mut |sub| {
        if constants_step::inspect(found, matches!(sub, Expr::Parameter { .. })) {
            found = constants_step::holdable(infallible(sub), || stable_constant(sub));
        }
    });
    found
}

fn exhausted() -> Anomaly { Anomaly::from_code(crate::errors::QUERY_TOO_LARGE, "Parameter index space is exhausted") }

/// Constants, each behind a parameter that the plan does not have.
struct Held { first: usize, next: usize, bound: BTreeSet<usize>, constants: BTreeMap<usize, Expr> }

impl Held {
    fn finish(mut self, relation: Arc<Relation>, assumed: Arc<Relation>, decorrelates: bool) -> Result<Assuming> {
        let used = assumed.parameter_indices();
        self.constants.retain(|index, _| used.contains(index));
        if self.constants.is_empty() { return without_constants(relation, decorrelates); }
        let plan = self.give_back(&crate::prepare(assumed, decorrelates)?)?;
        if constants_step::escaped(self.first, plan.parameter_indices().last().copied()) {
            return without_constants(relation, decorrelates);
        }
        Ok(Assuming { plan, constants: self.constants.into_values().collect() })
    }

    fn over(relation: &Relation) -> Result<Self> {
        let bound: BTreeSet<usize> = relation.nodes().into_iter().flat_map(|relation| match relation.node() {
            RelationNode::Apply { arguments, .. } | RelationNode::Mark { arguments, .. } => arguments.as_slice(),
            _ => &[],
        }).map(|(index, _)| *index).collect();
        let bound_end = match bound.last() {
            Some(index) => constants_step::advance(*index).ok_or_else(exhausted)?,
            None => 0,
        };
        let first = constants_step::first_slot(relation.parameter_count(), bound_end);
        Ok(Self { first, next: first, bound, constants: BTreeMap::new() })
    }

    /// Whether `expression` has one value or one failure for the whole execution. A parameter that an apply binds has one
    /// for each row of the apply's input.
    fn constant(&self, expression: &Expr) -> bool {
        if expression.is_volatile() { return false; }
        let mut constant = true;
        expression.visit(&mut |expression| {
            let reads_row = row_read(expression);
            let bound = matches!(expression, Expr::Parameter { index, .. } if self.bound.contains(index));
            constant = constants_step::row_independent(constant, reads_row, bound);
        });
        constant
    }

    /// Replaces the largest constants in `expression` that can fail. An outer one takes the place of those inside it.
    fn reserve_constant(&mut self, expression: &mut Expr) -> Result<()> {
        let next = constants_step::advance(self.next).ok_or_else(exhausted)?;
        let index = std::mem::replace(&mut self.next, next);
        let held = Expr::Parameter { index, data_type: expression.data_type() };
        let constant = self.give_back_in(std::mem::replace(expression, held));
        self.constants.insert(index, constant);
        Ok(())
    }

    fn hold_input(&mut self, relation: Arc<Relation>, candidates: bool) -> Result<Arc<Relation>> {
        let predicate = matches!(relation.node(), RelationNode::Filter { .. } | RelationNode::Join { condition: Some(_), .. });
        let values = matches!(relation.node(), RelationNode::Values { .. });
        if constants_step::rewrite_input(predicate, values, candidates) {
            mapped(&relation, &mut |expression| self.hold_in(expression))
        } else {
            Ok(relation)
        }
    }

    fn hold_in(&mut self, mut expression: Expr) -> Result<Expr> {
        let mut failed = None;
        expression.rewrite(&mut |expression| {
            if !constants_step::inspect(failed.is_some(), matches!(expression, Expr::Parameter { .. })) { return; }
            if constants_step::holdable(infallible(expression), || self.constant(expression)) {
                failed = self.reserve_constant(expression).err();
            }
        });
        match failed { Some(error) => Err(error), None => Ok(expression) }
    }

    fn give_back_in(&self, mut expression: Expr) -> Expr {
        expression.rewrite(&mut |expression| {
            let Expr::Parameter { index, .. } = expression else { return };
            if !constants_step::allocated(*index, self.first, self.next) { return; }
            if let Some(constant) = self.constants.get(index) { *expression = constant.clone(); }
        });
        expression
    }

    /// Holds the constants of what the optimizer moves: selections, conditions, and the candidates of a mark.
    fn hold(&mut self, relation: &Arc<Relation>, candidates: bool) -> Result<Arc<Relation>> {
        stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || {
            if let RelationNode::Mark { input, dependent, arguments, condition, comparison, output } = relation.node() {
                return rebuilt(relation, RelationNode::Mark {
                    input: self.hold(input, candidates)?, dependent: self.hold(dependent, true)?, arguments: arguments.clone(),
                    condition: condition.clone().map(|condition| self.hold_in(condition)).transpose()?,
                    comparison: self.hold_in(comparison.clone())?, output: output.clone(),
                });
            }
            let relation = with_children(relation, |input| self.hold(input, candidates))?;
            self.hold_input(relation, candidates)
        })
    }

    fn give_back(&self, relation: &Arc<Relation>) -> Result<Arc<Relation>> {
        stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || {
            let relation = with_children(relation, |input| self.give_back(input))?;
            let mut holds = false;
            relation.for_each_expression(|expression| expression.visit(&mut |expression| {
                let held = matches!(expression, Expr::Parameter { index, .. } if self.constants.contains_key(index));
                holds = constants_step::needs_restore(holds, held);
            }));
            if holds { mapped(&relation, &mut |expression| Ok(self.give_back_in(expression))) } else { Ok(relation) }
        })
    }
}

fn rebuilt(relation: &Relation, node: RelationNode) -> Result<Arc<Relation>> {
    Ok(Arc::new(Relation::new(relation.schema().clone(), node)?))
}

/// The relation with `f` of each expression that a rewrite can move a constant into. An expression keeps its type.
fn mapped(relation: &Arc<Relation>, f: &mut impl FnMut(Expr) -> Result<Expr>) -> Result<Arc<Relation>> {
    let node = match relation.node() {
        RelationNode::Values { rows } => RelationNode::Values {
            rows: rows.iter().map(|row| row.iter().map(|cell| f(cell.clone())).collect::<Result<Vec<_>>>()).collect::<Result<Vec<_>>>()?,
        },
        RelationNode::Scan(scan) => {
            let mut scan = scan.clone();
            scan.predicates = scan.predicates.into_iter().map(f).collect::<Result<Vec<_>>>()?;
            RelationNode::Scan(scan)
        }
        RelationNode::Filter { input, predicate } => RelationNode::Filter { input: Arc::clone(input), predicate: f(predicate.clone())? },
        _ => return mapped_join(relation, f),
    };
    rebuilt(relation, node)
}

fn mapped_output(relation: &Arc<Relation>, f: &mut impl FnMut(Expr) -> Result<Expr>) -> Result<Arc<Relation>> {
    fn named(expressions: &[NamedExpr], f: &mut impl FnMut(Expr) -> Result<Expr>) -> Result<Vec<NamedExpr>> {
        expressions.iter().map(|named| Ok(NamedExpr { field: named.field.clone(), expr: f(named.expr.clone())? })).collect()
    }
    let node = match relation.node() {
        RelationNode::Project { input, expressions } => RelationNode::Project { input: Arc::clone(input), expressions: named(expressions, f)? },
        RelationNode::Extend { input, expressions } => RelationNode::Extend { input: Arc::clone(input), expressions: named(expressions, f)? },
        RelationNode::Rename { input, prefix, expressions } => RelationNode::Rename {
            input: Arc::clone(input), prefix: prefix.clone(), expressions: named(expressions, f)?,
        },
        _ => return Ok(Arc::clone(relation)),
    };
    rebuilt(relation, node)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BinaryOp, ColumnId, Field, JoinKind, Schema};
    use rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value};

    fn field(id: u32) -> Field {
        Field { id: ColumnId(id), name: format!("c{id}"), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64).maybe() }
    }
    fn rows(id: u32) -> Arc<Relation> {
        Arc::new(Relation::new(Schema::new(vec![field(id)]).unwrap(), RelationNode::Values { rows: vec![vec![Expr::Literal(Value::I64(1))]] }).unwrap())
    }
    fn cast(expression: Expr) -> Expr { Expr::cast(expression, rtdb_lang::CastTarget::fixed(LogicalType::Scalar(ScalarType::I64))).unwrap() }
    fn parameter(index: usize) -> Expr { Expr::Parameter { index, data_type: LogicalType::Scalar(ScalarType::Utf8) } }

    /// `SELECT * FROM a JOIN b ON a.c0 = b.c1 WHERE a.c0 = $0::bigint`: the point read of `a` stays beneath the join.
    #[test]
    fn a_selection_on_a_constant_moves_beneath_a_join_and_holds_no_value() {
        let on = Expr::binary(BinaryOp::Eq, field(0).expression(), field(1).expression());
        let joined = Arc::new(Relation::join(rows(0), rows(1), JoinKind::Inner, Some(on)).unwrap());
        let wanted = Expr::binary(BinaryOp::Eq, field(0).expression(), cast(parameter(0)));
        let query = Arc::new(joined.filter(wanted.clone()).unwrap());
        let assuming = prepare_assuming_constants(Arc::clone(&query), true).unwrap();
        assert_eq!(assuming.constants, [cast(parameter(0))]);
        let RelationNode::Join { left, .. } = assuming.plan.node() else { panic!("Expected the join: {:?}", assuming.plan) };
        assert!(matches!(left.node(), RelationNode::Filter { predicate, .. } if *predicate == wanted), "{left:?}");
        assert_eq!(assuming.plan.parameter_count(), 1);
        assert!(matches!(crate::prepare(query, true).unwrap().node(), RelationNode::Filter { .. }), "without the assumption it stays above");
    }

    /// `c0 IN (1, $0::bigint)`: the table holds the constant while it has a value. A plan without that assumption asks it above
    /// the mark of the other candidate.
    #[test]
    fn a_candidate_that_can_fail_leaves_the_table_only_without_the_assumption() {
        let bool = LogicalType::Scalar(ScalarType::Bool).maybe();
        let output = Field { data_type: bool, ..field(2) };
        let cells = |cells: Vec<Expr>| Arc::new(Relation::new(Schema::new(vec![field(1)]).unwrap(),
            RelationNode::Values { rows: cells.into_iter().map(|cell| vec![cell]).collect() }).unwrap());
        let marked = Arc::new(Relation::new(rows(0).schema().concat(&Schema::new(vec![output.clone()]).unwrap()).unwrap(), RelationNode::Mark {
            input: rows(0), dependent: cells(vec![Expr::Literal(Value::I64(1)), cast(parameter(0))]), arguments: vec![], condition: None,
            comparison: Expr::binary(BinaryOp::Eq, field(0).expression(), field(1).expression()), output: output.clone(),
        }).unwrap());
        let tables = |relation: &Relation| relation.nodes().into_iter().filter_map(|node| match node.node() {
            RelationNode::Mark { dependent, .. } => match dependent.node() { RelationNode::Values { rows } => Some(rows.len()), _ => None },
            _ => None,
        }).collect::<Vec<_>>();
        let assuming = prepare_assuming_constants(Arc::clone(&marked), true).unwrap();
        assert_eq!((assuming.constants, tables(&assuming.plan)), (vec![cast(parameter(0))], vec![2]));
        let written = crate::prepare(marked, true).unwrap();
        assert_eq!(tables(&written), [1]);
        let RelationNode::Project { expressions, .. } = written.node() else { panic!("Expected the projection: {written:?}") };
        let asked = Expr::binary(BinaryOp::Eq, field(0).expression(), cast(parameter(0)));
        assert!(matches!(&expressions.last().unwrap().expr, Expr::Binary { op: BinaryOp::Or, right, .. } if **right == asked), "{expressions:?}");
    }

    #[test]
    fn the_largest_constant_is_held_and_a_parameter_of_an_apply_is_none() {
        let sum = Expr::binary(BinaryOp::Add, cast(parameter(0)), Expr::Literal(Value::I64(1)));
        let predicate = Expr::binary(BinaryOp::Eq, field(0).expression(), sum.clone());
        let query = Arc::new(rows(0).filter(predicate).unwrap());
        let assuming = prepare_assuming_constants(query, true).unwrap();
        assert_eq!(assuming.constants, [sum]);
        let held = Held { first: 1, next: 1, bound: BTreeSet::from([0]), constants: BTreeMap::new() };
        assert!(!held.constant(&cast(parameter(0))));
    }
}

fn without_constants(relation: Arc<Relation>, decorrelates: bool) -> Result<Assuming> {
    Ok(Assuming { plan: crate::prepare(relation, decorrelates)?, constants: Vec::new() })
}

fn candidate_values(rows: &[Vec<Expr>], candidates: bool) -> bool {
    candidates && rows.iter().flatten().any(expr_has_fallible_constant)
}

fn child_candidate(relation: &Relation, candidates: bool) -> bool {
    match relation.node() {
        RelationNode::Mark { input, dependent, .. } =>
            has_candidate_constant(input, candidate_scope(candidates, false))
                || has_candidate_constant(dependent, candidate_scope(candidates, true)),
        _ => {
            let mut found = false;
            relation.for_each_child(|child| found = found || has_candidate_constant(child, candidates));
            found
        }
    }
}

fn row_read(expression: &Expr) -> bool {
    reads_row(false, matches!(expression, Expr::Column { .. }),
        matches!(expression, Expr::Correlated { .. }), matches!(expression, Expr::RowCopy(_)))
}

fn stable_constant(sub: &Expr) -> bool {
    if sub.is_volatile() { return false; }
    let mut dependent = false;
    sub.visit(&mut |inner| dependent |= row_read(inner));
    !dependent
}

fn mapped_join(relation: &Arc<Relation>, f: &mut impl FnMut(Expr) -> Result<Expr>) -> Result<Arc<Relation>> {
    let node = match relation.node() {
        RelationNode::Join { left, right, kind, condition } => RelationNode::Join {
            left: Arc::clone(left), right: Arc::clone(right), kind: *kind, condition: condition.clone().map(f).transpose()?,
        },
        RelationNode::Mark { input, dependent, arguments, condition, comparison, output } => RelationNode::Mark {
            input: Arc::clone(input), dependent: Arc::clone(dependent), arguments: arguments.clone(),
            condition: condition.clone().map(&mut *f).transpose()?, comparison: f(comparison.clone())?, output: output.clone(),
        },
        RelationNode::Aggregate { input, groups, aggregates } => RelationNode::Aggregate {
            input: Arc::clone(input), groups: groups.clone(), aggregates: mapped_aggregates(aggregates, f)?,
        },
        _ => return mapped_output(relation, f),
    };
    rebuilt(relation, node)
}

fn mapped_aggregates(items: &[crate::AggregateExpr], f: &mut impl FnMut(Expr) -> Result<Expr>) -> Result<Vec<crate::AggregateExpr>> {
    let mut aggregates = items.to_vec();
    for aggregate in &mut aggregates { aggregate.filter = aggregate.filter.take().map(&mut *f).transpose()?; }
    Ok(aggregates)
}
