use rtdb_plan::EmissionMode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{Expr, PhysicalNode, Relation, Schema};
use rtdb_value::{error::Result, logical::LogicalType as L};

use crate::runtime_schema::{EmittedRelation, declared_parameter_types};

/// Per-plan cached facts and allocation bound for a prepared query.
///
/// The session plan cache owns retention of compiled plans; `CompiledQuery` holds no
/// inner LRU cache of its own.
#[derive(Default)]
pub struct CompiledQuery {
    allocation_bound: OnceLock<usize>,
    facts: [OnceLock<bool>; 4],
}

/// A yes-or-no answer the relation alone decides.
#[derive(Clone, Copy)]
pub enum Fact { RequestsToken, FillsRowBatches, UsesRowBatchLimit, ProjectionHasComputation }

impl CompiledQuery {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn fact(&self, fact: Fact, decide: impl FnOnce() -> bool) -> bool { *self.facts[fact as usize].get_or_init(decide) }

    pub fn allocation_bound(&self, relation: &Relation) -> Result<usize> {
        if let Some(bound) = self.allocation_bound.get() { return Ok(*bound); }
        let bound = rtdb_plan::relation_allocation_bound(relation)?;
        Ok(*self.allocation_bound.get_or_init(|| bound))
    }

    /// The parameter types `relation` declares for `width` parameters.
    pub fn declared(&self, relation: &Relation, width: usize, mode: EmissionMode) -> Result<Arc<[Option<L>]>> {
        Ok(declared_parameter_types(relation, width, mode).into())
    }

    /// Emits `physical` for `parameters` in `mode`, charged to `memory`.
    pub fn emit(&self, physical: &Arc<PhysicalNode>, parameters: &[L], memory: &Arc<MemoryBudget>,
        mode: EmissionMode) -> Result<Arc<EmittedRelation>> {
        EmittedRelation::emit(Arc::clone(physical), parameters, memory, mode)
    }
}

/// What building one emitted node's operator decides from the plan and its types alone, decided once per node.
#[derive(Default)]
pub struct Operators {
    shape: OnceLock<Result<Option<bool>>>,
    state_bound: OnceLock<Result<usize>>,
    template: OnceLock<Arc<OperatorTemplate>>,
}

impl Operators {
    pub fn shape(&self, derive: impl FnOnce() -> Result<Option<bool>>) -> Result<Option<bool>> {
        if let Some(shape) = self.shape.get() { return shape.clone(); }
        let shape = derive();
        self.shape.get_or_init(|| shape).clone()
    }

    pub fn state_bound(&self, derive: impl FnOnce() -> Result<usize>) -> Result<usize> {
        if let Some(bound) = self.state_bound.get() { return bound.clone(); }
        let bound = derive();
        self.state_bound.get_or_init(|| bound).clone()
    }

    /// The node's template, built once per emitted relation.
    pub fn template(&self, build: impl FnOnce() -> Result<OperatorTemplate>) -> Result<Arc<OperatorTemplate>> {
        if let Some(template) = self.template.get() { return Ok(Arc::clone(template)); }
        let template = Arc::new(build()?);
        Ok(Arc::clone(self.template.get_or_init(|| template)))
    }
}

/// The parts of an operator that its node's relation and emitted types alone decide.
#[derive(Debug, PartialEq)]
pub enum OperatorTemplate {
    /// A table scan, with the conjunction of its predicates over its own output where it has any.
    Scan { filter: Option<Predicates> },
    /// A filter over its input, and the filters directly beneath it that one operator applies along with it where nothing observes them apart.
    Filter { single: Predicates, stacked: Option<StackedFilters> },
    /// A projection: the input positions it selects where it only selects columns, otherwise its expressions.
    Project { positions: Option<Arc<[usize]>>, expressions: Projections },
    /// The input's columns followed by the extending expressions.
    Extend { expressions: Projections },
    Other,
}

/// Predicates over a fixed input schema, with each stage's bound `rtdb_eval::Program` and whether it has been admitted.
#[derive(Debug)]
pub struct Predicates {
    pub schema: Arc<Schema>,
    pub stages: Arc<[Expr]>,
    pub compiled: Arc<[Option<rtdb_eval::Program>]>,
    pub admissions: Arc<[Admission]>,
    /// Whether the stages are one conjunction's, which prepares every stage on each page it reaches, as the conjunction
    /// would be prepared whole, however early the page's rows are all dropped.
    pub conjunction: bool,
}

impl PartialEq for Predicates {
    fn eq(&self, other: &Self) -> bool { self.schema == other.schema && self.stages == other.stages && self.conjunction == other.conjunction }
}

impl Predicates {
    pub fn new(schema: Arc<Schema>, stages: Arc<[Expr]>) -> Self {
        let compiled = stages.iter().map(|stage| rtdb_eval::Program::bind_builtin(stage, &schema).ok()).collect();
        let admissions = stages.iter().map(Admission::of).collect();
        Self { schema, stages, compiled, admissions, conjunction: false }
    }

    /// The conjunction of `conjuncts`: one stage where it binds whole, and otherwise one stage for each conjunct.
    pub fn conjunction(schema: Arc<Schema>, conjuncts: &[Expr]) -> Option<Self> {
        use rtdb_plan::{BinaryOp, UnaryOp};
        let whole = conjuncts.iter().cloned().reduce(|left, right| Expr::binary(BinaryOp::And, left, right))?;
        let single = Self::new(Arc::clone(&schema), vec![whole].into());
        if single.compiled[0].is_some() { return Some(single); }
        let mut flattened = Vec::with_capacity(conjuncts.len());
        let mut pending: Vec<&Expr> = conjuncts.iter().rev().collect();
        while let Some(conjunct) = pending.pop() {
            match conjunct {
                Expr::Binary { op: BinaryOp::And, left, right } => pending.extend([right.as_ref(), left.as_ref()]),
                conjunct => flattened.push(conjunct.clone()),
            }
        }
        let conjuncts = flattened.as_slice();
        let Some((last, earlier)) = conjuncts.split_last() else { return Some(single) };
        if earlier.is_empty() { return Some(single); }
        let bound = conjuncts.iter().map(|conjunct| rtdb_eval::Program::bind_builtin(conjunct, &schema).is_ok()).collect::<Vec<_>>();
        if !bound.contains(&true) { return Some(single); }
        let not = |expr: Expr| Expr::unary(UnaryOp::Not, expr);
        let (bound_again, unbound_again): (Vec<_>, Vec<_>) = earlier.iter().zip(&bound).partition(|(_, bound)| **bound);
        let stages = earlier.iter().map(|conjunct| not(Expr::unary(UnaryOp::IsTrue, not(conjunct.clone()))))
            .chain([last.clone()])
            .chain(bound_again.into_iter().chain(unbound_again).map(|(conjunct, _)| conjunct.clone()))
            .collect();
        let staged = Self { conjunction: true, ..Self::new(schema, stages) };
        let kept = bound.iter().zip(staged.compiled.iter()).all(|(bound, compiled)| !bound || compiled.is_some());
        Some(if kept { staged } else { single })
    }
}

/// The filters directly beneath a filter, in the order they apply, each with its local allocation bound in the order they nest.
#[derive(Debug, PartialEq)]
pub struct StackedFilters { pub predicates: Predicates, pub bounds: Arc<[usize]> }

/// Expressions over a fixed input schema, with each expression's bound `rtdb_eval::Program` and admission flag.
#[derive(Debug)]
pub struct Projections {
    pub schema: Arc<Schema>,
    pub expressions: Arc<[Expr]>,
    pub scalar_fallback: bool,
    pub programs: Arc<[Option<rtdb_eval::Program>]>,
    pub admissions: Arc<[Admission]>,
}

impl PartialEq for Projections {
    fn eq(&self, other: &Self) -> bool {
        self.schema == other.schema && self.expressions == other.expressions && self.scalar_fallback == other.scalar_fallback
    }
}

impl Projections {
    pub fn new(schema: Arc<Schema>, expressions: Arc<[Expr]>, scalar_fallback: bool) -> Self {
        let programs = expressions.iter().map(|expression| rtdb_eval::Program::bind_builtin(expression, &schema).ok()).collect();
        let admissions = expressions.iter().map(Admission::of).collect();
        Self { schema, expressions, scalar_fallback, programs, admissions }
    }
}

/// Whether an expression has been prepared without error over its compiled plan's input and parameter types, kept only
/// where preparing each of its nodes reads nothing its compiled signature does not fix.
#[derive(Debug)]
pub struct Admission { invariant: bool, admitted: AtomicBool }

impl Admission {
    pub fn of(expression: &Expr) -> Self {
        let mut invariant = true;
        expression.visit(&mut |expression| invariant &= prepared_from_signature(expression));
        Self { invariant, admitted: AtomicBool::new(false) }
    }
    pub fn admitted(&self) -> bool { self.admitted.load(Ordering::Acquire) }
    pub fn admit(&self) { if self.invariant { self.admitted.store(true, Ordering::Release); } }
}

/// Whether preparing this node, apart from its children, reads only its plan's input types and parameter types.
/// Every variant is listed, so that a new one is classified before any plan can skip its preparation.
/// Preparation reads a parameter's value only to compile a regex replacement's pattern and to type a parameter its plan
/// leaves untyped: list preparation takes literal items alone, and calls, LIKE and casts are typed from their arguments'
/// types, their patterns and conversions applied to each execution's values as they are evaluated.
fn prepared_from_signature(expression: &Expr) -> bool {
    match expression {
        // A correlated column takes its type from the outer row.
        Expr::Correlated { .. } => false,
        // A parameter typed nowhere in its plan takes its type from its value where the execution binds no type for it.
        Expr::Parameter { data_type: L::Nothing, .. } => false,
        Expr::Literal(_) | Expr::Column { .. } | Expr::Parameter { .. } | Expr::Unary { .. } | Expr::Binary { .. } | Expr::Call { .. }
        | Expr::Cast { .. } | Expr::Case { .. } | Expr::SimpleCase { .. } | Expr::Between { .. } | Expr::Coalesce(_) | Expr::Field { .. }
        | Expr::Subscript { .. } | Expr::List(_) | Expr::Struct(_) | Expr::RowCopy(_) | Expr::In { .. } | Expr::Like { .. }
        | Expr::DurationLiteral(_) => true,
    }
}

#[cfg(test)]
mod tests {
    use rtdb_plan::{ColumnId, Field, RelationNode};
    use rtdb_value::logical::ScalarType;

    use super::*;

    fn parameter_values(ty: L) -> Arc<Relation> {
        let field = Field { id: ColumnId(0), name: "a".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: ty.clone() };
        let parameter = Expr::Parameter { index: 0, data_type: ty };
        Arc::new(Relation::new(Schema::new(vec![field]).unwrap(), RelationNode::Values { rows: vec![vec![parameter]] }).unwrap())
    }

    #[test]
    fn a_query_emits_each_signature_against_its_execution_memory() {
        let physical = PhysicalNode::lower(parameter_values(L::Scalar(ScalarType::I64)));
        let query = MemoryBudget::new(1 << 24);
        let compiled = CompiledQuery::new();
        let integers = [L::Scalar(ScalarType::I64)];
        let texts = [L::Scalar(ScalarType::Utf8)];
        let first = compiled.emit(&physical, &integers, &query, EmissionMode::Execution).unwrap();
        assert!(Arc::ptr_eq(first.physical(), &physical));
        assert!(query.used_bytes() > 0);
        for (types, mode) in [(&texts, EmissionMode::Execution), (&integers, EmissionMode::ArrowFields)] {
            let emitted = compiled.emit(&physical, types, &query, mode).unwrap();
            let fresh = EmittedRelation::emit(Arc::clone(&physical), types, &query, mode).unwrap();
            assert_eq!(emitted.schema(), fresh.schema());
        }
        let template = first.operators().template(|| Ok(OperatorTemplate::Other)).unwrap();
        let again = first.operators().template(|| panic!("template is built once per emission")).unwrap();
        assert!(Arc::ptr_eq(&template, &again));
        drop((template, again, first));
        assert_eq!(query.used_bytes(), 0);
    }

    #[test]
    fn a_query_computes_its_declared_parameter_types() {
        let relation = parameter_values(L::Scalar(ScalarType::U32));
        let compiled = CompiledQuery::new();
        for (width, mode) in [(1, EmissionMode::Execution), (3, EmissionMode::Execution), (1, EmissionMode::ArrowFields), (0, EmissionMode::Execution),
            (2, EmissionMode::Execution), (2, EmissionMode::ArrowFields)] {
            assert_eq!(&*compiled.declared(&relation, width, mode).unwrap(), declared_parameter_types(&relation, width, mode).as_slice());
        }
    }

    #[test]
    fn decided_shapes_and_bounds_replay_their_errors() {
        let operators = Operators::default();
        let error = crate::invalid("runtime-plan", "Runtime relation child is absent");
        assert_eq!(operators.shape(|| Err(error.clone())).unwrap_err(), error);
        assert_eq!(operators.shape(|| Ok(Some(true))).unwrap_err(), error);
        assert_eq!(operators.state_bound(|| Ok(7)).unwrap(), 7);
        assert_eq!(operators.state_bound(|| Ok(8)).unwrap(), 7);
    }

    #[test]
    fn only_expressions_typed_by_their_signature_alone_stay_admitted() {
        let parameter = Expr::Parameter { index: 0, data_type: L::Scalar(ScalarType::I64) };
        let typed = Admission::of(&parameter);
        assert!(!typed.admitted());
        typed.admit();
        assert!(typed.admitted());
        let correlated = Expr::Correlated { depth: 0, id: ColumnId(0), data_type: L::Scalar(ScalarType::I64) };
        let outer = Admission::of(&Expr::binary(rtdb_plan::BinaryOp::Eq, parameter.clone(), correlated));
        outer.admit();
        assert!(!outer.admitted());
        let untyped = Admission::of(&Expr::binary(rtdb_plan::BinaryOp::Eq, parameter, Expr::Parameter { index: 1, data_type: L::Nothing }));
        untyped.admit();
        assert!(!untyped.admitted(), "a parameter its plan does not type is typed by its value");
    }

    #[test]
    fn calls_patterns_and_casts_of_typed_parameters_are_prepared_from_their_signature() {
        let text = Expr::Parameter { index: 0, data_type: L::Scalar(ScalarType::Utf8) };
        let column = Expr::Column { id: ColumnId(0), data_type: L::Scalar(ScalarType::Utf8) };
        let call = Expr::Call { name: "upper".into(), args: vec![text.clone()], return_type: L::Scalar(ScalarType::Utf8) };
        let cast = Expr::Cast { expr: Box::new(text.clone()), target: rtdb_plan::CastTarget::Fixed(L::Scalar(ScalarType::I64)) };
        for expression in [call, cast] {
            let admission = Admission::of(&expression);
            admission.admit();
            assert!(admission.admitted(), "{expression:?}");
        }
        let compared = Admission::of(&Expr::binary(rtdb_plan::BinaryOp::Eq, column, text));
        compared.admit();
        assert!(compared.admitted());
    }
}
