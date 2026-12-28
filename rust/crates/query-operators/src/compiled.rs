#[path = "compiled_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod compiled_step;
use compiled_step as step;

use rtdb_plan::EmissionMode;
use std::sync::{Arc, OnceLock};

use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{Expr, PhysicalNode, Relation, Schema};
use {rtdb_value::error::Result, rtdb_storage_encoding::logical::LogicalType as L};

use crate::row_batch_policy::RowBatchPolicy;
use crate::runtime_schema::{EmittedRelation, declared_parameter_types};

/// Per-plan cached facts and allocation bound for a prepared query.
///
/// The session plan cache owns retention of compiled plans; `CompiledQuery` holds no
/// inner LRU cache of its own.
#[derive(Default)]
pub struct CompiledQuery {
    allocation_bound: OnceLock<usize>,
    projection_has_computation: OnceLock<bool>,
    row_batches: OnceLock<RowBatchPolicy>,
}

impl CompiledQuery {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn projection_has_computation(&self, decide: impl FnOnce() -> bool) -> bool {
        *self.projection_has_computation.get_or_init(decide)
    }

    pub fn row_batches(&self, physical: &PhysicalNode) -> RowBatchPolicy {
        *self.row_batches.get_or_init(|| RowBatchPolicy::derive(physical))
    }

    pub fn allocation_bound(&self, relation: &Relation) -> Result<usize> {
        let relation = match step::cached_or_build(self.allocation_bound.get().copied(), relation) {
            Ok(bound) => return Ok(bound),
            Err(relation) => relation,
        };
        let bound = rtdb_plan::relation_allocation_bound(relation)?;
        Ok(*self.allocation_bound.get_or_init(|| bound))
    }

    /// The parameter types `relation` declares for `width` parameters.
    pub fn declared(&self, relation: &Relation, width: usize, mode: EmissionMode) -> Result<Arc<[Option<L>]>> {
        if !step::has_parameters(width) { return Ok(Arc::from([])); }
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
    shape: OnceLock<Result<Option<crate::BatchShape>>>,
    state_bound: OnceLock<Result<usize>>,
    template: OnceLock<Arc<OperatorTemplate>>,
}

impl Operators {
    pub fn shape(&self, derive: impl FnOnce() -> Result<Option<crate::BatchShape>>) -> Result<Option<crate::BatchShape>> {
        if let Some(shape) = step::replay(self.shape.get().cloned())? { return Ok(shape); }
        let shape = derive();
        self.shape.get_or_init(|| shape).clone()
    }

    pub fn state_bound(&self, derive: impl FnOnce() -> Result<usize>) -> Result<usize> {
        if let Some(bound) = step::replay(self.state_bound.get().cloned())? { return Ok(bound); }
        let bound = derive();
        self.state_bound.get_or_init(|| bound).clone()
    }

    /// The node's template, built once per emitted relation.
    pub fn template(&self, build: impl FnOnce() -> Result<OperatorTemplate>) -> Result<Arc<OperatorTemplate>> {
        let build = match step::cached_or_build(self.template.get(), build) {
            Ok(template) => return Ok(Arc::clone(template)),
            Err(build) => build,
        };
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

/// Predicates over a fixed input schema, with each stage's bound `rtdb_eval::Program`.
#[derive(Debug)]
pub struct Predicates {
    pub schema: Arc<Schema>,
    pub stages: Arc<[Expr]>,
    pub compiled: Arc<[rtdb_eval::Program]>,
}

impl PartialEq for Predicates {
    fn eq(&self, other: &Self) -> bool {
        step::comparison(self.schema == other.schema, self.stages.len(), other.stages.len())
            .unwrap_or_else(|| self.stages == other.stages)
    }
}

impl Predicates {
    /// Binds every stage; a stage that does not bind is an error, never a stage left to bind later.
    pub fn new(schema: Arc<Schema>, stages: Arc<[Expr]>) -> Result<Self> {
        let compiled = stages.iter().map(|stage| rtdb_eval::Program::bind_builtin(stage, &schema)).collect::<Result<_>>()?;
        Ok(Self { schema, stages, compiled })
    }

    /// The conjunction of `conjuncts`, bound whole as one stage; `None` where there is no conjunct. A conjunct that can fail
    /// is asked only for the rows that the earlier ones pass.
    pub fn conjunction(schema: Arc<Schema>, conjuncts: &[Expr]) -> Result<Option<Self>> {
        if !step::has_expressions(conjuncts.len()) { return Ok(None); }
        let whole = if step::single_conjunct(conjuncts.len()) {
            conjuncts.first().cloned()
        } else {
            rtdb_plan::tested_in_order(conjuncts.iter().cloned())
        };
        let Some(whole) = whole else { return Ok(None) };
        step::optional_binding(Self::new(schema, vec![whole].into()))
    }
}

/// The filters directly beneath a filter, in the order they apply, each with its local allocation bound in the order they nest.
#[derive(Debug, PartialEq)]
pub struct StackedFilters { pub predicates: Predicates, pub bounds: Arc<[usize]> }

/// Expressions over a fixed input schema, with each expression's bound `rtdb_eval::Program`.
#[derive(Debug)]
pub struct Projections {
    pub schema: Arc<Schema>,
    pub expressions: Arc<[Expr]>,
    pub programs: Arc<[rtdb_eval::Program]>,
}

impl PartialEq for Projections {
    fn eq(&self, other: &Self) -> bool {
        step::comparison(self.schema == other.schema, self.expressions.len(), other.expressions.len())
            .unwrap_or_else(|| self.expressions == other.expressions)
    }
}

impl Projections {
    /// Binds every expression; an expression that does not bind is an error, never one left to bind later.
    pub fn new(schema: Arc<Schema>, expressions: Arc<[Expr]>) -> Result<Self> {
        let programs = expressions.iter().map(|expression| rtdb_eval::Program::bind_builtin(expression, &schema)).collect::<Result<_>>()?;
        Ok(Self { schema, expressions, programs })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_plan::{ColumnId, Field, RelationNode};
    use rtdb_storage_encoding::logical::ScalarType;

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
    fn projection_decisions_belong_to_only_one_compiled_query() {
        let first = CompiledQuery::new();
        let other = CompiledQuery::new();
        assert!(!first.projection_has_computation(|| false));
        assert!(other.projection_has_computation(|| true));
        assert!(!first.projection_has_computation(|| true));
        assert!(other.projection_has_computation(|| false));
    }

    #[test]
    fn decided_shapes_and_bounds_replay_their_errors() {
        let operators = Operators::default();
        let error = crate::invalid(rtdb_value::error::Code::new("rtdb.query/runtime-plan", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "Runtime relation child is absent");
        assert_eq!(operators.shape(|| Err(error.clone())).unwrap_err(), error);
        assert_eq!(operators.shape(|| Ok(Some(crate::BatchShape::Projected))).unwrap_err(), error);
        assert_eq!(operators.state_bound(|| Ok(7)).unwrap(), 7);
        assert_eq!(operators.state_bound(|| Ok(8)).unwrap(), 7);

        let other = Operators::default();
        assert_eq!(other.shape(|| Ok(None)).unwrap(), None);
        assert_eq!(other.shape(|| Ok(Some(crate::BatchShape::Native))).unwrap(), None);
        assert_eq!(other.state_bound(|| Err(error.clone())).unwrap_err(), error);
        assert_eq!(other.state_bound(|| Ok(0)).unwrap_err(), error);
    }
}
