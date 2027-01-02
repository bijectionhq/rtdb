#[path = "compiled_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod compiled_step;
use compiled_step::{self as step, ReadRequirement};

use std::sync::{Arc, OnceLock};

use rtdb_plan::{Expr, PhysicalNode, Relation, RelationNode, Schema, TableBinding};
use rtdb_value::error::Result;

use super::row_batch_policy::RowBatchPolicy;

/// Per-plan cached facts and allocation bound for a prepared query.
///
/// The session plan cache owns retention of compiled plans; `CompiledQuery` holds no
/// inner LRU cache of its own.
#[derive(Default)]
pub struct CompiledQuery {
    allocation_bound: OnceLock<usize>,
    pub(super) declarations: OnceLock<super::runtime_schema::ParameterDeclarations>,
    pub(super) field_checks: super::runtime_schema::FieldChecks,
    pub(super) emitted: super::runtime_schema::EmittedCache,
    reads: OnceLock<PlanReads>,
    parameter_projection: OnceLock<Option<ParameterProjection>>,
    row_batches: OnceLock<RowBatchPolicy>,
}

impl CompiledQuery {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn reads(&self, physical: &PhysicalNode) -> &PlanReads {
        self.reads.get_or_init(|| PlanReads::of(physical))
    }

    pub(crate) fn parameter_projection(&self, relation: &Relation) -> Option<&ParameterProjection> {
        self.parameter_projection.get_or_init(|| ParameterProjection::of(relation)).as_ref()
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
}

/// An argument slot for each output that can use its input array.
/// A computed expression in any layer must still run even when every final output is a copy.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ParameterProjection {
    Direct(Box<[usize]>),
    Computed(Box<[Option<usize>]>),
}

impl ParameterProjection {
    fn of(root: &Relation) -> Option<Self> {
        let computed = Self::needs_computation(root)?;
        let sources = (0..root.schema().len()).map(|slot| Self::resolve(root, slot));
        if computed { Some(Self::Computed(sources.collect())) }
        else { sources.collect::<Option<_>>().map(Self::Direct) }
    }

    fn needs_computation(mut layer: &Relation) -> Option<bool> {
        let mut computed = false;
        let mut check = |expr: &Expr| {
            computed |= Self::computed_expression(expr)?;
            Some(())
        };
        loop {
            match layer.node() {
                RelationNode::Values { rows } => {
                    let [row] = rows.as_slice() else { return None; };
                    row.iter().try_for_each(check)?;
                    return Some(computed);
                }
                RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } => {
                    expressions.iter().try_for_each(|named| check(&named.expr))?;
                    layer = input;
                }
                _ => return None,
            }
        }
    }

    fn computed_expression(expr: &Expr) -> Option<bool> {
        if matches!(expr, Expr::Parameter { .. } | Expr::Column { .. }) { return Some(false); }
        // A layout mismatch can still hand the row to the ordinary plan after evaluation.
        stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || {
            (rtdb_eval::is_compute_expr(expr) && !expr.is_volatile()).then_some(true)
        })
    }

    fn source_at(layer: &Relation, slot: usize) -> Option<(&Expr, Option<&Relation>)> {
        match layer.node() {
            RelationNode::Values { rows } => Some((rows.first()?.get(slot)?, None)),
            RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } => {
                Some((&expressions.get(slot)?.expr, Some(input.as_ref())))
            }
            _ => None,
        }
    }

    fn resolve(mut layer: &Relation, mut slot: usize) -> Option<usize> {
        loop {
            let (expr, input) = Self::source_at(layer, slot)?;
            match expr {
                Expr::Parameter { index, .. } => return Some(*index),
                Expr::Column { id, .. } => {
                    layer = input?;
                    slot = column_slot(layer.schema(), slot, *id)?;
                }
                _ => return None,
            }
        }
    }

    pub(crate) fn argument(&self, position: usize) -> Option<usize> {
        match self {
            Self::Direct(slots) => slots.get(position).copied(),
            Self::Computed(slots) => slots.get(position).copied().flatten(),
        }
    }
}

fn column_slot(schema: &Schema, index: usize, id: rtdb_plan::ColumnId) -> Option<usize> {
    if schema.fields().get(index).is_some_and(|field| field.id == id) { Some(index) }
    else { schema.position(id) }
}

/// Keep the first scan of each distinct binding in written order.
/// The plan already owns the scan and its column definitions.
pub(crate) struct PlanReads {
    scans: Box<[Arc<Relation>]>,
    index_claims: bool,
    requirement: ReadRequirement,
}

fn scan_table(relation: &Relation) -> Option<&TableBinding> {
    match relation.node() {
        RelationNode::Scan(scan) => Some(&scan.table),
        _ => None,
    }
}

impl ReadRequirement {
    fn expression(expr: &Expr) -> Self {
        match expr {
            Expr::Call { dispatch, .. } => Self::call(dispatch),
            Expr::Cast { plan, .. } if plan.requires_catalog_claim() => Self::Catalog,
            _ => Self::ScanKeys,
        }
    }

    fn call(dispatch: &rtdb_plan::ComputeDispatch) -> Self {
        use rtdb_lang::Volatility;
        use rtdb_plan::ScalarId;
        match (dispatch.scalar_id(), dispatch.volatility()) {
            (ScalarId::SearchScore, _) => Self::SearchScore,
            (_, Volatility::Immutable) => Self::ScanKeys,
            // These stable functions read the statement instant or zone. Their arguments
            // contribute their own requirements as the expression visitor descends.
            (ScalarId::CurrentTimestamp | ScalarId::CurrentDate | ScalarId::CurrentTime | ScalarId::CurrentTimezone
                | ScalarId::LocalDate | ScalarId::LocalTime | ScalarId::LocalTimestamp | ScalarId::DateTrunc
                | ScalarId::Extract | ScalarId::SqlSecond | ScalarId::SqlEpoch | ScalarId::Age | ScalarId::RangeBins,
                Volatility::Stable) => Self::ScanKeys,
            _ => Self::Catalog,
        }
    }

    fn include(&mut self, relation: &Relation) {
        if matches!(relation.node(), RelationNode::Apply { .. } | RelationNode::Mark { .. }) {
            *self = (*self).max(Self::Database);
        }
        relation.for_each_expression(|expr| {
            if *self != Self::SearchScore {
                expr.visit(&mut |node| *self = (*self).max(Self::expression(node)));
            }
        });
    }
}

impl PlanReads {
    fn of(physical: &PhysicalNode) -> Self {
        let mut scans = Vec::<Arc<Relation>>::new();
        let mut index_claims = false;
        let mut requirement = ReadRequirement::ScanKeys;
        let mut pending = vec![physical];
        while let Some(node) = pending.pop() {
            requirement.include(node.logical());
            if let RelationNode::Scan(scan) = node.logical().node() {
                index_claims |= !scan.access.is_plain();
                Self::retain_scan(&mut scans, node.logical(), &scan.table);
            }
            pending.extend(node.children().iter().rev().map(Arc::as_ref));
        }
        Self { scans: scans.into_boxed_slice(), index_claims, requirement }
    }

    fn retain_scan(scans: &mut Vec<Arc<Relation>>, relation: &Arc<Relation>, table: &TableBinding) {
        if !scans.iter().any(|held| scan_table(held) == Some(table)) {
            scans.push(Arc::clone(relation));
        }
    }

    pub(crate) fn has_tables(&self) -> bool { !self.scans.is_empty() }

    pub(crate) fn has_index_claims(&self) -> bool { self.index_claims }

    pub(crate) fn has_search_score(&self) -> bool { self.requirement == ReadRequirement::SearchScore }

    pub(crate) fn reads_database(&self, track_catalog: bool) -> bool {
        step::reads_database(self.requirement, track_catalog)
    }

    pub(crate) fn scan_bindings(&self) -> impl Iterator<Item = &TableBinding> {
        self.scans.iter().filter_map(|scan| scan_table(scan))
    }

    pub(crate) fn tables(&self) -> TableRefs<'_> {
        let mut tables = self.scan_bindings();
        let Some(first) = tables.next() else { return TableRefs::Empty; };
        let Some(second) = tables.next() else { return TableRefs::One([first]); };
        if self.scans.len() == 2 { return TableRefs::Pair([first, second]); }
        let mut all = Vec::with_capacity(self.scans.len());
        all.extend([first, second]);
        all.extend(tables);
        TableRefs::Many(all)
    }
}

/// One statement's borrowed view, kept inline for scans and two-table joins.
pub(crate) enum TableRefs<'a> {
    Empty,
    One([&'a TableBinding; 1]),
    Pair([&'a TableBinding; 2]),
    Many(Vec<&'a TableBinding>),
}

impl<'a> TableRefs<'a> {
    pub(crate) fn as_slice(&self) -> &[&'a TableBinding] {
        match self {
            Self::Empty => &[],
            Self::One(one) => one,
            Self::Pair(pair) => pair,
            Self::Many(many) => many,
        }
    }
}

/// What building one emitted node's operator decides from the plan and its types alone, decided once per node.
#[derive(Default)]
pub struct Operators {
    shape: OnceLock<Result<Option<super::BatchShape>>>,
    state_bound: OnceLock<Result<usize>>,
    template: OnceLock<Arc<OperatorTemplate>>,
}

impl Operators {
    pub fn shape(&self, derive: impl FnOnce() -> Result<Option<super::BatchShape>>) -> Result<Option<super::BatchShape>> {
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
    Filter(StackedFilters),
    Project(ProjectionTemplate),
    Other,
}

/// An extension can keep its input slots and bind only its computed suffix.
#[derive(Debug, PartialEq)]
pub enum ProjectionTemplate {
    Positions(Arc<[usize]>),
    Expressions(Projections),
    Append(Projections),
}

impl ProjectionTemplate {
    pub(crate) fn bind(schema: &Schema, expressions: &[rtdb_plan::NamedExpr]) -> Result<Self> {
        let positions = expressions.iter().enumerate().map(|(index, named)| {
            let id = named.expr.direct_column_id()?;
            column_slot(schema, index, id)
        }).collect::<Option<Arc<[usize]>>>();
        if let Some(positions) = positions { return Ok(Self::Positions(positions)); }
        let expressions = expressions.iter().map(|named| named.expr.clone()).collect();
        Projections::new(Arc::new(schema.clone()), expressions).map(Self::Expressions)
    }

    /// The leading columns that can pass through without evaluating a scalar.
    pub(super) fn copyable_prefix(schema: &Schema) -> usize {
        schema.fields().iter().take_while(|field| {
            rtdb_columnar::plain_scalar(&field.data_type).is_some_and(rtdb_columnar::copyable)
        }).count()
    }

    pub(crate) fn bind_extension(schema: &Schema, expressions: &[rtdb_plan::NamedExpr]) -> Result<Self> {
        if Self::copyable_prefix(schema) == schema.len() {
            if expressions.iter().all(rtdb_plan::NamedExpr::is_positional) {
                let aliases = expressions.iter().enumerate().map(|(index, named)| {
                    column_slot(schema, index, named.expr.direct_column_id()?)
                });
                if let Some(positions) = (0..schema.len()).map(Some).chain(aliases).collect::<Option<Arc<[usize]>>>() {
                    return Ok(Self::Positions(positions));
                }
            }
            let suffix = expressions.iter().map(|named| named.expr.clone()).collect();
            return Projections::new(Arc::new(schema.clone()), suffix).map(Self::Append);
        }
        // A column whose representation needs admission must still be evaluated before the suffix.
        let projections = schema.fields().iter().map(rtdb_plan::Field::expression)
            .chain(expressions.iter().map(|named| named.expr.clone())).collect();
        Projections::new(Arc::new(schema.clone()), projections).map(Self::Expressions)
    }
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

/// Predicates in evaluation order and the local allocation bounds of the lower filters in nesting order.
#[derive(Debug, PartialEq)]
pub struct StackedFilters { pub predicates: Predicates, pub bounds: Vec<usize> }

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
    use super::super::runtime_schema::EmittedRelation;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_plan::{ColumnId, EmissionMode, Field};
    use rtdb_storage_encoding::logical::LogicalType as L;
    use rtdb_storage_encoding::logical::ScalarType;

    use super::*;

    fn parameter_values(ty: L) -> Arc<Relation> {
        let field = Field { id: ColumnId(0), name: "a".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: ty.clone() };
        let parameter = Expr::Parameter { index: 0, data_type: ty };
        Arc::new(Relation::new(Schema::new(vec![field]).unwrap(), RelationNode::Values { rows: vec![vec![parameter]] }).unwrap())
    }

    #[test]
    fn plan_reads_preserve_catalog_sensitive_claims_and_find_scores_below_an_apply() -> Result<()> {
        use rtdb_plan::{ApplyKind, CastTarget, NamedExpr, ScalarId, UnaryOp};
        use rtdb_storage_encoding::logical::TimeUnit;
        use rtdb_storage_encoding::value::Value;
        let text = || Expr::Literal(Value::Utf8("search".into()));
        let instant = CastTarget::fixed(L::Scalar(ScalarType::Timestamp {
            unit: TimeUnit::Microsecond, timezone: Some("UTC".into()),
        }));
        let day = Expr::Parameter { index: 0, data_type: L::Scalar(ScalarType::DateDay).maybe() };
        let bound = Expr::cast(day, instant.clone())?;
        assert!(matches!(&bound, Expr::Cast { plan, .. } if plan.volatility() == rtdb_lang::Volatility::Stable));
        let name = Expr::cast(Expr::Literal(Value::RegClass(1)), CastTarget::SqlText)?;
        let timestamp = Expr::Literal(Value::instant(0, TimeUnit::Microsecond, "UTC"));
        let truncate = |expr| Expr::call(ScalarId::DateTrunc, vec![Expr::Literal(Value::Utf8("day".into())), expr]);
        for (expr, tracks_catalog, scored) in [
            (bound, false, false),
            (Expr::cast(text(), CastTarget::RegClass)?, true, false),
            (Expr::cast(text(), CastTarget::RegProc)?, true, false),
            (Expr::cast(Expr::Literal(Value::RegProc(1)), CastTarget::SqlText)?, true, false),
            (truncate(Expr::cast(name, instant)?)?, true, false),
            (truncate(timestamp.clone())?, false, false),
            (Expr::cast(timestamp, CastTarget::SqlText)?, false, false),
            (Expr::call(ScalarId::CurrentTimestamp, vec![])?, false, false),
            (Expr::call(ScalarId::CurrentDate, vec![])?, false, false),
            (Expr::call(ScalarId::CurrentTime, vec![])?, false, false),
            (Expr::call(ScalarId::CurrentTimezone, vec![])?, false, false),
            (Expr::call(ScalarId::LocalDate, vec![])?, false, false),
            (Expr::call(ScalarId::LocalTime, vec![])?, false, false),
            (Expr::call(ScalarId::LocalTimestamp, vec![])?, false, false),
            (Expr::call(ScalarId::CurrentUser, vec![])?, true, false),
            (Expr::call(ScalarId::Random, vec![])?, true, false),
            (Expr::call(ScalarId::SearchScore, vec![text(), text()])?, true, true),
        ] {
            let expr = Expr::unary(UnaryOp::IsNull, expr);
            let field = Field { id: ColumnId(1), name: "test".into(), qualifier: None, qualified_only: false,
                unnamed: false, data_type: expr.data_type() };
            let input = Arc::new(Relation::unit());
            let dependent = Arc::new(Arc::clone(&input).project(vec![NamedExpr { field, expr }])?);
            let kind = ApplyKind::Inner;
            let schema = kind.result_schema(input.schema(), dependent.schema(), None)?;
            let apply = Relation::new(schema, RelationNode::Apply {
                input, dependent: Arc::clone(&dependent), kind, arguments: vec![], output: None,
            })?;
            for (root, whole, transaction) in [(dependent, scored, tracks_catalog), (Arc::new(apply), true, true)] {
                let physical = PhysicalNode::lower(root);
                let compiled = CompiledQuery::new();
                let reads = compiled.reads(&physical);
                assert_eq!(reads.reads_database(true), transaction);
                assert_eq!(reads.reads_database(false), whole);
                assert_eq!(reads.has_search_score(), scored);
                assert_eq!(reads.has_search_score(), crate::text_score_admission::has_search_score(physical.logical()));
            }
        }
        Ok(())
    }

    #[test]
    fn positional_templates_need_no_programs_and_missing_columns_still_fail_to_bind() {
        let field = |id| Field {
            id: ColumnId(id), name: format!("c{id}"), qualifier: None, qualified_only: false, unnamed: false,
            data_type: L::Scalar(ScalarType::I64),
        };
        let schema = Schema::new(vec![field(42), field(9), field(55)]).unwrap();
        let copy = |id, from| rtdb_plan::NamedExpr { field: field(id), expr: field(from).expression() };
        for (columns, slots) in [
            (vec![], vec![]),
            (vec![copy(0, 42), copy(1, 9), copy(2, 55)], vec![0, 1, 2]),
            (vec![copy(0, 55), copy(1, 42), copy(2, 55), copy(3, 42)], vec![2, 0, 2, 0]),
        ] {
            assert_eq!(ProjectionTemplate::bind(&schema, &columns).unwrap(), ProjectionTemplate::Positions(slots.into()));
        }
        let aliases = [copy(0, 55), copy(1, 42), copy(2, 55)];
        assert_eq!(ProjectionTemplate::bind_extension(&schema, &aliases).unwrap(), ProjectionTemplate::Positions(Arc::from([0, 1, 2, 2, 0, 2])));
        let literal = rtdb_plan::NamedExpr { field: field(1), expr: Expr::Literal(rtdb_storage_encoding::value::Value::I64(1)) };
        let template = ProjectionTemplate::bind_extension(&schema, std::slice::from_ref(&literal)).unwrap();
        let ProjectionTemplate::Append(suffix) = template else { panic!() };
        assert_eq!(suffix.programs.len(), 1);
        assert_eq!(suffix.schema.as_ref(), &schema);
        let checked = Schema::new(vec![Field { data_type: L::Scalar(ScalarType::Uri), ..field(55) }]).unwrap();
        let template = ProjectionTemplate::bind_extension(&checked, &[copy(0, 55)]).unwrap();
        let ProjectionTemplate::Expressions(projections) = template else { panic!() };
        assert_eq!(projections.programs.len(), 2);
        let template = ProjectionTemplate::bind(&schema, &[copy(0, 42), literal]).unwrap();
        let ProjectionTemplate::Expressions(projections) = template else { panic!() };
        assert_eq!(projections.programs.len(), 2);
        let missing = copy(0, 0);
        let error = rtdb_eval::Program::bind_builtin(&missing.expr, &schema).unwrap_err();
        assert_eq!(ProjectionTemplate::bind_extension(&schema, std::slice::from_ref(&missing)).unwrap_err(), error);
        assert_eq!(ProjectionTemplate::bind(&schema, &[missing]).unwrap_err(), error);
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
        assert_eq!(compiled.allocation_bound.get().copied(), Some(rtdb_plan::relation_allocation_bound(physical.logical()).unwrap()));
        assert!(query.used_bytes() > 0);
        let small = MemoryBudget::new(query.used_bytes() - 1);
        assert!(compiled.emit(&physical, &integers, &small, EmissionMode::Execution).is_err());
        assert!(compiled.emit_schema(&physical, &integers, &small, EmissionMode::ArrowFields).is_err());
        assert_eq!(small.used_bytes(), 0);
        for (types, mode) in [(&texts, EmissionMode::Execution), (&integers, EmissionMode::ArrowFields)] {
            let emitted = compiled.emit(&physical, types, &query, mode).unwrap();
            let fresh = EmittedRelation::emit(Arc::clone(&physical), types, &query, mode).unwrap();
            assert_eq!(emitted.schema(), fresh.schema());
            let fields_only = MemoryBudget::new(1 << 24);
            let schema = compiled.emit_schema(&physical, types, &fields_only, mode).unwrap();
            assert_eq!(schema.schema(), emitted.schema());
            assert!(fields_only.used_bytes() > 0);
            drop(schema);
            assert_eq!(fields_only.used_bytes(), 0);
        }
        let template = first.operators().template(|| Ok(OperatorTemplate::Other)).unwrap();
        let again = first.operators().template(|| panic!("template is built once per emission")).unwrap();
        assert!(Arc::ptr_eq(&template, &again));
        drop((template, again, first));
        assert_eq!(query.used_bytes(), 0);
    }

    #[test]
    fn a_query_collects_both_parameter_modes_once_without_filling_unmentioned_slots() {
        let ty = L::Scalar(ScalarType::U32);
        let relation = parameter_values(ty.clone());
        let compiled = CompiledQuery::new();
        let empty = compiled.declared(&relation, 0);
        assert!(empty.declared_field_types(&[], EmissionMode::Execution).is_empty());
        assert!(compiled.declarations.get().is_none());
        let first = compiled.declared(&relation, 1);
        for width in [1, 3, 2] {
            let declarations = compiled.declared(&relation, width);
            assert!(std::ptr::eq(first, declarations));
            let fields = vec![L::Scalar(ScalarType::Utf8); width];
            for mode in [EmissionMode::ArrowFields, EmissionMode::Execution] {
                let expected = fields.iter().enumerate().map(|(index, field)| mode.field_type(if index == 0 { &ty } else { field })).collect::<Vec<_>>();
                assert_eq!(declarations.declared_field_types(&fields, mode), expected);
            }
        }
    }

    #[test]
    fn parameter_projections_keep_permutations_and_reached_computations_per_plan() -> Result<()> {
        use rtdb_plan::NamedExpr;
        use rtdb_storage_encoding::value::Value;
        let input = parameter_values(L::Scalar(ScalarType::I64));
        let field = &input.schema().fields()[0];
        let named = |id, expr| NamedExpr { field: Field { id: ColumnId(id), ..field.clone() }, expr };
        let reordered = Arc::new(Arc::clone(&input).project(vec![
            named(1, Expr::Parameter { index: 3, data_type: field.data_type.clone() }),
            named(2, field.expression()),
        ])?);
        let source = &reordered.schema().fields()[0];
        let direct = Arc::clone(&reordered).project(vec![
            named(3, reordered.schema().fields()[1].expression()), named(4, source.expression()), named(5, source.expression()),
        ])?;
        let mixed = Arc::new(Arc::clone(&reordered).project(vec![
            named(6, Expr::Literal(Value::I64(5))), named(7, source.expression()),
        ])?);
        let outer = Arc::clone(&mixed).project(vec![named(8, mixed.schema().fields()[1].expression())])?;
        let first = CompiledQuery::new();
        let other = CompiledQuery::new();
        let copies = first.parameter_projection(&direct).unwrap();
        assert_eq!(copies, &ParameterProjection::Direct(Box::new([0, 3, 3])));
        assert!(std::ptr::eq(copies, first.parameter_projection(&direct).unwrap()));
        assert_eq!(ParameterProjection::of(&mixed), Some(ParameterProjection::Computed(Box::new([None, Some(3)]))));
        assert_eq!(other.parameter_projection(&outer), Some(&ParameterProjection::Computed(Box::new([Some(3)]))));
        assert_eq!(copies.argument(2), Some(3));
        Ok(())
    }

    #[test]
    fn decided_shapes_and_bounds_replay_their_errors() {
        let operators = Operators::default();
        let error = super::super::invalid(rtdb_value::error::Code::new("rtdb.query/runtime-plan", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "Runtime relation child is absent");
        assert_eq!(operators.shape(|| Err(error.clone())).unwrap_err(), error);
        assert_eq!(operators.shape(|| Ok(Some(super::super::BatchShape::Projected))).unwrap_err(), error);
        assert_eq!(operators.state_bound(|| Ok(7)).unwrap(), 7);
        assert_eq!(operators.state_bound(|| Ok(8)).unwrap(), 7);

        let other = Operators::default();
        assert_eq!(other.shape(|| Ok(None)).unwrap(), None);
        assert_eq!(other.shape(|| Ok(Some(super::super::BatchShape::Native))).unwrap(), None);
        assert_eq!(other.state_bound(|| Err(error.clone())).unwrap_err(), error);
        assert_eq!(other.state_bound(|| Ok(0)).unwrap_err(), error);
    }
}
