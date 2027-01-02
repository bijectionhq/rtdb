use rtdb_plan::EmissionMode;
use std::{cell::Cell, collections::BTreeMap, sync::{Arc, OnceLock, Weak}};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, PhysicalNode, Relation, RelationNode, Schema, UnaryOp};
use {rtdb_storage_encoding::logical::{LogicalType as L, ScalarType}, rtdb_value::error::Result};

use rtdb_plan::{SchemaAppend, SchemaDependent, SchemaMap, SchemaPair, SchemaRule, SchemaSource};
use super::invalid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod schema_step;
use schema_step::{BinaryRule, EmittedNode, OperandCheck, SourceRule, UnaryRule};

impl super::compiled::CompiledQuery {
    /// Arrow field and execution declarations follow the same scopes. Collect them once per plan, independent of the supplied row.
    pub(crate) fn declared(&self, relation: &Relation, width: usize) -> &ParameterDeclarations {
        static EMPTY: ParameterDeclarations = ParameterDeclarations(Vec::new());
        if !super::compiled::compiled_step::has_parameters(width) { return &EMPTY; }
        self.declarations.get_or_init(|| declared_parameter_types(relation))
    }

    /// Emits `physical` for `parameters` in `mode`, charged to `memory`.
    pub fn emit(&self, physical: &Arc<PhysicalNode>, parameters: &[L], memory: &Arc<MemoryBudget>,
        mode: EmissionMode) -> Result<Arc<EmittedRelation>> {
        let reservation = reserve_emission(self.allocation_bound(physical.logical())?, parameters, memory)?;
        let core = self.emitted.resolve(physical, parameters, &reservation, mode)?;
        Ok(Arc::new(EmittedRelation { core, reservation }))
    }

    /// Validate every node in the same scope as execution, retaining only the requested fields.
    pub(crate) fn emit_schema(&self, physical: &Arc<PhysicalNode>, parameters: &[L], memory: &Arc<MemoryBudget>,
        mode: EmissionMode) -> Result<Arc<RuntimeSchema>> {
        let reservation = reserve_emission(self.allocation_bound(physical.logical())?, parameters, memory)?;
        let schema = self.field_checks.resolve(physical, parameters, &reservation, mode)?;
        Ok(Arc::new(RuntimeSchema { schema, _reservation: reservation }))
    }
}

/// One successful check per mode, with no row, catalog or execution charge retained.
#[derive(Default)]
pub(super) struct FieldChecks {
    arrow: OnceLock<DeclaredFields>,
    execution: OnceLock<DeclaredFields>,
}

struct DeclaredFields {
    root: Weak<PhysicalNode>,
    inputs: FieldSignature,
    schema: Arc<Schema>,
}

/// Charge-free emitted execution tree cached on [`super::compiled::CompiledQuery`] so repeated
/// prepared executions share compiled [`super::compiled::Operators`] without retaining any query
/// reservation.
#[derive(Default)]
pub(super) struct EmittedCache {
    execution: OnceLock<CachedEmitted>,
}

struct CachedEmitted {
    root: Weak<PhysicalNode>,
    inputs: FieldSignature,
    core: Arc<EmittedCore>,
}

impl EmittedCache {
    fn resolve(
        &self, physical: &Arc<PhysicalNode>, parameters: &[L], reservation: &Arc<MemoryReservation>, mode: EmissionMode,
    ) -> Result<Arc<EmittedCore>> {
        if mode != EmissionMode::Execution {
            return emit_in(physical, parameters, reservation, mode, &Cell::new(false));
        }
        let signature = FieldChecks::signature(parameters);
        if let Some(cached) = self.execution.get()
            && cached.root.as_ptr() == Arc::as_ptr(physical)
            && signature.as_ref() == Some(&cached.inputs)
        {
            return Ok(Arc::clone(&cached.core));
        }
        let extra_charge = Cell::new(false);
        let core: Arc<EmittedCore> = emit_in(physical, parameters, reservation, mode, &extra_charge)?;
        if !extra_charge.get() && let Some(inputs) = signature {
            let _ = self.execution.set(CachedEmitted {
                root: Arc::downgrade(physical),
                inputs,
                core: Arc::clone(&core),
            });
        }
        Ok(core)
    }
}

// Keep short scalar signatures inline. In particular a time zone string belongs to the caller.
type FieldSignature = [FieldArgument; 4];

#[derive(PartialEq, Eq)]
enum FieldArgument {
    Absent,
    Null,
    Scalar { ty: ScalarType, nullable: bool },
}

impl FieldChecks {
    fn signature(parameters: &[L]) -> Option<FieldSignature> {
        let mut inputs: FieldSignature = std::array::from_fn(|_| FieldArgument::Absent);
        for (slot, parameter) in inputs.get_mut(..parameters.len())?.iter_mut().zip(parameters) {
            *slot = if matches!(parameter, L::Null) {
                FieldArgument::Null
            } else {
                let ty = rtdb_columnar::plain_scalar(parameter)?;
                if matches!(ty, ScalarType::Timestamp { timezone: Some(_), .. }) { return None; }
                FieldArgument::Scalar { ty: ty.clone(), nullable: parameter.nullable() }
            };
        }
        Some(inputs)
    }

    fn resolve(
        &self, physical: &Arc<PhysicalNode>, parameters: &[L], reservation: &Arc<MemoryReservation>, mode: EmissionMode,
    ) -> Result<Arc<Schema>> {
        let slot = match mode { EmissionMode::ArrowFields => &self.arrow, EmissionMode::Execution => &self.execution };
        let signature = Self::signature(parameters);
        if let Some(checked) = slot.get()
            && checked.root.as_ptr() == Arc::as_ptr(physical)
            && signature.as_ref() == Some(&checked.inputs)
        {
            return Ok(Arc::clone(&checked.schema));
        }
        let extra_charge = Cell::new(false);
        let schema: Schema = emit_in(physical, parameters, reservation, mode, &extra_charge)?;
        let schema = Arc::new(schema);
        // Equal logical types do not guarantee identical Arrow field order.
        if !extra_charge.get() && std::ptr::eq(schema.fields(), physical.schema().fields())
            && let Some(inputs) = signature
        {
            slot.get_or_init(|| DeclaredFields { root: Arc::downgrade(physical), inputs, schema: Arc::clone(&schema) });
        }
        Ok(schema)
    }
}

#[cfg(test)]
fn parameter_types(relation: &Relation, values: &[rtdb_storage_encoding::value::Value], mode: EmissionMode) -> Vec<L> {
    declared_parameter_types(relation).declared_value_types(values, mode)
}

/// Sorted by external slot. The plan pays for its typed occurrences, never for a gap in their numbering.
pub(crate) struct ParameterDeclarations(Vec<DeclaredParameter>);

struct DeclaredParameter {
    index: usize,
    fields: L,
    execution: L,
}

impl ParameterDeclarations {
    fn resolve<T>(&self, inputs: &[T], mode: EmissionMode, mut resolve: impl FnMut(Option<&L>, &T) -> L) -> Vec<L> {
        let mut declarations = self.0.iter().peekable();
        inputs.iter().enumerate().map(|(index, input)| {
            let declared = declarations.next_if(|slot| slot.index == index).map(|slot| match mode {
                EmissionMode::ArrowFields => &slot.fields,
                EmissionMode::Execution => &slot.execution,
            });
            resolve(declared, input)
        }).collect()
    }

    /// A null outside the declaration takes its own type.
    pub(crate) fn declared_value_types(&self, values: &[rtdb_storage_encoding::value::Value], mode: EmissionMode) -> Vec<L> {
        self.resolve(values, mode, |declared, value| {
            let declaration = declared.map(|ty| (ty, ty.nullable()));
            schema_step::value_type_step(declaration, matches!(value, rtdb_storage_encoding::value::Value::Null), L::clone, || value.logical_type())
        })
    }

    pub(crate) fn declared_field_types(&self, fields: &[L], mode: EmissionMode) -> Vec<L> {
        self.resolve(fields, mode, |declared, field| {
            schema_step::resolved_type(declared.cloned(), || mode.field_type(field))
        })
    }
}

fn declared_parameter_types(relation: &Relation) -> ParameterDeclarations {
    fn collect(relation: &Relation, declarations: &mut BTreeMap<usize, [Option<L>; 2]>, local: &mut Vec<usize>) {
        relation.for_each_expression(|expression| {
            expression.visit(&mut |expression| {
                if let Expr::Parameter { index, data_type } = expression {
                    let shadowed = local.contains(index);
                    let slots = declarations.entry(*index).or_default();
                    for (position, mode) in [EmissionMode::ArrowFields, EmissionMode::Execution].into_iter().enumerate() {
                        schema_step::declare_step(
                            slots, position, shadowed, matches!(data_type, L::Nothing | L::Null),
                            || mode.field_type(data_type), |prior, next| L::join_all(&[prior, next]),
                        );
                    }
                }
            });
        });
        if let RelationNode::Apply { input, dependent, arguments, .. } | RelationNode::Mark { input, dependent, arguments, .. } = relation.node() {
            collect(input, declarations, local);
            let outer = local.len();
            local.extend(arguments.iter().map(|(index, _)| *index));
            collect(dependent, declarations, local);
            local.truncate(outer);
        } else {
            relation.for_each_child(|child| collect(child, declarations, local));
        }
    }
    let mut declarations = BTreeMap::new();
    collect(relation, &mut declarations, &mut Vec::new());
    ParameterDeclarations(declarations.into_iter().filter_map(|(index, [fields, execution])| {
        Some(DeclaredParameter { index, fields: fields?, execution: execution? })
    }).collect())
}

/// Result fields emitted from the plan and retained with their memory reservation.
pub struct RuntimeSchema { schema: Arc<Schema>, _reservation: Arc<MemoryReservation> }

#[derive(Clone, Copy)]
struct Emitter<'a> {
    mode: EmissionMode,
    parameters: &'a [L],
    locals: &'a BTreeMap<usize, L>,
    outer: &'a [Schema],
    reservation: &'a Arc<MemoryReservation>,
    extra_charge: &'a Cell<bool>,
}

struct EmittedCore {
    physical: Arc<PhysicalNode>,
    schema: Arc<Schema>,
    node: EmittedNode<Arc<EmittedCore>, Vec<super::AggregateTypes>>,
    operators: super::compiled::Operators,
}

pub struct EmittedRelation {
    core: Arc<EmittedCore>,
    reservation: Arc<MemoryReservation>,
}

impl EmittedRelation {
    pub fn schema(&self) -> &Schema { &self.core.schema }
    pub fn output(&self) -> Arc<RuntimeSchema> {
        Arc::new(RuntimeSchema { schema: Arc::clone(&self.core.schema), _reservation: Arc::clone(&self.reservation) })
    }
    pub fn physical(&self) -> &Arc<PhysicalNode> { &self.core.physical }
    pub fn relation(&self) -> &Arc<Relation> { self.core.physical.logical() }
    pub fn child(&self, index: usize) -> Result<Arc<Self>> {
        let child = schema_step::child_step(&self.core.node, index)
            .ok_or_else(|| invalid(super::errors::RUNTIME_PLAN, "Runtime relation child is absent"))?;
        Ok(Arc::new(Self { core: Arc::clone(child), reservation: Arc::clone(&self.reservation) }))
    }
    pub fn aggregates(&self) -> Result<&[super::AggregateTypes]> {
        schema_step::aggregate_step(&self.core.node).map(Vec::as_slice)
            .ok_or_else(|| invalid(super::errors::RUNTIME_PLAN, "Runtime relation is not an aggregate"))
    }
    pub fn operators(&self) -> &super::compiled::Operators { &self.core.operators }
}

impl EmittedRelation {
    pub fn derive(relation: Arc<Relation>, parameters: &[L], memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::emit(PhysicalNode::lower(relation), parameters, memory, EmissionMode::Execution)
    }

    pub fn emit(physical: Arc<PhysicalNode>, parameters: &[L], memory: &Arc<MemoryBudget>, mode: EmissionMode) -> Result<Arc<Self>> {
        let reservation = reserve_emission(rtdb_plan::relation_allocation_bound(physical.logical())?, parameters, memory)?;
        let core: Arc<EmittedCore> = emit_in(&physical, parameters, &reservation, mode, &Cell::new(false))?;
        Ok(Arc::new(Self { core, reservation }))
    }
}

fn reserve_emission(relation_bytes: usize, parameters: &[L], memory: &Arc<MemoryBudget>) -> Result<Arc<MemoryReservation>> {
    let bound = parameters.iter().try_fold(relation_bytes, |bytes, ty| {
        schema_step::with_parameter(bytes, ty.retained_bytes()?)
            .ok_or_else(|| invalid(super::errors::RUNTIME_SCHEMA_SIZE, "Runtime schema allocation exceeds addressable memory"))
    })?;
    memory.reserve(bound)
}

fn emit_in<T: EmissionOutput>(
    physical: &Arc<PhysicalNode>, parameters: &[L], reservation: &Arc<MemoryReservation>, mode: EmissionMode,
    extra_charge: &Cell<bool>,
) -> Result<T> {
    relation_types(physical, &Emitter { mode, parameters, locals: &BTreeMap::new(), outer: &[], reservation, extra_charge })
}

impl RuntimeSchema {
    pub fn fixed(schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let reservation = memory.reserve(rtdb_plan::schema_allocation_bound(schema)?)?;
        Ok(Arc::new(Self { schema: Arc::new(schema.clone()), _reservation: reservation }))
    }
    pub fn schema(&self) -> &Schema { &self.schema }
}

fn field_type(field: &Field, data_type: L) -> Field { let mut field = field.clone(); field.data_type = data_type; field }

/// The schema rules are common to both consumers.
/// Only an executable plan needs to keep the child nodes, reduction types and operator slots.
trait EmissionOutput: Sized {
    type Aggregate;
    fn schema(&self) -> &Schema;
    fn retain_type(types: super::AggregateTypes) -> Self::Aggregate;
    fn finish(physical: &Arc<PhysicalNode>, schema: Schema, node: EmittedNode<Self, Vec<Self::Aggregate>>, emitter: &Emitter<'_>) -> Self;
}

impl EmissionOutput for Schema {
    type Aggregate = ();
    fn schema(&self) -> &Schema { self }
    fn retain_type(_: super::AggregateTypes) {}
    fn finish(_: &Arc<PhysicalNode>, schema: Schema, _: EmittedNode<Self, Vec<()>>, _: &Emitter<'_>) -> Self { schema }
}

impl EmissionOutput for Arc<EmittedCore> {
    type Aggregate = super::AggregateTypes;
    fn schema(&self) -> &Schema { &self.schema }
    fn retain_type(types: super::AggregateTypes) -> Self::Aggregate { types }
    fn finish(physical: &Arc<PhysicalNode>, schema: Schema, node: EmittedNode<Self, Vec<Self::Aggregate>>, _: &Emitter<'_>) -> Self {
        Arc::new(EmittedCore { physical: Arc::clone(physical), schema: Arc::new(schema), node, operators: Default::default() })
    }
}

fn relation_types<T: EmissionOutput>(physical: &Arc<PhysicalNode>, emitter: &Emitter<'_>) -> Result<T> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || relation_types_at(physical, emitter))
}

fn relation_types_at<T: EmissionOutput>(physical: &Arc<PhysicalNode>, emitter: &Emitter<'_>) -> Result<T> {
    let inputs = physical.children();
    let mut children = Vec::<T>::with_capacity(inputs.len());
    let mut aggregates = None;
    let absent = || invalid(super::errors::RUNTIME_PLAN, "Runtime relation child is absent");
    let mut child = || schema_step::emit_child_step(inputs, &mut children, |input| {
        let runtime = relation_types::<T>(input, emitter)?;
        let schema = runtime.schema().clone();
        Ok((runtime, schema))
    }, absent);
    let schema = match rtdb_plan::schema_step(physical.operator()) {
        SchemaRule::Source(source) => source_schema(source, physical.schema(), emitter)?,
        SchemaRule::Map(rule) => mapped_schema(rule, child()?, physical.schema(), emitter)?,
        SchemaRule::Append(rule) => appended_schema(rule, child()?, emitter)?,
        SchemaRule::Aggregate(groups, expressions) => schema_step::emit_aggregate_step(child(), &mut aggregates,
            |input| aggregate_schema::<T>(groups, expressions, &input, emitter))?,
        SchemaRule::Pair(rule) => pair_schema(rule, schema_step::emit_pair_step(child(), child)?, physical.schema(), emitter)?,
        SchemaRule::Dependent(arguments, rule) => {
            let dependent_relation = dependent_relation::<T>;
            let input = child()?;
            schema_step::emit_child_step(inputs, &mut children, |second| {
                let dependent = dependent_relation(second, emitter, &input, arguments);
                schema_step::dependent_output_step(input, dependent, |input, child| {
                    dependent_schema(rule, input, child.schema(), emitter)
                })
            }, absent)?
        }
    };
    let (schema, node) = schema_step::finish_emission_step(schema, schema_step::emitted_step(children, aggregates),
        || invalid(super::errors::RUNTIME_PLAN, "A physical node has more than two inputs"))?;
    Ok(T::finish(physical, schema, node, emitter))
}

fn dependent_relation<T: EmissionOutput>(
    second: &Arc<PhysicalNode>, emitter: &Emitter<'_>, input: &Schema, arguments: &[(usize, Expr)],
) -> Result<T> {
    let mut bound = emitter.locals.clone();
    rtdb_storage_encoding::walks::each(&mut bound, arguments.iter(), |bound, (index, expr)| -> Result<()> {
        bound.insert(*index, expression_type(expr, input, emitter)?);
        Ok(())
    })?;
    let scopes = schema_step::dependent_scopes(emitter.outer.to_vec(), input.clone());
    relation_types(second, &Emitter { locals: &bound, outer: &scopes, ..*emitter })
}

fn source_schema(
    source: SchemaSource<&Vec<Vec<Expr>>, &Vec<Vec<Vec<Expr>>>, &rtdb_plan::Scan, &Arc<rtdb_plan::MaterializedBinding>, &Expr, &Field>,
    declared: &Schema, emitter: &Emitter<'_>,
) -> Result<Schema> {
    match source {
        SchemaSource::Declared => Ok(declared.clone()),
        SchemaSource::Values(rows) => literal_schema(declared, std::slice::from_ref(rows), emitter),
        SchemaSource::Pages(pages) => literal_schema(declared, pages, emitter),
        SchemaSource::Scan(scan) => scan_schema(scan, declared, emitter),
        SchemaSource::Reference(binding) => relation_types(&PhysicalNode::lower(Arc::clone(&binding.relation)), emitter),
        SchemaSource::Elements(expr, element) => {
            let types = expression_type(expr, &Schema::default(), emitter)?.legs().into_iter().map(|ty| match ty.unencoded() {
                L::List { kind: rtdb_storage_encoding::logical::ListKind::List | rtdb_storage_encoding::logical::ListKind::Set | rtdb_storage_encoding::logical::ListKind::FixedSizeList(_), element } => *element,
                _ => L::Null,
            }).collect::<Vec<_>>();
            Schema::new(vec![field_type(element, L::join_all(&types))])
        }
    }
}

fn mapped_schema(
    rule: SchemaMap<&Vec<rtdb_plan::NamedExpr>, &Expr, &Vec<rtdb_plan::SortExpr>, ColumnId>,
    input: Schema, declared: &Schema, emitter: &Emitter<'_>,
) -> Result<Schema> {
    match rule {
        SchemaMap::Project(expressions, extend) => {
            // Validate every expression, but copy the fields only at the first changed type.
            // An EXTEND can also inherit a changed prefix without changing any expression.
            let prefix = if extend { input.len() } else { 0 };
            let copy_fields = || schema_step::projection_fields(
                extend, || input.fields().to_vec(), expressions.iter().map(|expr| expr.field.clone()).collect(),
            );
            let mut fields = (extend && declared.fields().get(..prefix) != Some(input.fields())).then(copy_fields);
            for (index, expr) in expressions.iter().enumerate() {
                let ty = expression_type(&expr.expr, &input, emitter)?;
                if ty == expr.field.data_type || ty == expr.expr.data_type() { continue; }
                fields.get_or_insert_with(copy_fields).get_mut(prefix + index)
                    .ok_or_else(|| invalid(super::errors::RUNTIME_PLAN, "Projection field is absent"))?.data_type = ty;
            }
            fields.map_or_else(|| Ok(declared.clone()), Schema::new)
        }
        SchemaMap::Filter(predicate) => {
            expression_type(predicate, &input, emitter)?;
            Ok(input)
        }
        SchemaMap::Sort(order_by) => {
            schema_step::check_inputs_step(order_by, |order| expression_type(&order.expr, &input, emitter).map(drop))?;
            Ok(input)
        }
        SchemaMap::Preserve => Ok(input),
        SchemaMap::Patch(document) => Schema::new(input.fields().iter().cloned().map(|mut field| {
            field.data_type = schema_step::null_extend(field.data_type, field.id == document, L::maybe);
            field
        }).collect()),
    }
}

fn appended_schema(
    rule: SchemaAppend<&Vec<rtdb_plan::WindowExpr>, &Vec<rtdb_plan::SortExpr>, &Field, &Vec<Expr>, &Expr, &Option<Field>>,
    input: Schema, emitter: &Emitter<'_>,
) -> Result<Schema> {
    let mut fields = input.fields().to_vec();
    match rule {
        SchemaAppend::Window(expressions, order_by) => {
            schema_step::check_inputs_step(order_by, |order| expression_type(&order.expr, &input, emitter).map(drop))?;
            for expr in expressions { fields.push(field_type(&expr.field, expr.function.result_type(&input)?)); }
        }
        SchemaAppend::Ordinality(field) => fields.push(field.clone()),
        SchemaAppend::Effect(args, output) => {
            schema_step::check_inputs_step(args, |arg| expression_type(arg, &input, emitter).map(drop))?;
            fields.push(output.clone());
        }
        SchemaAppend::Unnest(expr, element, ordinality, nullable) => {
            let ty = rtdb_plan::unnest_element_type(&expression_type(expr, &input, emitter)?);
            fields.push(field_type(element, schema_step::null_extend(ty, nullable, L::maybe)));
            fields.extend(ordinality.iter().cloned());
        }
    }
    Schema::new(fields)
}

fn aggregate_schema<T: EmissionOutput>(
    groups: &[rtdb_plan::NamedExpr], expressions: &[rtdb_plan::AggregateExpr], input: &Schema, emitter: &Emitter<'_>,
) -> Result<(Schema, Vec<T::Aggregate>)> {
    let mut fields = groups.iter().map(|group| Ok(field_type(&group.field, expression_type(&group.expr, input, emitter)?))).collect::<Result<Vec<_>>>()?;
    let mut aggregates = Vec::with_capacity(expressions.len());
    for expression in expressions {
        let types = aggregate_types(expression, input, groups.is_empty(), emitter)?;
        fields.push(field_type(&expression.field, types.output_type().clone()));
        aggregates.push(T::retain_type(types));
    }
    Ok((Schema::new(fields)?, aggregates))
}

fn pair_schema(
    rule: SchemaPair<rtdb_plan::JoinKind, &Option<Expr>>, (left, right): (Schema, Schema), declared: &Schema, emitter: &Emitter<'_>,
) -> Result<Schema> {
    use rtdb_plan::JoinKind;
    match rule {
        SchemaPair::Let => Ok(right),
        SchemaPair::Join(JoinKind::Inner | JoinKind::Cross, condition) => {
            // Logical equality alone does not establish struct field or union leg order.
            let flat = |field: &Field| match &field.data_type {
                L::Nothing | L::Null | L::Scalar(_) => true,
                L::Maybe(inner) => inner.is_plain_leg(),
                L::List { .. } | L::Struct(_) | L::Union(_) | L::RunEndEncoded { .. } => false,
            };
            let joined = if declared.fields().iter().all(flat) && left.fields().iter().chain(right.fields()).eq(declared.fields()) {
                declared.clone()
            } else {
                left.concat(&right)?
            };
            schema_step::join_schema_step(
                &left, &right, condition.as_ref(),
                |expr, _, _| expression_type(expr, &joined, emitter).map(drop),
                |_, _| Ok(joined.clone()),
            )
        }
        SchemaPair::Join(kind, condition) => schema_step::join_schema_step(
            &left, &right, condition.as_ref(),
            |expr, a, b| expression_type(expr, &a.concat(b)?, emitter).map(drop),
            |a, b| kind.result_schema(a, b),
        ),
        SchemaPair::Set => Schema::new(declared.fields().iter().zip(left.fields().iter().zip(right.fields()))
            .map(|(field, (left, right))| field_type(field, left.data_type.join(&right.data_type))).collect()),
    }
}

fn dependent_schema(
    rule: SchemaDependent<&Option<Expr>, &Expr, &Field, rtdb_plan::ApplyKind, &Option<Field>>,
    input: &Schema, dependent: &Schema, emitter: &Emitter<'_>,
) -> Result<Schema> {
    match rule {
        SchemaDependent::Mark(condition, comparison, output) => {
            let comparison_schema = input.concat(dependent)?;
            let check = |predicate: &Expr| expression_type(predicate, &comparison_schema, emitter).map(drop);
            schema_step::after_filter_step(condition.as_ref(), check, || check(comparison))?;
            input.concat(&Schema::new(vec![field_type(output, L::Scalar(ScalarType::Bool).maybe())])?)
        }
        SchemaDependent::Apply(kind, output) => kind.result_schema(input, dependent, output.as_ref()),
    }
}

/// The plan has already checked these fields. Keep its array when the runtime types agree.
fn source_fields(declared: &Schema, mut infer: impl FnMut(usize, &Field) -> Result<Option<L>>) -> Result<Schema> {
    let mut fields = None;
    for (index, field) in declared.fields().iter().enumerate() {
        let Some(ty) = infer(index, field)? else { continue; };
        let Some(ty) = schema_step::output_type(ty == field.data_type, None, || Some(ty)) else { continue; };
        fields.get_or_insert_with(|| declared.fields().to_vec()).get_mut(index)
            .ok_or_else(|| invalid(super::errors::RUNTIME_PLAN, "Source field is absent"))?.data_type = ty;
    }
    fields.map_or_else(|| Ok(declared.clone()), Schema::new)
}

/// The fields of rows that stand in the plan. A field keeps its declared type where every cell has the type it was planned with.
fn literal_schema(declared: &Schema, pages: &[Vec<Vec<Expr>>], emitter: &Emitter<'_>) -> Result<Schema> {
    let mut rows = pages.iter().flatten();
    let Some(first) = rows.next() else { return Ok(declared.clone()); };
    let empty = Schema::default();
    let short = || invalid(super::errors::RUNTIME_PLAN, "A literal row is shorter than its schema");
    let Some(second) = rows.next() else {
        return source_fields(declared, |index, _| {
            let cell = first.get(index).ok_or_else(short)?;
            if matches!(cell, Expr::Literal(_)) { return Ok(None); }
            let ty = expression_type(cell, &empty, emitter)?;
            Ok(schema_step::output_type(cell.data_type() == ty, None, || Some(L::join_all([&ty]))))
        });
    };
    // Check width at the start of each column, before any of its expressions can fail.
    let width = rows.fold(first.len().min(second.len()), |width, row| width.min(row.len()));
    let mut types = Vec::new();
    source_fields(declared, |index, _| {
        if index >= width { return Err(short()); }
        types.clear();
        let cells = pages.iter().flatten().filter_map(|row| row.get(index));
        if cells.clone().all(|cell| matches!(cell, Expr::Literal(_))) { return Ok(None); }
        for cell in cells.clone() { types.push(expression_type(cell, &empty, emitter)?); }
        let agrees = cells.zip(&types).all(|(cell, ty)| matches!(cell, Expr::Literal(_)) || cell.data_type() == *ty);
        Ok(schema_step::output_type(agrees, None, || Some(L::join_all(&types))))
    })
}

fn scan_schema(scan: &rtdb_plan::Scan, declared: &Schema, emitter: &Emitter<'_>) -> Result<Schema> {
    use schema_step::ScanField;
    let arrow = emitter.mode == EmissionMode::ArrowFields;
    let system = scan.table.source().is_system();
    let schema = source_fields(declared, |_, field| {
        Ok(match schema_step::scan_field_step(arrow, system, || scan.table.columns.contains_key(&field.name)) {
            ScanField::Declared => None,
            ScanField::Null => Some(L::Null),
            ScanField::Execution => Some(rtdb_columnar::execution_type(&field.data_type)),
        })
    })?;
    schema_step::check_inputs_step(&[&scan.valid_time, &scan.system_time], |filter| check_temporal(filter, emitter))?;
    schema_step::check_inputs_step(&scan.predicates, |predicate| expression_type(predicate, &schema, emitter).map(drop))?;
    Ok(schema)
}

/// Refuses a bound of a temporal filter that has no type. A bound reads no column.
fn check_temporal(filter: &rtdb_plan::TemporalFilter, emitter: &Emitter<'_>) -> Result<()> {
    let bounds: &[&Expr] = match filter {
        rtdb_plan::TemporalFilter::At(at) => &[at.as_ref()],
        rtdb_plan::TemporalFilter::FromTo { from, to } | rtdb_plan::TemporalFilter::Between { from, to } => &[from.as_ref(), to.as_ref()],
        rtdb_plan::TemporalFilter::Default | rtdb_plan::TemporalFilter::All => &[],
    };
    schema_step::check_inputs_step(bounds, |bound| expression_type(bound, &Schema::default(), emitter).map(drop))
}

fn aggregate_types(expression: &rtdb_plan::AggregateExpr, input: &Schema, global: bool, emitter: &Emitter<'_>) -> Result<super::AggregateTypes> {
    let argument = expression.argument.as_ref().map(|argument| expression_type(argument, input, emitter));
    let input_type = schema_step::aggregate_input_step(argument, L::Nothing, || {
        schema_step::after_filter_step(
            expression.filter.as_ref(), |filter| expression_type(filter, input, emitter).map(drop),
            || schema_step::check_inputs_step(&expression.order_by, |order| expression_type(&order.expr, input, emitter).map(drop)),
        )
    })?;
    super::reduction::aggregate_types(expression, input_type, global, emitter.mode)
}

fn coalesce_type(args: &[Expr], input: &Schema, emitter: &Emitter<'_>) -> Result<L> {
    rtdb_lang::types::try_coalesce_type(args.iter().map(|arg| expression_type(arg, input, emitter)))
}

fn typed(data_type: L) -> Expr { Expr::column(ColumnId(0), data_type) }
fn expression_type(expr: &Expr, input: &Schema, emitter: &Emitter<'_>) -> Result<L> {
    stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || expression_type_at(expr, input, emitter))
}
fn expression_type_at(expr: &Expr, input: &Schema, emitter: &Emitter<'_>) -> Result<L> {
    Ok(match expr {
        Expr::Literal(value) => value.logical_type(),
        Expr::Column { id, .. } => input.get(*id).ok_or_else(|| invalid(super::errors::RUNTIME_COLUMN, "Runtime input column is absent"))?.data_type.clone(),
        Expr::Parameter { index, data_type } => schema_step::parameter_type(
            emitter.locals.get(index).or_else(|| emitter.parameters.get(*index)).cloned(), *data_type == L::Nothing, L::Null,
            || emitter.mode.field_type(data_type),
        ),
        Expr::Correlated { depth, id, data_type } => schema_step::resolved_type(
            schema_step::outer_scope(emitter.outer, *depth).and_then(|schema| schema.get(*id)).map(|field| field.data_type.clone()),
            || data_type.clone(),
        ),
        Expr::DurationLiteral(_) | Expr::Cast { .. } | Expr::Unary { .. } | Expr::Binary { .. }
        | Expr::Call { .. } | Expr::Between { .. } | Expr::SimpleCase { .. } | Expr::Case { .. }
        | Expr::Coalesce(_) | Expr::List(_) | Expr::Struct(_) | Expr::RowCopy(_) | Expr::Field { .. }
        | Expr::Subscript { .. } | Expr::In { .. } | Expr::Like { .. } => operator_type(expr, input, emitter)?,
    })
}

fn operator_type(expr: &Expr, input: &Schema, emitter: &Emitter<'_>) -> Result<L> {
    let child = |expr: &Expr| expression_type(expr, input, emitter);
    Ok(match expr {
        Expr::Cast { expr, plan } => {
            let source = child(expr)?;
            plan.target.validate_source(&source)?;
            plan.target.result_type(&source)
        }
        Expr::Unary { op, expr } => {
            let ty = child(expr)?;
            unary_type(*op, ty == expr.data_type(), ty)?
        }
        Expr::Binary { op, left, right } => {
            let (left_type, right_type) = (child(left)?, child(right)?);
            let planned = schema_step::binary_plan(expr, left_type == left.data_type(), || right_type == right.data_type());
            binary_type(*op, planned, left_type, right_type)?
        }
        Expr::Call { dispatch, args, return_type } => call_type(dispatch.scalar_id(), args, return_type, input, emitter)?,
        _ => conditional_type(expr, input, emitter)?,
    })
}

fn conditional_type(expr: &Expr, input: &Schema, emitter: &Emitter<'_>) -> Result<L> {
    let child = |expr: &Expr| expression_type(expr, input, emitter);
    let case_type = |operand: Option<L>, branches: &[(Expr, Expr)], otherwise: &Expr| -> Result<L> {
        let mut types = Vec::with_capacity(branches.len() + 1);
        rtdb_storage_encoding::walks::each(&mut types, branches.iter(), |types, (test, value)| -> Result<()> {
            let candidate = child(test)?;
            types.push(schema_step::case_branch_step(
                operand.as_ref(), |ty| rtdb_plan::validate_equality_types(ty, &candidate), || child(value),
            )?);
            Ok(())
        })?;
        types.push(child(otherwise)?);
        Ok(L::join_all(&types))
    };
    Ok(match expr {
        Expr::SimpleCase { operand, branches, otherwise } => case_type(Some(child(operand)?), branches, otherwise)?,
        Expr::Case { branches, otherwise } => case_type(None, branches, otherwise)?,
        Expr::Coalesce(args) => coalesce_type(args, input, emitter)?,
        _ => composite_type(expr, input, emitter)?,
    })
}

fn composite_type(expr: &Expr, input: &Schema, emitter: &Emitter<'_>) -> Result<L> {
    let child = |expr: &Expr| expression_type(expr, input, emitter);
    Ok(match expr {
        Expr::List(args) => L::list(L::join_all(&args.iter().map(child).collect::<Result<Vec<_>>>()?)),
        Expr::Struct(fields) => L::Struct(fields.iter().map(|(name, expr)| Ok((name.clone(), child(expr)?))).collect::<Result<_>>()?),
        Expr::RowCopy(fields) => L::Struct(fields.iter().map(|field| {
            let actual = input.get(field.id).ok_or_else(|| invalid(super::errors::RUNTIME_COLUMN, "Raw record input column is absent"))?;
            Ok((field.name.clone(), actual.data_type.clone()))
        }).collect::<Result<_>>()?),
        Expr::Field { expr, name, data_type } => {
            let ty = child(expr)?;
            return schema_step::call_result_step(
                ty == expr.data_type(), || data_type.clone(), || Ok(rtdb_plan::field_type(&ty, name)),
            );
        }
        Expr::Subscript { expr, index, .. } => scalar_result_type(rtdb_plan::ScalarId::Nth, &[child(expr)?, child(index)?])?,
        _ => predicate_type(expr, input, emitter)?,
    })
}

fn predicate_type(expr: &Expr, input: &Schema, emitter: &Emitter<'_>) -> Result<L> {
    let child = |expr: &Expr| expression_type(expr, input, emitter);
    Ok(match expr {
        Expr::Between { operand, low, high, .. } => {
            let (operand, low, high) = (child(operand)?, child(low)?, child(high)?);
            schema_step::between_step(&operand, &low, &high, rtdb_plan::validate_predicate_comparison_types)?;
            rtdb_plan::between_type(&operand, &low, &high, L::nullable)
        }
        Expr::In { expr, values, .. } => rtdb_plan::checked_membership_type(&child(expr)?, values.iter().map(child))?,
        Expr::Like { expr: value, pattern, case_insensitive, .. } => {
            let (value_type, pattern_type) = (child(value)?, child(pattern)?);
            scalar_result_type(schema_step::like_step(*case_insensitive, rtdb_plan::ScalarId::Like, rtdb_plan::ScalarId::Ilike), &[value_type, pattern_type])?
        }
        _ => expr.data_type(),
    })
}

/// The type of `op` over an operand of type `ty`, which is `planned` where the plan gave the operand the same one.
fn unary_type(op: UnaryOp, planned: bool, ty: L) -> Result<L> {
    let reads_null = !matches!(op, UnaryOp::Negate | UnaryOp::BitNot | UnaryOp::Not);
    match schema_step::unary_rule(op == UnaryOp::BitNot, planned, ty == L::Null, reads_null) {
        UnaryRule::Function => scalar_result_type(rtdb_plan::ScalarId::BitNot, &[rtdb_columnar::execution_type(&ty)]),
        UnaryRule::Null => Ok(L::Null),
        UnaryRule::Operator => Ok(Expr::unary(op, typed(ty)).data_type()),
    }
}

/// The type of `op` over operands of these types. `planned` is the expression itself, where the plan gave both the same ones.
fn binary_type(op: BinaryOp, planned: Option<&Expr>, left: L, right: L) -> Result<L> {
    check_operands(op, &left, &right)?;
    let bitwise = matches!(op, BinaryOp::BitAnd | BinaryOp::BitOr | BinaryOp::BitXor | BinaryOp::ShiftLeft | BinaryOp::ShiftRight);
    let reads_null = matches!(op, BinaryOp::And | BinaryOp::Or | BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom);
    match schema_step::binary_rule(bitwise, planned, left == L::Null || right == L::Null, reads_null) {
        BinaryRule::Bitwise => bitwise_type(op, &left, &right),
        BinaryRule::Planned(expr) => Ok(expr.data_type()),
        BinaryRule::Null => Ok(L::Null),
        // The type of a parameter can be known here first, so an operator that nothing computes is refused here too.
        BinaryRule::Operator => Ok(Expr::operator(op, typed(left), typed(right))?.data_type()),
    }
}

fn check_operands(op: BinaryOp, left: &L, right: &L) -> Result<()> {
    let orders = matches!(op, BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq);
    let equates = matches!(op, BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom);
    match schema_step::operand_check(orders, equates) {
        OperandCheck::Ordered => { rtdb_plan::validate_predicate_comparison_types(left, right)?; }
        OperandCheck::Equated => { rtdb_plan::validate_equality_types(left, right)?; }
        OperandCheck::Free => {}
    }
    Ok(())
}

fn bitwise_type(op: BinaryOp, left: &L, right: &L) -> Result<L> {
    let left = Expr::Parameter { index: 0, data_type: rtdb_columnar::execution_type(left) };
    let right = Expr::Parameter { index: 1, data_type: rtdb_columnar::execution_type(right) };
    let expression = Expr::binary(op, left, right);
    expression.validate_columns(&Default::default())?;
    Ok(expression.data_type())
}

fn call_type(id: rtdb_plan::ScalarId, args: &[Expr], return_type: &L, input: &Schema, emitter: &Emitter<'_>) -> Result<L> {
    use rtdb_plan::ScalarId::*;
    use rtdb_storage_encoding::value::Value::Utf8;
    use schema_step::CallRule;
    let literals = || match args {
        [source, Expr::Literal(Utf8(pattern)), Expr::Literal(Utf8(replacement)), tail @ ..] =>
            Some((source, pattern.as_str(), replacement.as_str(), tail)),
        _ => None,
    };
    match schema_step::call_type_step(id == Coalesce, id == RegexpReplace, literals) {
        CallRule::Coalesce => return coalesce_type(args, input, emitter),
        CallRule::Replacement((source, pattern, replacement, tail)) => {
            return replacement_type(expression_type(source, input, emitter)?, (pattern, replacement, tail), return_type, emitter);
        }
        CallRule::Ordinary => {}
    }
    let types = args.iter().map(|arg| expression_type(arg, input, emitter)).collect::<Result<Vec<_>>>()?;
    let equality = matches!(id, NullEq | DistinctFrom | Nullif);
    schema_step::checked_call_step(
        schema_step::equality_pair_step(equality, &types), rtdb_plan::validate_equality_types,
        || {
            let agrees = args.iter().map(Expr::data_type).eq(types.iter().cloned());
            schema_step::call_result_step(agrees, || return_type.clone(), || scalar_result_type(id, &types))
        },
    )
}

/// The type of a `REGEXP_REPLACE` whose pattern and replacement stand in the plan. They are compiled here once, so that a wrong
/// one is refused before a row is read.
fn replacement_type(
    source: L, (pattern, replacement, tail): (&str, &str, &[Expr]), return_type: &L, emitter: &Emitter<'_>,
) -> Result<L> {
    match schema_step::source_rule(source == L::Null, rtdb_lang::TypePattern::Text.matches(&source)) {
        SourceRule::Null => return Ok(L::Null),
        SourceRule::Refused => return Err(invalid(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "REGEXP_REPLACE requires text input")),
        SourceRule::Text => {}
    }
    if let Some(tail) = tail.iter().map(|arg| match arg { Expr::Literal(value) => Some(value), _ => None }).collect::<Option<Vec<_>>>() {
        emitter.extra_charge.set(true);
        let allocation = rtdb_budget::allocation::AllocationScope::new(emitter.reservation.budget())?;
        rtdb_lang::regex::CompiledReplacement::for_call(pattern, replacement, &tail, &allocation)?;
    }
    Ok(return_type.clone())
}

fn scalar_result_type(id: rtdb_plan::ScalarId, types: &[L]) -> Result<L> {
    match rtdb_lang::FunctionCatalog::shared_builtins().select_scalar(id, types)? {
        rtdb_lang::Selected::Compute { result_type, .. }
        | rtdb_lang::Selected::Effect { result_type, .. } => Ok(result_type),
    }
}

#[cfg(test)]
mod parameter_tests {
    use super::*;
    use rtdb_plan::ApplyKind;
    use rtdb_storage_encoding::value::Value;

    fn field(id: u32, ty: L) -> Field { Field { id: ColumnId(id), name: format!("c{id}"), qualifier: None, qualified_only: false, unnamed: false, data_type: ty } }
    fn parameter(id: u32, ty: L) -> Arc<Relation> {
        Arc::new(Relation::new(Schema::new(vec![field(id, ty.clone())]).unwrap(), RelationNode::Values { rows: vec![vec![Expr::Parameter { index: 0, data_type: ty }]] }).unwrap())
    }

    #[test]
    fn projections_share_unchanged_fields_and_retype_extended_inputs() {
        let memory = MemoryBudget::new(1 << 20);
        let integer = L::Scalar(ScalarType::I64);
        let extended = Arc::new(parameter(0, L::Null).extend(vec![
            rtdb_plan::NamedExpr { field: field(1, integer.clone()), expr: Expr::Literal(Value::I64(4)) },
        ]).unwrap());
        let relation = Arc::new(extended.project(vec![
            rtdb_plan::NamedExpr { field: field(2, L::Null), expr: Expr::column(ColumnId(0), L::Null) },
        ]).unwrap());
        let unchanged = EmittedRelation::derive(Arc::clone(&relation), &[L::Null], &memory).unwrap();
        assert!(std::ptr::eq(unchanged.schema().fields(), relation.schema().fields()));
        let changed = EmittedRelation::derive(Arc::clone(&relation), std::slice::from_ref(&integer), &memory).unwrap();
        assert_eq!(changed.child(0).unwrap().schema().fields(), &[field(0, integer.clone()), field(1, integer.clone())]);
        assert_eq!(changed.schema().fields(), &[field(2, integer)]);
        assert_eq!(relation.schema().fields(), &[field(2, L::Null)]);
    }

    #[test]
    fn unknown_parameter_annotations_infer_the_admitted_cell_type() {
        let input = parameter(0, L::Null);
        assert_eq!(parameter_types(&input, &[Value::I64(7)], EmissionMode::Execution), [L::Scalar(ScalarType::I64)]);
    }

    #[test]
    fn declared_field_checks_keep_exact_slots_and_charge_each_binding() -> Result<()> {
        let compiled = super::super::compiled::CompiledQuery::new();
        let integer = L::Scalar(ScalarType::I64);
        let physical = PhysicalNode::lower(parameter(0, integer.clone()));
        let memory = MemoryBudget::new(1 << 20);
        let fields = EmissionMode::ArrowFields;
        let ids = std::slice::from_ref(&integer);
        let first = compiled.emit_schema(&physical, ids, &memory, fields)?;
        assert!(std::ptr::eq(first.schema().fields(), physical.schema().fields()));
        let held = memory.used_bytes();
        drop(first);
        assert_eq!(memory.used_bytes(), 0);
        assert!(compiled.field_checks.arrow.get().is_some());
        assert!(compiled.field_checks.execution.get().is_none());
        assert!(compiled.emit_schema(&physical, ids, &MemoryBudget::new(held - 1), fields).is_err());
        let tight = MemoryBudget::new(held);
        let again = compiled.emit_schema(&physical, ids, &tight, fields)?;
        assert_eq!(tight.used_bytes(), held);
        assert!(std::ptr::eq(again.schema().fields(), physical.schema().fields()));
        drop(again);
        assert_eq!(tight.used_bytes(), 0);
        for ty in [L::Null, integer.clone().maybe(), L::Scalar(ScalarType::I32), L::Scalar(ScalarType::Utf8)] {
            let changed = compiled.emit_schema(&physical, std::slice::from_ref(&ty), &memory, fields)?;
            assert_eq!(changed.schema().fields()[0].data_type, ty);
        }
        let _ = compiled.emit_schema(&physical, ids, &memory, EmissionMode::Execution)?;
        assert!(compiled.field_checks.execution.get().is_some());
        assert!(FieldChecks::signature(&[L::list(integer)]).is_none());
        assert!(FieldChecks::signature(&[L::Scalar(ScalarType::Timestamp {
            unit: rtdb_storage_encoding::logical::TimeUnit::Microsecond, timezone: Some("UTC".into()),
        })]).is_none());
        assert!(FieldChecks::signature(&[const { L::Null }; 5]).is_none());
        assert!(FieldChecks::signature(&[]) != FieldChecks::signature(&[L::Null]));
        assert_eq!(memory.used_bytes(), 0);
        drop(physical);
        assert!(compiled.field_checks.arrow.get().unwrap().root.upgrade().is_none());
        Ok(())
    }

    #[test]
    fn literal_regex_admission_stays_with_each_caller() -> Result<()> {
        let compiled = super::super::compiled::CompiledQuery::new();
        let args = ["source", "s", "S"].map(|s| Expr::Literal(Value::Utf8(s.into())));
        let call = Expr::call(rtdb_plan::ScalarId::RegexpReplace, Vec::from(args))?;
        let schema = Schema::new(vec![field(0, call.data_type())])?;
        let values = Relation::new(schema, RelationNode::Values { rows: vec![vec![call]] })?;
        let physical = PhysicalNode::lower(Arc::new(values));
        let memory = MemoryBudget::new(1 << 24);
        let first = compiled.emit_schema(&physical, &[], &memory, EmissionMode::ArrowFields)?;
        assert!(std::ptr::eq(first.schema().fields(), physical.schema().fields()));
        assert!(compiled.field_checks.arrow.get().is_none());
        let tight = MemoryBudget::new(memory.used_bytes());
        drop(first);
        assert!(compiled.emit_schema(&physical, &[], &tight, EmissionMode::ArrowFields).is_err());
        assert_eq!((memory.used_bytes(), tight.used_bytes()), (0, 0));
        Ok(())
    }

    #[test]
    fn membership_and_bounds_use_resolved_types_and_preserve_child_error_order() {
        use rtdb_storage_encoding::{logical::ListKind, order::PredicateOrder};
        let memory = MemoryBudget::new(1 << 20);
        let reservation = memory.reserve(4096).unwrap();
        let infer = |expr: &Expr, parameters: &[L]| expression_type(expr, &Schema::default(), &Emitter {
            parameters, locals: &BTreeMap::new(), mode: EmissionMode::Execution, outer: &[], reservation: &reservation, extra_charge: &Cell::new(false),
        });
        let slot = |index| Expr::Parameter { index, data_type: L::Nothing };
        let member = |values| Expr::In { expr: Box::new(slot(0)), values, negated: true };
        let integer = L::Scalar(ScalarType::I64);
        let boolean = L::Scalar(ScalarType::Bool);
        let list = L::list(integer.clone());
        assert_eq!(infer(&member(vec![]), &[L::Null]).unwrap(), boolean);
        assert_eq!(infer(&member(vec![slot(1)]), &[list.clone(), list]).unwrap(), boolean.clone().maybe());
        let range = Expr::Between {
            operand: Box::new(slot(0)), low: Box::new(slot(1)), high: Box::new(slot(2)),
            symmetric: true, order: PredicateOrder::Shared,
        };
        for nullable in 0..=3 {
            let types = [0, 1, 2].map(|i| if i == nullable { integer.clone().maybe() } else { integer.clone() });
            let expected = if nullable == 3 { boolean.clone() } else { boolean.clone().maybe() };
            assert_eq!(infer(&member(vec![slot(1), slot(2)]), &types).unwrap(), expected);
            assert_eq!(infer(&range, &types).unwrap(), expected);
        }
        let set = L::List { kind: ListKind::Set, element: Box::new(integer) };
        let types = [set.clone(), L::Null, set];
        let choices = vec![slot(1), slot(2)];
        assert_eq!(infer(&member(choices.clone()), &types).unwrap_err().code, rtdb_lang::errors::SET_EQUALITY);
        let missing = typed(L::Null);
        let error = infer(&missing, &types).unwrap_err();
        assert_eq!(infer(&member([choices, vec![missing]].concat()), &types).unwrap_err(), error);
    }

    #[test]
    fn literal_pages_retype_only_changed_columns_and_join_in_page_order() {
        let memory = MemoryBudget::new(1 << 20);
        let reservation = memory.reserve(4096).unwrap();
        let integer = L::Scalar(ScalarType::I64);
        let text = L::Scalar(ScalarType::Utf8);
        let types = [text.clone(), integer.clone()];
        let emitter = Emitter { parameters: &types, locals: &BTreeMap::new(), mode: EmissionMode::ArrowFields, outer: &[], reservation: &reservation, extra_charge: &Cell::new(false) };
        let declared = Schema::new(vec![field(0, integer.clone()), field(1, L::Null), field(2, L::Null)]).unwrap();
        let emit = |pages: &[Vec<Vec<Expr>>]| literal_schema(&declared, pages, &emitter);
        let slot = |index| Expr::Parameter { index, data_type: L::Null };
        let row = || vec![Expr::Literal(Value::I64(1)), slot(0), slot(1)];
        let single = emit(&[vec![], vec![row()], vec![]]).unwrap();
        assert_eq!(single.fields(), &[field(0, integer.clone()), field(1, text.clone()), field(2, integer.clone())]);
        let other = vec![Expr::Literal(Value::I64(2)), slot(1), Expr::Literal(Value::Null)];
        let both = emit(&[vec![row()], vec![], vec![other]]).unwrap();
        assert_eq!(both.fields(), &[field(0, integer.clone()), field(1, L::join_all([&text, &integer])), field(2, integer.maybe())]);
        let literals = vec![Expr::Literal(Value::I64(1)), Expr::Literal(Value::Null), Expr::Literal(Value::Null)];
        for pages in [vec![], vec![vec![]], vec![vec![literals.clone()]], vec![vec![literals.clone(), literals]]] {
            assert!(std::ptr::eq(emit(&pages).unwrap().fields(), declared.fields()));
        }
        let missing = Expr::column(ColumnId(9), L::Null);
        let width_error = emit(&[vec![vec![]]]).unwrap_err();
        assert_eq!(emit(&[vec![vec![missing], vec![]]]).unwrap_err(), width_error);
    }

    #[test]
    fn fields_only_check_retyped_aggregate_arguments_even_if_the_output_is_fixed() {
        let memory = MemoryBudget::new(1 << 20);
        let integer = L::Scalar(ScalarType::I64);
        let input = parameter(0, integer.clone());
        let aggregate = rtdb_plan::AggregateExpr {
            field: field(1, integer.clone()), function: rtdb_plan::AggregateFunction::Count,
            argument: Some(input.schema().fields()[0].expression()),
            distinct: false,
            filter: Some(Expr::unary(UnaryOp::IsNotNull, Expr::unary(UnaryOp::BitNot, input.schema().fields()[0].expression()))),
            order_by: vec![],
        };
        let schema = Schema::new(vec![aggregate.field.clone()]).unwrap();
        let relation = Relation::new(schema, RelationNode::Aggregate { input, groups: vec![], aggregates: vec![aggregate] }).unwrap();
        let physical = PhysicalNode::lower(Arc::new(relation));
        let compiled = super::super::compiled::CompiledQuery::new();
        for mode in [EmissionMode::ArrowFields, EmissionMode::Execution] {
            let valid = std::slice::from_ref(&integer);
            let fields = compiled.emit_schema(&physical, valid, &memory, mode).unwrap();
            let tree = compiled.emit(&physical, valid, &memory, mode).unwrap();
            assert_eq!(fields.schema(), tree.schema());
            assert_eq!(tree.aggregates().unwrap()[0].input(), &integer);
            let invalid = [L::Scalar(ScalarType::Utf8)];
            let error = compiled.emit(&physical, &invalid, &memory, mode).err().unwrap();
            assert_eq!(compiled.emit_schema(&physical, &invalid, &memory, mode).err(), Some(error));
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn inner_join_predicates_see_retyped_inputs_and_preserve_nested_field_order() {
        use rtdb_plan::JoinKind;
        let memory = MemoryBudget::new(1 << 20);
        let reservation = memory.reserve(4096).unwrap();
        let emitter = Emitter { parameters: &[], locals: &BTreeMap::new(), mode: EmissionMode::Execution, outer: &[], reservation: &reservation, extra_charge: &Cell::new(false) };
        let integer = L::Scalar(ScalarType::I64);
        let left = Schema::new(vec![field(0, integer.clone().maybe())]).unwrap();
        let right = |ty| Schema::new(vec![field(1, ty)]).unwrap();
        let declared = left.concat(&right(integer.clone())).unwrap();
        let predicate = Some(Expr::unary(UnaryOp::IsNotNull, Expr::unary(UnaryOp::BitNot, field(1, integer.clone()).expression())));
        let join = |kind, condition: &Option<Expr>, ty, output: &Schema| {
            pair_schema(SchemaPair::Join(kind, condition), (left.clone(), right(ty)), output, &emitter)
        };
        let unchanged = join(JoinKind::Inner, &predicate, integer.clone(), &declared).unwrap();
        assert!(std::ptr::eq(unchanged.fields(), declared.fields()));
        assert!(join(JoinKind::Inner, &predicate, L::Scalar(ScalarType::Utf8), &declared).is_err());
        let changed = join(JoinKind::Inner, &predicate, L::Scalar(ScalarType::I32), &declared).unwrap();
        assert_eq!(changed.fields()[1].data_type, L::Scalar(ScalarType::I32));
        let outer = join(JoinKind::Left, &predicate, integer.clone(), &declared).unwrap();
        assert_eq!(outer.fields()[1].data_type, integer.clone().maybe());
        let nested = |names: [&str; 2]| L::Struct(names.map(|name| (name.to_owned(), integer.clone())).into());
        let reversed = left.concat(&right(nested(["b", "a"]))).unwrap();
        let joined = join(JoinKind::Cross, &None, nested(["a", "b"]), &reversed).unwrap();
        let L::Struct(children) = &joined.fields()[1].data_type else { panic!() };
        assert_eq!(children.keys().map(String::as_str).collect::<Vec<_>>(), ["a", "b"]);
    }

    #[test]
    fn sparse_declarations_join_in_use_order_and_do_not_retain_a_bind_row() {
        let unsigned = L::Scalar(ScalarType::U32);
        let text = L::Scalar(ScalarType::Utf8);
        let schema = Schema::new(vec![field(0, unsigned.clone()), field(1, L::Null), field(2, text.clone()), field(3, text.clone())]).unwrap();
        let row = vec![
            Expr::Parameter { index: 2, data_type: unsigned.clone() },
            Expr::Parameter { index: 1, data_type: L::Null },
            Expr::Parameter { index: usize::MAX, data_type: text.clone() },
            Expr::Parameter { index: 2, data_type: text.clone() },
        ];
        let relation = Relation::new(schema, RelationNode::Values { rows: vec![row] }).unwrap();
        let compiled = super::super::compiled::CompiledQuery::new();
        let narrow = compiled.declared(&relation, 1);
        assert_eq!(narrow.0.iter().map(|slot| slot.index).collect::<Vec<_>>(), [2, usize::MAX]);
        assert_eq!(narrow.declared_field_types(std::slice::from_ref(&unsigned), EmissionMode::Execution), [L::Scalar(ScalarType::I32)]);
        let wide = compiled.declared(&relation, 3);
        assert!(std::ptr::eq(narrow, wide));
        for mode in [EmissionMode::ArrowFields, EmissionMode::Execution] {
            let joined = L::join_all(&[mode.field_type(&unsigned), text.clone()]);
            assert_eq!(wide.declared_field_types(&[L::Null, text.clone(), L::Null], mode), [L::Null, text.clone(), joined]);
            assert_eq!(wide.declared_value_types(&[Value::Null, Value::I64(2), Value::Null], mode), [L::Null, L::Scalar(ScalarType::I64), L::Null]);
        }
    }

    /// (Unrun.)
    #[test]
    fn a_function_that_tests_for_null_keeps_its_type_beside_a_null_parameter() {
        for (id, expected) in [
            (rtdb_plan::ScalarId::IsNull, L::Scalar(ScalarType::Bool)),
            (rtdb_plan::ScalarId::Abs, L::Null),
        ] {
            let call = Expr::call(id, vec![Expr::Parameter { index: 0, data_type: L::Nothing }]).unwrap();
            let schema = Schema::new(vec![field(0, call.data_type())]).unwrap();
            let relation = Arc::new(Relation::new(schema, RelationNode::Values { rows: vec![vec![call]] }).unwrap());
            let emitted = EmittedRelation::derive(relation, &[L::Null], &MemoryBudget::new(1 << 20)).unwrap();
            assert_eq!(emitted.schema().fields()[0].data_type, expected, "{id:?}");
        }
    }

    /// (Unrun.)
    #[test]
    fn a_null_parameter_does_not_hide_the_other_arguments_of_greatest() {
        for id in [rtdb_plan::ScalarId::Greatest, rtdb_plan::ScalarId::Least] {
            let call = Expr::call(id, vec![Expr::Parameter { index: 0, data_type: L::Nothing }, Expr::Literal(Value::I64(5))]).unwrap();
            let schema = Schema::new(vec![field(0, call.data_type())]).unwrap();
            let relation = Arc::new(Relation::new(schema, RelationNode::Values { rows: vec![vec![call]] }).unwrap());
            let emitted = EmittedRelation::derive(relation, &[L::Null], &MemoryBudget::new(1 << 20)).unwrap();
            assert_eq!(emitted.schema().fields()[0].data_type, L::Scalar(ScalarType::I64).maybe());
        }
    }

    #[test]
    fn raw_null_parameters_infer_null_when_the_annotation_excludes_it() {
        for ty in [L::Scalar(ScalarType::I64), L::Scalar(ScalarType::I64).maybe()] {
            let input = parameter(0, ty.clone());
            let expected = if ty.nullable() { ty } else { L::Null };
            assert_eq!(parameter_types(&input, &[Value::Null], EmissionMode::Execution), [expected]);
        }
    }

    #[test]
    fn dependent_arguments_shadow_only_their_own_slots() {
        let memory = MemoryBudget::new(1 << 20);
        let reservation = memory.reserve(1024).unwrap();
        let parameters = [L::Scalar(ScalarType::I64), L::Scalar(ScalarType::Utf8)];
        let boolean = L::Scalar(ScalarType::Bool);
        let locals = BTreeMap::from([(0, boolean.clone()), (10_000, boolean.clone())]);
        let emitter = Emitter { parameters: &parameters, locals: &locals, mode: EmissionMode::Execution, outer: &[], reservation: &reservation, extra_charge: &Cell::new(false) };
        let slot = |index| expression_type(&Expr::Parameter { index, data_type: L::Nothing }, &Schema::default(), &emitter).unwrap();
        assert_eq!(slot(0), boolean);
        assert_eq!(slot(1), parameters[1]);
        assert_eq!(slot(10_000), boolean);
        assert_eq!(slot(10_001), L::Null);
    }

    #[test]
    fn apply_and_mark_local_parameters_do_not_replace_external_declarations() {
        let input = parameter(0, L::Scalar(ScalarType::U64).maybe());
        let dependent = parameter(1, L::Scalar(ScalarType::Utf8));
        let arguments = vec![(0, input.schema().fields()[0].expression())];
        let output = field(2, L::Scalar(ScalarType::Utf8).maybe());
        let schema = input.schema().concat(&Schema::new(vec![output.clone()]).unwrap()).unwrap();
        let apply = Relation::new(schema, RelationNode::Apply { input: Arc::clone(&input), dependent: Arc::clone(&dependent), arguments: arguments.clone(), kind: ApplyKind::Scalar, output: Some(output) }).unwrap();
        let output = field(2, L::Scalar(ScalarType::Bool).maybe());
        let schema = input.schema().concat(&Schema::new(vec![output.clone()]).unwrap()).unwrap();
        let mark = Relation::new(schema, RelationNode::Mark { input, dependent, arguments, condition: None, comparison: Expr::Literal(Value::Bool(true)), output }).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        for relation in [apply, mark] {
            assert_eq!(parameter_types(&relation, &[Value::I64(-1)], EmissionMode::Execution), [L::Scalar(ScalarType::I64).maybe()]);
            let compiled = super::super::compiled::CompiledQuery::new();
            let physical = PhysicalNode::lower(Arc::new(relation));
            for mode in [EmissionMode::ArrowFields, EmissionMode::Execution] {
                let parameters = [L::Scalar(ScalarType::I64)];
                let fields = compiled.emit_schema(&physical, &parameters, &memory, mode).unwrap();
                let tree = compiled.emit(&physical, &parameters, &memory, mode).unwrap();
                assert_eq!(fields.schema(), tree.schema());
                assert_eq!(tree.child(1).unwrap().schema().fields()[0].data_type, parameters[0]);
            }
        }
        assert_eq!(memory.used_bytes(), 0);
    }
}

impl super::aggregate::AggregateSchema for EmittedRelation {
    fn schema(&self) -> &Schema { self.schema() }
    fn aggregates(&self) -> Result<&[super::AggregateTypes]> { self.aggregates() }
}
