use rtdb_plan::EmissionMode;
use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, PhysicalNode, Relation, RelationNode, Schema, UnaryOp};
use rtdb_value::{logical::{LogicalType as L, ScalarType}, error::Result};

use rtdb_plan::{SchemaAppend, SchemaDependent, SchemaMap, SchemaPair, SchemaRule, SchemaSource};
use crate::invalid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod schema_step;
use schema_step::{BinaryRule, NodeShape, OperandCheck, SourceRule, UnaryRule};

#[cfg(test)]
fn parameter_types(relation: &Relation, values: &[rtdb_value::value::Value], mode: EmissionMode) -> Vec<L> {
    declared_value_types(&declared_parameter_types(relation, values.len(), mode), values)
}

/// Each value's type: the plan's `declared` parameter type, unless the value is a null that type cannot hold.
pub fn declared_value_types(declared: &[Option<L>], values: &[rtdb_value::value::Value]) -> Vec<L> {
    declared.iter().zip(values).map(|(declared, value)| {
        declared.as_ref().filter(|ty| schema_step::keeps_declared(matches!(value, rtdb_value::value::Value::Null), ty.nullable())).cloned().unwrap_or_else(|| value.logical_type())
    }).collect()
}

/// Each bound field's type: the plan's `declared` parameter type, or the field's own in `mode`.
pub fn declared_field_types(declared: &[Option<L>], fields: &[L], mode: EmissionMode) -> Vec<L> {
    declared.iter().zip(fields).map(|(declared, field)| {
        declared.clone().unwrap_or_else(|| mode.field_type(field))
    }).collect()
}

pub(super) fn declared_parameter_types(relation: &Relation, width: usize, mode: EmissionMode) -> Vec<Option<L>> {
    fn collect(relation: &Relation, declarations: &mut [Option<L>], local: &mut Vec<usize>, mode: EmissionMode) {
        for expression in relation.expressions() {
            expression.visit(&mut |expression| {
                if let Expr::Parameter { index, data_type } = expression
                    && schema_step::declares(local.contains(index), matches!(data_type, L::Nothing | L::Null))
                {
                    declare(declarations, *index, mode.field_type(data_type));
                }
            });
        }
        if let RelationNode::Apply { input, dependent, arguments, .. } | RelationNode::Mark { input, dependent, arguments, .. } = relation.node() {
            collect(input, declarations, local, mode);
            let outer = local.len();
            local.extend(arguments.iter().map(|(index, _)| *index));
            collect(dependent, declarations, local, mode);
            local.truncate(outer);
        } else {
            for child in relation.children() { collect(child, declarations, local, mode); }
        }
    }
    let mut declarations = vec![None; width];
    collect(relation, &mut declarations, &mut Vec::new(), mode);
    declarations
}

/// Adds one more use of the parameter at `index`, whose declared type then holds the values of every use.
fn declare(declarations: &mut [Option<L>], index: usize, ty: L) {
    if let Some(declared) = declarations.get_mut(index) {
        *declared = Some(match declared.take() { Some(previous) => L::join_all(&[previous, ty]), None => ty });
    }
}

/// Result fields emitted from the plan and retained with their memory reservation.
pub struct RuntimeSchema { schema: Schema, _reservation: Arc<MemoryReservation> }

#[derive(Clone, Copy)]
struct Emitter<'a> {
    mode: EmissionMode,
    parameters: &'a BTreeMap<usize, L>,
    outer: &'a [Schema],
    reservation: &'a Arc<MemoryReservation>,
    memory: &'a Arc<MemoryBudget>,
}

pub struct EmittedRelation {
    physical: Arc<PhysicalNode>,
    output: Arc<RuntimeSchema>,
    node: EmittedNode,
    operators: crate::compiled::Operators,
}

enum EmittedNode {
    Leaf,
    Unary(Arc<EmittedRelation>),
    Binary(Arc<EmittedRelation>, Arc<EmittedRelation>),
    Aggregate { input: Arc<EmittedRelation>, types: Vec<crate::AggregateTypes> },
}

impl EmittedRelation {
    pub fn schema(&self) -> &Schema { self.output.schema() }
    pub fn output(&self) -> Arc<RuntimeSchema> { Arc::clone(&self.output) }
    pub fn physical(&self) -> &Arc<PhysicalNode> { &self.physical }
    pub fn relation(&self) -> &Arc<Relation> { self.physical.logical() }
    pub fn child(&self, index: usize) -> Result<Arc<Self>> {
        match (&self.node, index) {
            (EmittedNode::Unary(input) | EmittedNode::Aggregate { input, .. } | EmittedNode::Binary(input, _), 0) => Ok(Arc::clone(input)),
            (EmittedNode::Binary(_, right), 1) => Ok(Arc::clone(right)),
            _ => Err(invalid(crate::errors::RUNTIME_PLAN, "Runtime relation child is absent")),
        }
    }
    pub fn aggregates(&self) -> Result<&[crate::AggregateTypes]> {
        match &self.node { EmittedNode::Aggregate { types, .. } => Ok(types), _ => Err(invalid(crate::errors::RUNTIME_PLAN, "Runtime relation is not an aggregate")) }
    }
    pub fn operators(&self) -> &crate::compiled::Operators { &self.operators }
}

impl EmittedRelation {
    pub fn derive(relation: Arc<Relation>, parameters: &[L], memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::emit(PhysicalNode::lower(relation), parameters, memory, EmissionMode::Execution)
    }

    pub fn emit(physical: Arc<PhysicalNode>, parameters: &[L], memory: &Arc<MemoryBudget>, mode: EmissionMode) -> Result<Arc<Self>> {
        let bound = parameters.iter().try_fold(rtdb_plan::relation_allocation_bound(physical.logical())?, |bytes, ty| {
            schema_step::with_parameter(bytes, ty.retained_bytes()?)
                .ok_or_else(|| invalid(crate::errors::RUNTIME_SCHEMA_SIZE, "Runtime schema allocation exceeds addressable memory"))
        })?;
        let reservation = memory.reserve(bound)?;
        let parameters = parameters.iter().enumerate().map(|(index, ty)| (index, ty.clone())).collect();
        relation_types(&physical, &Emitter { mode, parameters: &parameters, outer: &[], reservation: &reservation, memory })
    }
}

impl RuntimeSchema {
    pub fn fixed(schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let reservation = memory.reserve(rtdb_plan::schema_allocation_bound(schema)?)?;
        Ok(Arc::new(Self { schema: schema.clone(), _reservation: reservation }))
    }
    pub fn schema(&self) -> &Schema { &self.schema }
}

fn runtime_scan_type(table: &rtdb_plan::TableBinding, field: &Field) -> L {
    if schema_step::scans_null(table.source().is_system(), table.columns.contains_key(&field.name)) {
        L::Null
    } else {
        rtdb_columnar::execution_type(&field.data_type)
    }
}

fn field_type(field: &Field, data_type: L) -> Field { let mut field = field.clone(); field.data_type = data_type; field }
fn relation_types(physical: &Arc<PhysicalNode>, emitter: &Emitter<'_>) -> Result<Arc<EmittedRelation>> {
    stacker::maybe_grow(256 * 1024, 2 * 1024 * 1024, || relation_types_at(physical, emitter))
}

fn relation_types_at(physical: &Arc<PhysicalNode>, emitter: &Emitter<'_>) -> Result<Arc<EmittedRelation>> {
    let mut children = Vec::new();
    let mut aggregates = None;
    let mut inputs = physical.children().iter();
    let mut child = || {
        let input = inputs.next().ok_or_else(|| invalid(crate::errors::RUNTIME_PLAN, "Runtime relation child is absent"))?;
        let runtime = relation_types(input, emitter)?;
        let schema = runtime.schema().clone();
        children.push(runtime);
        Ok::<_, rtdb_value::error::Anomaly>(schema)
    };
    let schema = match rtdb_plan::schema_step(physical.operator()) {
        SchemaRule::Source(source) => source_schema(source, physical.schema(), emitter)?,
        SchemaRule::Map(rule) => mapped_schema(rule, child()?, emitter)?,
        SchemaRule::Append(rule) => appended_schema(rule, child()?, emitter)?,
        SchemaRule::Aggregate(groups, expressions) => {
            let (schema, types) = aggregate_schema(groups, expressions, &child()?, emitter)?;
            aggregates = Some(types);
            schema
        }
        SchemaRule::Pair(rule) => pair_schema(rule, child()?, child()?, physical.schema(), emitter)?,
        SchemaRule::Dependent(arguments, rule) => {
            let input = child()?;
            let runtime = dependent_relation(physical, emitter, &input, arguments)?;
            let schema = dependent_schema(rule, &input, runtime.schema(), emitter)?;
            children.push(runtime);
            schema
        }
    };
    let node = emitted_node(&children, aggregates)?;
    Ok(Arc::new(EmittedRelation { physical: Arc::clone(physical), output: Arc::new(RuntimeSchema { schema, _reservation: Arc::clone(emitter.reservation) }), node,
        operators: Default::default() }))
}

fn dependent_relation(
    physical: &PhysicalNode, emitter: &Emitter<'_>, input: &Schema, arguments: &[(usize, Expr)],
) -> Result<Arc<EmittedRelation>> {
    let mut bound = emitter.parameters.clone();
    rtdb_value::walks::each(&mut bound, arguments.iter(), |bound, (index, expr)| -> Result<()> {
        bound.insert(*index, expression_type(expr, input, emitter)?);
        Ok(())
    })?;
    let scopes = schema_step::dependent_scopes(emitter.outer.to_vec(), input.clone());
    let second = physical.children().get(1)
        .ok_or_else(|| invalid(crate::errors::RUNTIME_PLAN, "Runtime relation child is absent"))?;
    relation_types(second, &Emitter { parameters: &bound, outer: &scopes, ..*emitter })
}

fn source_schema(
    source: SchemaSource<&Vec<Vec<Expr>>, &Vec<Vec<Vec<Expr>>>, &rtdb_plan::Scan, &Arc<rtdb_plan::MaterializedBinding>, &Expr, &Field>,
    declared: &Schema, emitter: &Emitter<'_>,
) -> Result<Schema> {
    match source {
        SchemaSource::Declared => Ok(declared.clone()),
        SchemaSource::Values(rows) => literal_schema(declared, std::slice::from_ref(rows), emitter),
        SchemaSource::Pages(pages) => literal_schema(declared, pages, emitter),
        SchemaSource::Scan(scan) => scan_schema(scan, emitter),
        SchemaSource::Reference(binding) => Ok(relation_types(&PhysicalNode::lower(Arc::clone(&binding.relation)), emitter)?.schema().clone()),
        SchemaSource::Elements(expr, element) => {
            let types = expression_type(expr, &Schema::default(), emitter)?.legs().into_iter().map(|ty| match ty.unencoded() {
                L::List { kind: rtdb_value::logical::ListKind::List | rtdb_value::logical::ListKind::Set | rtdb_value::logical::ListKind::FixedSizeList(_), element } => *element,
                _ => L::Null,
            }).collect::<Vec<_>>();
            Schema::new(vec![field_type(element, L::join_all(&types))])
        }
    }
}

fn mapped_schema(
    rule: SchemaMap<&Vec<rtdb_plan::NamedExpr>, &Expr, &Vec<rtdb_plan::SortExpr>, ColumnId>,
    input: Schema, emitter: &Emitter<'_>,
) -> Result<Schema> {
    match rule {
        SchemaMap::Project(expressions, extend) => {
            let fields = expressions.iter().map(|expr| {
                let ty = expression_type(&expr.expr, &input, emitter)?;
                let mut field = expr.field.clone();
                field.data_type = schema_step::output_type(ty == expr.expr.data_type(), field.data_type, || ty);
                Ok(field)
            }).collect::<Result<Vec<_>>>()?;
            Schema::new(schema_step::projection_fields(extend, || input.fields().to_vec(), fields))
        }
        SchemaMap::Filter(predicate) => {
            expression_type(predicate, &input, emitter)?;
            Ok(input)
        }
        SchemaMap::Sort(order_by) => {
            for order in order_by { expression_type(&order.expr, &input, emitter)?; }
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
            for order in order_by { expression_type(&order.expr, &input, emitter)?; }
            for expr in expressions { fields.push(field_type(&expr.field, expr.function.result_type(&input)?)); }
        }
        SchemaAppend::Ordinality(field) => fields.push(field.clone()),
        SchemaAppend::Effect(args, output) => {
            for arg in args { expression_type(arg, &input, emitter)?; }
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

fn aggregate_schema(
    groups: &[rtdb_plan::NamedExpr], expressions: &[rtdb_plan::AggregateExpr], input: &Schema, emitter: &Emitter<'_>,
) -> Result<(Schema, Vec<crate::AggregateTypes>)> {
    let mut fields = groups.iter().map(|group| Ok(field_type(&group.field, expression_type(&group.expr, input, emitter)?))).collect::<Result<Vec<_>>>()?;
    let mut aggregates = Vec::new();
    for expression in expressions {
        let types = aggregate_types(expression, input, groups.is_empty(), emitter)?;
        fields.push(field_type(&expression.field, types.output_type().clone()));
        aggregates.push(types);
    }
    Ok((Schema::new(fields)?, aggregates))
}

fn pair_schema(
    rule: SchemaPair<rtdb_plan::JoinKind, &Option<Expr>>, left: Schema, right: Schema, declared: &Schema, emitter: &Emitter<'_>,
) -> Result<Schema> {
    match rule {
        SchemaPair::Let => Ok(right),
        SchemaPair::Join(kind, condition) => {
            if let Some(condition) = condition { expression_type(condition, &left.concat(&right)?, emitter)?; }
            kind.result_schema(&left, &right)
        }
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
            for predicate in condition.iter().chain([comparison]) { expression_type(predicate, &comparison_schema, emitter)?; }
            input.concat(&Schema::new(vec![field_type(output, L::Scalar(ScalarType::Bool).maybe())])?)
        }
        SchemaDependent::Apply(kind, output) => kind.result_schema(input, dependent, output.as_ref()),
    }
}

/// The fields of rows that stand in the plan. A field keeps its declared type where every cell has the type it was planned with.
fn literal_schema(declared: &Schema, pages: &[Vec<Vec<Expr>>], emitter: &Emitter<'_>) -> Result<Schema> {
    Schema::new(declared.fields().iter().enumerate().map(|(index, field)| {
        let cells = pages.iter().flatten().map(|row| row.get(index)
            .ok_or_else(|| invalid(crate::errors::RUNTIME_PLAN, "A literal row is shorter than its schema"))).collect::<Result<Vec<_>>>()?;
        let types = cells.iter().map(|cell| expression_type(cell, &Schema::default(), emitter)).collect::<Result<Vec<_>>>()?;
        let agrees = cells.iter().map(|cell| cell.data_type()).eq(types.iter().cloned());
        let mut field = field.clone();
        field.data_type = schema_step::output_type(agrees, field.data_type, || L::join_all(&types));
        Ok(field)
    }).collect::<Result<_>>()?)
}

fn scan_schema(scan: &rtdb_plan::Scan, emitter: &Emitter<'_>) -> Result<Schema> {
    let schema = Schema::new(scan.columns.iter().map(|field| match emitter.mode {
        EmissionMode::ArrowFields => field.clone(),
        EmissionMode::Execution => field_type(field, runtime_scan_type(&scan.table, field)),
    }).collect())?;
    for filter in [&scan.valid_time, &scan.system_time] { check_temporal(filter, emitter)?; }
    for predicate in &scan.predicates { expression_type(predicate, &schema, emitter)?; }
    Ok(schema)
}

/// Refuses a bound of a temporal filter that has no type. A bound reads no column.
fn check_temporal(filter: &rtdb_plan::TemporalFilter, emitter: &Emitter<'_>) -> Result<()> {
    match filter {
        rtdb_plan::TemporalFilter::At(at) => { expression_type(at, &Schema::default(), emitter)?; }
        rtdb_plan::TemporalFilter::FromTo { from, to } | rtdb_plan::TemporalFilter::Between { from, to } => {
            expression_type(from, &Schema::default(), emitter)?;
            expression_type(to, &Schema::default(), emitter)?;
        }
        rtdb_plan::TemporalFilter::Default | rtdb_plan::TemporalFilter::All => {}
    }
    Ok(())
}

fn aggregate_types(expression: &rtdb_plan::AggregateExpr, input: &Schema, global: bool, emitter: &Emitter<'_>) -> Result<crate::AggregateTypes> {
    let input_type = expression.argument.as_ref().map(|argument| expression_type(argument, input, emitter)).transpose()?.unwrap_or(L::Nothing);
    if let Some(filter) = &expression.filter { expression_type(filter, input, emitter)?; }
    for order in &expression.order_by { expression_type(&order.expr, input, emitter)?; }
    crate::reduction::aggregate_types(expression, input_type, global, emitter.mode)
}

/// The node over its emitted `children`. `aggregates` are the types of an aggregation, and `None` for every other operator.
fn emitted_node(children: &[Arc<EmittedRelation>], aggregates: Option<Vec<crate::AggregateTypes>>) -> Result<EmittedNode> {
    match (schema_step::node_shape(children.len(), aggregates.is_some()), children) {
        (Some(NodeShape::Leaf), _) => Ok(EmittedNode::Leaf),
        (Some(NodeShape::Aggregate), [input, ..]) =>
            Ok(EmittedNode::Aggregate { input: Arc::clone(input), types: aggregates.unwrap_or_default() }),
        (Some(NodeShape::Unary), [input, ..]) => Ok(EmittedNode::Unary(Arc::clone(input))),
        (Some(NodeShape::Binary), [left, right, ..]) => Ok(EmittedNode::Binary(Arc::clone(left), Arc::clone(right))),
        (None | Some(NodeShape::Aggregate | NodeShape::Unary | NodeShape::Binary), _) =>
            Err(invalid(crate::errors::RUNTIME_PLAN, "A physical node has more than two inputs")),
    }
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
        Expr::Column { id, .. } => input.get(*id).ok_or_else(|| invalid(crate::errors::RUNTIME_COLUMN, "Runtime input column is absent"))?.data_type.clone(),
        Expr::Parameter { index, data_type } => schema_step::parameter_type(
            emitter.parameters.get(index).cloned(), *data_type == L::Nothing, L::Null,
            || emitter.mode.field_type(data_type),
        ),
        Expr::Correlated { depth, id, data_type } => schema_step::outer_scope(emitter.outer, *depth)
            .and_then(|schema| schema.get(*id)).map_or_else(|| data_type.clone(), |field| field.data_type.clone()),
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
        rtdb_value::walks::each(&mut types, branches.iter(), |types, (test, value)| -> Result<()> {
            let candidate = child(test)?;
            if let Some(operand) = &operand {
                rtdb_plan::validate_equality_types(operand, &candidate)?;
            }
            types.push(child(value)?);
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
            let actual = input.get(field.id).ok_or_else(|| invalid(crate::errors::RUNTIME_COLUMN, "Raw record input column is absent"))?;
            Ok((field.name.clone(), actual.data_type.clone()))
        }).collect::<Result<_>>()?),
        Expr::Field { expr, name, data_type } => {
            let ty = child(expr)?;
            if ty == expr.data_type() { data_type.clone() } else { rtdb_plan::field_type(&ty, name) }
        }
        Expr::Subscript { expr, index, .. } => scalar_result_type(rtdb_plan::ScalarId::Nth, &[child(expr)?, child(index)?])?,
        _ => predicate_type(expr, input, emitter)?,
    })
}

fn predicate_type(expr: &Expr, input: &Schema, emitter: &Emitter<'_>) -> Result<L> {
    let child = |expr: &Expr| expression_type(expr, input, emitter);
    Ok(match expr {
        Expr::Between { operand,low,high,symmetric,order } => {
            let (operand,low,high) = (child(operand)?,child(low)?,child(high)?);
            rtdb_plan::validate_predicate_comparison_types(&operand,&low)?;
            rtdb_plan::validate_predicate_comparison_types(&operand,&high)?;
            Expr::Between { operand: Box::new(typed(operand)),low: Box::new(typed(low)),high: Box::new(typed(high)),symmetric: *symmetric,order: *order }.data_type()
        },
        Expr::In { expr, values, negated } => {
            let expression = Expr::In { expr: Box::new(typed(child(expr)?)), values: values.iter().map(|value| child(value).map(typed)).collect::<Result<_>>()?, negated: *negated };
            rtdb_plan::validate_equality_expression(&expression)?;
            expression.data_type()
        }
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
    if id == Coalesce { return coalesce_type(args, input, emitter); }
    if id == RegexpReplace && let [source, Expr::Literal(rtdb_value::value::Value::Utf8(pattern)),
        Expr::Literal(rtdb_value::value::Value::Utf8(replacement)), tail @ ..] = args
    {
        return replacement_type(expression_type(source, input, emitter)?, (pattern, replacement, tail), return_type, emitter);
    }
    let types = args.iter().map(|arg| expression_type(arg, input, emitter)).collect::<Result<Vec<_>>>()?;
    if matches!(id, NullEq | DistinctFrom | Nullif) && let [left, right] = types.as_slice() {
        rtdb_plan::validate_equality_types(left, right)?;
    }
    if args.iter().map(Expr::data_type).eq(types.iter().cloned()) { return Ok(return_type.clone()); }
    // What a function gives beside NULL is in its own result rule, which every overload must have.
    scalar_result_type(id, &types)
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
        let allocation = rtdb_budget::allocation::AllocationScope::new(emitter.memory)?;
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
    use rtdb_value::value::Value;

    fn field(id: u32, ty: L) -> Field { Field { id: ColumnId(id), name: format!("c{id}"), qualifier: None, qualified_only: false, unnamed: false, data_type: ty } }
    fn parameter(id: u32, ty: L) -> Arc<Relation> {
        Arc::new(Relation::new(Schema::new(vec![field(id, ty.clone())]).unwrap(), RelationNode::Values { rows: vec![vec![Expr::Parameter { index: 0, data_type: ty }]] }).unwrap())
    }

    #[test]
    fn unknown_parameter_annotations_infer_the_admitted_cell_type() {
        let input = parameter(0, L::Null);
        assert_eq!(parameter_types(&input, &[Value::I64(7)], EmissionMode::Execution), [L::Scalar(ScalarType::I64)]);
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
        for relation in [&apply, &mark] {
            assert_eq!(parameter_types(relation, &[Value::I64(-1)], EmissionMode::Execution), [L::Scalar(ScalarType::I64).maybe()]);
        }
    }
}

impl crate::aggregate::AggregateSchema for EmittedRelation {
    fn schema(&self) -> &Schema { self.schema() }
    fn aggregates(&self) -> Result<&[crate::AggregateTypes]> { self.aggregates() }
}
