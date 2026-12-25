use rtdb_plan::EmissionMode;
use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, PhysicalNode, PhysicalOperator as Op, Relation, RelationNode, Schema, UnaryOp};
use rtdb_value::{logical::{LogicalType as L, ScalarType}, error::Result};

use crate::invalid;

#[cfg(test)]
fn parameter_types(relation: &Relation, values: &[rtdb_value::value::Value], mode: EmissionMode) -> Vec<L> {
    declared_value_types(&declared_parameter_types(relation, values.len(), mode), values)
}

/// Each value's type: the plan's `declared` parameter type, unless the value is a null that type cannot hold.
pub fn declared_value_types(declared: &[Option<L>], values: &[rtdb_value::value::Value]) -> Vec<L> {
    declared.iter().zip(values).map(|(declared, value)| {
        declared.as_ref().filter(|ty| !matches!(value, rtdb_value::value::Value::Null) || ty.nullable()).cloned().unwrap_or_else(|| value.logical_type())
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
                if let Expr::Parameter { index, data_type } = expression {
                    if local.contains(index) || matches!(data_type, L::Nothing | L::Null) { return; }
                    if let Some(declared) = declarations.get_mut(*index) {
                        let ty = mode.field_type(data_type);
                        *declared = Some(match declared.take() { Some(previous) => L::join_all(&[previous, ty]), None => ty });
                    }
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
            ty.retained_bytes()?.checked_mul(4)
                .and_then(|size| size.checked_add(512))
                .and_then(|size| bytes.checked_add(size))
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
    if table.source().is_system() && !table.columns.contains_key(&field.name) {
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
    let type_of = |expr: &Expr, input: &Schema| expression_type(expr, input, emitter);
    let mut children = Vec::new();
    let mut aggregates = Vec::new();
    let mut inputs = physical.children().iter();
    let mut child = || {
        let input = inputs.next().ok_or_else(|| invalid(crate::errors::RUNTIME_PLAN, "Runtime relation child is absent"))?;
        let runtime = relation_types(input, emitter)?;
        let schema = runtime.schema().clone();
        children.push(runtime);
        Ok::<_, rtdb_value::error::Anomaly>(schema)
    };
    let second = || physical.children().get(1)
        .ok_or_else(|| invalid(crate::errors::RUNTIME_PLAN, "Runtime relation child is absent"));
    let literal_schema = |pages: &[Vec<Vec<Expr>>]| {
        Schema::new(physical.schema().fields().iter().enumerate().map(|(index, field)| {
            let cells = pages.iter().flatten().map(|row| row.get(index)
                .ok_or_else(|| invalid(crate::errors::RUNTIME_PLAN, "A literal row is shorter than its schema"))).collect::<Result<Vec<_>>>()?;
            let types = cells.iter().map(|cell| type_of(cell, &Schema::default())).collect::<Result<Vec<_>>>()?;
            Ok(if cells.iter().map(|cell| cell.data_type()).eq(types.iter().cloned()) { field.clone() } else { field_type(field, L::join_all(&types)) })
        }).collect::<Result<_>>()?)
    };
    let schema = match physical.operator() {
        Op::ArrowLiteralPages { .. } => physical.schema().clone(),
        Op::Values { rows } => literal_schema(std::slice::from_ref(rows))?,
        Op::LiteralPages { pages } => literal_schema(pages)?,
        Op::Scan { scan, .. } => {
            let schema = Schema::new(scan.columns.iter().map(|field| match emitter.mode {
                EmissionMode::ArrowFields => field.clone(),
                EmissionMode::Execution => field_type(field, runtime_scan_type(&scan.table, field)),
            }).collect())?;
            for filter in [&scan.valid_time, &scan.system_time] {
                match filter {
                    rtdb_plan::TemporalFilter::At(at) => { type_of(at, &Schema::default())?; }
                    rtdb_plan::TemporalFilter::FromTo { from, to } | rtdb_plan::TemporalFilter::Between { from, to } => {
                        type_of(from, &Schema::default())?;
                        type_of(to, &Schema::default())?;
                    }
                    rtdb_plan::TemporalFilter::Default | rtdb_plan::TemporalFilter::All => {}
                }
            }
            for predicate in &scan.predicates { type_of(predicate, &schema)?; }
            schema
        }
        Op::Project { expressions } | Op::Extend { expressions } | Op::Rename { expressions, .. } => {
            let input = child()?;
            let fields = expressions.iter().map(|expr| {
                let ty = type_of(&expr.expr, &input)?;
                Ok(if ty == expr.expr.data_type() { expr.field.clone() } else { field_type(&expr.field, ty) })
            }).collect::<Result<Vec<_>>>()?;
            if matches!(physical.operator(), Op::Extend { .. }) {
                Schema::new(input.fields().iter().cloned().chain(fields).collect())?
            } else { Schema::new(fields)? }
        }
        Op::Let { .. } => { child()?; child()? }
        Op::Reference { binding } => relation_types(&PhysicalNode::lower(Arc::clone(&binding.relation)), emitter)?.schema().clone(),
        Op::Filter { predicate, .. } => {
            let input = child()?;
            type_of(predicate, &input)?;
            input
        }
        Op::Sort { order_by } | Op::SortLimit { order_by, .. } => {
            let input = child()?;
            for order in order_by { type_of(&order.expr, &input)?; }
            input
        }
        Op::Limit { .. } | Op::Distinct => child()?,
        Op::PatchGaps { document, .. } => {
            let input = child()?;
            Schema::new(input.fields().iter().map(|field| {
                if field.id == document { field_type(field, field.data_type.clone().maybe()) } else { field.clone() }
            }).collect())?
        }
        Op::Join { kind, condition, .. } => {
            let (left, right) = (child()?, child()?);
            if let Some(condition) = condition { type_of(condition, &left.concat(&right)?)?; }
            kind.result_schema(&left, &right)?
        }
        Op::Set { .. } => {
            let (left, right) = (child()?, child()?);
            Schema::new(physical.schema().fields().iter().zip(left.fields().iter().zip(right.fields())).map(|(field, (left, right))| field_type(field, left.data_type.join(&right.data_type))).collect())?
        }
        Op::Aggregate { groups, aggregates: expressions } => {
            let input = child()?;
            let mut fields = groups.iter().map(|group| Ok(field_type(&group.field, type_of(&group.expr, &input)?))).collect::<Result<Vec<_>>>()?;
            for expression in expressions {
                let input_type = expression.argument.as_ref().map(|argument| type_of(argument, &input)).transpose()?.unwrap_or(L::Nothing);
                if let Some(filter) = &expression.filter { type_of(filter, &input)?; }
                for order in &expression.order_by { type_of(&order.expr, &input)?; }
                let types = crate::reduction::aggregate_types(expression, input_type, groups.is_empty(), emitter.mode)?;
                fields.push(field_type(&expression.field, types.output_type().clone()));
                aggregates.push(types);
            }
            Schema::new(fields)?
        }
        Op::Window { expressions, order_by, .. } => {
            let input = child()?;
            for order in order_by { type_of(&order.expr, &input)?; }
            let mut fields = input.fields().to_vec();
            for expr in expressions { fields.push(field_type(&expr.field, expr.function.result_type(&input)?)); }
            Schema::new(fields)?
        }
        Op::List { expr, element, .. } | Op::ColumnTable { expr, element } => {
            let types = type_of(expr, &Schema::default())?.legs().into_iter().map(|ty| match ty.unencoded() {
                L::List { kind: rtdb_value::logical::ListKind::List | rtdb_value::logical::ListKind::Set | rtdb_value::logical::ListKind::FixedSizeList(_), element } => *element,
                _ => L::Null,
            }).collect::<Vec<_>>();
            Schema::new(vec![field_type(element, L::join_all(&types))])?
        }
        Op::Ordinality { field, .. } => {
            let input = child()?;
            Schema::new(input.fields().iter().cloned().chain([field.clone()]).collect())?
        }
        Op::Effect { args, output, .. } => {
            let input = child()?;
            for arg in args { type_of(arg, &input)?; }
            Schema::new(input.fields().iter().cloned().chain([output.clone()]).collect())?
        }
        Op::Unnest { expr, element, ordinality, outer: nullable } => {
            let input = child()?;
            let ty = rtdb_plan::unnest_element_type(&type_of(expr, &input)?);
            let mut fields = input.fields().to_vec();
            fields.push(field_type(element, if nullable { ty.maybe() } else { ty }));
            fields.extend(ordinality.iter().cloned());
            Schema::new(fields)?
        }
        Op::Mark { arguments, condition, comparison, output } => {
            let input = child()?;
            let mut bound = emitter.parameters.clone();
            for (index, expr) in arguments { bound.insert(*index, type_of(expr, &input)?); }
            let mut scopes = emitter.outer.to_vec(); scopes.push(input.clone());
            let dependent_types = relation_types(second()?, &Emitter { parameters: &bound, outer: &scopes, ..*emitter })?;
            let comparison_schema = input.concat(dependent_types.schema())?;
            for predicate in condition.iter().chain([comparison]) { type_of(predicate, &comparison_schema)?; }
            children.push(dependent_types);
            input.concat(&Schema::new(vec![field_type(output, L::Scalar(ScalarType::Bool).maybe())])?)?
        }
        Op::Apply { arguments, kind, output } => {
            let input = child()?;
            let mut bound = emitter.parameters.clone();
            for (index, expr) in arguments { bound.insert(*index, type_of(expr, &input)?); }
            let mut scopes = emitter.outer.to_vec(); scopes.push(input.clone());
            let dependent_types = relation_types(second()?, &Emitter { parameters: &bound, outer: &scopes, ..*emitter })?;
            let dependent = dependent_types.schema().clone();
            children.push(dependent_types);
            kind.result_schema(&input,&dependent,output.as_ref())?
        }
    };
    let node = match children.as_slice() {
        [] => EmittedNode::Leaf,
        [input] if matches!(physical.operator(), Op::Aggregate { .. }) =>
            EmittedNode::Aggregate { input: Arc::clone(input), types: aggregates },
        [input] => EmittedNode::Unary(Arc::clone(input)),
        [left, right] => EmittedNode::Binary(Arc::clone(left), Arc::clone(right)),
        _ => return Err(invalid(crate::errors::RUNTIME_PLAN, "A physical node has more than two inputs")),
    };
    Ok(Arc::new(EmittedRelation { physical: Arc::clone(physical), output: Arc::new(RuntimeSchema { schema, _reservation: Arc::clone(emitter.reservation) }), node,
        operators: Default::default() }))
}

fn coalesce_type(args: &[Expr], input: &Schema, emitter: &Emitter<'_>) -> Result<L> {
    rtdb_lang::types::try_coalesce_type(args.iter().map(|arg| expression_type(arg, input, emitter)))
}

fn typed(data_type: L) -> Expr { Expr::column(ColumnId(0), data_type) }
fn expression_type(expr: &Expr, input: &Schema, emitter: &Emitter<'_>) -> Result<L> {
    stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || expression_type_at(expr, input, emitter))
}
fn expression_type_at(expr: &Expr, input: &Schema, emitter: &Emitter<'_>) -> Result<L> {
    let child = |expr: &Expr| expression_type(expr, input, emitter);
    Ok(match expr {
        Expr::Literal(value) => value.logical_type(),
        Expr::DurationLiteral(_) => expr.data_type(),
        Expr::Column { id, .. } => input.get(*id).ok_or_else(|| invalid(crate::errors::RUNTIME_COLUMN, "Runtime input column is absent"))?.data_type.clone(),
        Expr::Parameter { index, data_type } => emitter.parameters.get(index).cloned().unwrap_or_else(|| if *data_type == L::Nothing { L::Null } else { emitter.mode.field_type(data_type) }),
        Expr::Correlated { depth, id, data_type } => emitter.outer.iter().rev().nth(*depth).and_then(|schema| schema.get(*id)).map_or_else(|| data_type.clone(), |field| field.data_type.clone()),
        Expr::Cast { expr, plan } => {
            let source = child(expr)?;
            plan.target.validate_source(&source)?;
            plan.target.result_type(&source)
        }
        Expr::Unary { op, expr } => {
            let ty = child(expr)?;
            if *op == UnaryOp::BitNot { return scalar_result_type(rtdb_plan::ScalarId::BitNot, &[rtdb_columnar::execution_type(&ty)]); }
            if ty == expr.data_type() { return Ok(Expr::unary(*op, typed(ty)).data_type()); }
            if ty == L::Null && matches!(op, UnaryOp::Negate | UnaryOp::BitNot | UnaryOp::Not) { L::Null }
            else { Expr::unary(*op, typed(ty)).data_type() }
        }
        Expr::Binary { op, left, right } => {
            let (left_type, right_type) = (child(left)?, child(right)?);
            if matches!(op,BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq) { rtdb_plan::validate_predicate_comparison_types(&left_type,&right_type)?; }
            if matches!(op, BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom) { rtdb_plan::validate_equality_types(&left_type, &right_type)?; }
            if matches!(op, BinaryOp::BitAnd | BinaryOp::BitOr | BinaryOp::BitXor | BinaryOp::ShiftLeft | BinaryOp::ShiftRight) {
                let left = Expr::Parameter { index: 0, data_type: rtdb_columnar::execution_type(&left_type) };
                let right = Expr::Parameter { index: 1, data_type: rtdb_columnar::execution_type(&right_type) };
                let expression = Expr::binary(*op, left, right);
                expression.validate_columns(&Default::default())?;
                return Ok(expression.data_type());
            }
            if left_type == left.data_type() && right_type == right.data_type() { return Ok(expr.data_type()); }
            if (left_type == L::Null || right_type == L::Null) && !matches!(op, BinaryOp::And | BinaryOp::Or | BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom) { L::Null }
            else {
                // The type of a parameter can be known here first, so an operator that nothing computes is refused here too.
                Expr::operator(*op, typed(left_type), typed(right_type))?.data_type()
            }
        }
        Expr::Call { dispatch, args, return_type } => {
            use rtdb_plan::ScalarId::*;
            let id = dispatch.scalar_id();
            if id == Coalesce { return coalesce_type(args, input, emitter); }
            if id == RegexpReplace && let [source, Expr::Literal(rtdb_value::value::Value::Utf8(pattern)),
                Expr::Literal(rtdb_value::value::Value::Utf8(replacement)), tail @ ..] = args.as_slice()
            {
                let source = child(source)?;
                if source == L::Null { return Ok(L::Null); }
                if !rtdb_lang::TypePattern::Text.matches(&source) {
                    return Err(invalid(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "REGEXP_REPLACE requires text input"));
                }
                if let Some(tail) = tail.iter().map(|arg| match arg { Expr::Literal(value) => Some(value), _ => None }).collect::<Option<Vec<_>>>() {
                    let allocation = rtdb_budget::allocation::AllocationScope::new(emitter.memory)?;
                    rtdb_lang::regex::CompiledReplacement::for_call(pattern, replacement, &tail, &allocation)?;
                }
                return Ok(return_type.clone());
            }
            let types = args.iter().map(child).collect::<Result<Vec<_>>>()?;
            if matches!(id, NullEq | DistinctFrom | Nullif) && let [left, right] = types.as_slice() {
                rtdb_plan::validate_equality_types(left, right)?;
            }
            if args.iter().map(Expr::data_type).eq(types.iter().cloned()) { return Ok(return_type.clone()); }
            // What a function gives beside NULL is in its own result rule, which every overload must have.
            scalar_result_type(id, &types)?
        }
        Expr::Between { operand,low,high,symmetric,order } => {
            let (operand,low,high) = (child(operand)?,child(low)?,child(high)?);
            rtdb_plan::validate_predicate_comparison_types(&operand,&low)?;
            rtdb_plan::validate_predicate_comparison_types(&operand,&high)?;
            Expr::Between { operand: Box::new(typed(operand)),low: Box::new(typed(low)),high: Box::new(typed(high)),symmetric: *symmetric,order: *order }.data_type()
        },
        Expr::SimpleCase { operand, branches, otherwise } => {
            let operand = child(operand)?;
            let mut types = Vec::with_capacity(branches.len() + 1);
            for (candidate,value) in branches { rtdb_plan::validate_equality_types(&operand,&child(candidate)?)?;types.push(child(value)?); }
            types.push(child(otherwise)?);
            L::join_all(&types)
        }
        Expr::Case { branches, otherwise } => {
            let mut types = branches.iter().map(|(condition, value)| { child(condition)?; child(value) }).collect::<Result<Vec<_>>>()?; types.push(child(otherwise)?); L::join_all(&types)
        }
        Expr::Coalesce(args) => coalesce_type(args, input, emitter)?,
        Expr::List(args) => L::list(L::join_all(&args.iter().map(child).collect::<Result<Vec<_>>>()?)),
        Expr::Struct(fields) => L::Struct(fields.iter().map(|(name, expr)| Ok((name.clone(), child(expr)?))).collect::<Result<_>>()?),
        Expr::RowCopy(fields) => L::Struct(fields.iter().map(|field| {
            let actual = input.get(field.id).ok_or_else(|| invalid(crate::errors::RUNTIME_COLUMN, "Raw record input column is absent"))?;
            Ok((field.name.clone(), actual.data_type.clone()))
        }).collect::<Result<_>>()?),
        Expr::Field { expr, name, data_type } => {
            let ty = child(expr)?;
            if ty == expr.data_type() { return Ok(data_type.clone()); }
            rtdb_plan::field_type(&ty, name)
        }
        Expr::Subscript { expr, index, .. } => scalar_result_type(rtdb_plan::ScalarId::Nth, &[child(expr)?, child(index)?])?,
        Expr::In { expr, values, negated } => {
            let expression = Expr::In { expr: Box::new(typed(child(expr)?)), values: values.iter().map(|value| child(value).map(typed)).collect::<Result<_>>()?, negated: *negated };
            rtdb_plan::validate_equality_expression(&expression)?;
            expression.data_type()
        }
        Expr::Like { expr: value, pattern, case_insensitive, .. } => {
            let (value_type, pattern_type) = (child(value)?, child(pattern)?);
            scalar_result_type(if *case_insensitive { rtdb_plan::ScalarId::Ilike } else { rtdb_plan::ScalarId::Like }, &[value_type, pattern_type])?
        }
    })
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
            (rtdb_plan::ScalarId::PgTableIsVisible, L::Scalar(ScalarType::Bool)), (rtdb_plan::ScalarId::IsNull, L::Scalar(ScalarType::Bool)),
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
