use arrow_array::{ListArray, StructArray};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::Fields;
use rtdb_value::logical::ListKind;

use super::*;

impl ProgramRun<'_> {
    pub(super) fn eval_vector_struct(
        &mut self,
        fields: &[(String, ProgramNode)],
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let mut children = StructFields::with_capacity(fields.len());
        for (name, node) in fields {
            let child = self.eval_vector(node, batch, mask, ctx)?.materialize(
                node.data_type(),
                mask.len(),
                ctx,
            )?;
            children.insert(name.clone(), child);
        }
        struct_column(children, mask.len(), ctx)
    }

    pub(super) fn eval_vector_row_copy(
        &self,
        columns: &[(usize, String, LogicalType)],
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let mut children = StructFields::with_capacity(columns.len());
        for (index, name, ty) in columns {
            let child = self.read_vector(batch, *index, ty, mask, ctx)?;
            children.insert(name.clone(), child);
        }
        struct_column(children, mask.len(), ctx)
    }

    pub(super) fn eval_vector_list(
        &mut self,
        items: &[ProgramNode],
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let mut vectors = Vec::with_capacity(items.len());
        let mut element = LogicalType::Nothing;
        for item in items {
            let value = self.eval_vector(item, batch, mask, ctx)?.materialize(
                item.data_type(),
                mask.len(),
                ctx,
            )?;
            element = element.join(&value.logical);
            vectors.push(value);
        }
        let rows = mask.len();
        let size = rtdb_budget::allocation::checked_mul(rows, items.len())?;
        let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_add(
            rtdb_budget::allocation::checked_mul(size, size_of::<(usize, usize)>())?,
            rtdb_budget::allocation::checked_mul(
                rtdb_budget::allocation::checked_add(rows, 1)?,
                size_of::<i32>(),
            )?,
        )?)?;
        i32::try_from(size).map_err(|_| column_index_error())?;
        let list_type = LogicalType::List {
            kind: ListKind::List,
            element: Box::new(element.clone()),
        };
        let field = rtdb_columnar::to_field("value", &list_type)?;
        let DataType::List(child) = field.data_type() else {
            return Err(outside_type("A list has no list field"));
        };
        let values = if vectors.is_empty() {
            arrow_array::new_empty_array(child.data_type())
        } else {
            let vectors = vectors
                .into_iter()
                .map(|value| value.conform(&element, ctx))
                .collect::<Result<Vec<_>>>()?;
            let arrays = vectors
                .iter()
                .map(|value| value.column.array().as_ref())
                .collect::<Vec<_>>();
            let picks = (0..rows)
                .flat_map(|row| (0..items.len()).map(move |item| (item, row)))
                .collect::<Vec<_>>();
            let bound = kernel::interleave_arrays_bound(&arrays, &picks)?;
            let values = kernel::run_bounded_array(&[], bound, ctx.budget, || {
                rtdb_columnar::copy_selected_cells(&arrays, &picks)
            })?;
            Arc::clone(values.array())
        };
        let offsets = (0..=rows)
            .map(|row| (row * items.len()) as i32)
            .collect::<Vec<_>>();
        let array = ListArray::try_new(
            Arc::clone(child),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            values,
            None,
        )
        .map_err(rtdb_columnar::arrow_error)?;
        Vector::new(
            ChargedColumn::built(Arc::new(array), ctx.budget)?,
            list_type,
        )
        .map(BatchValue::Array)
    }

    pub(super) fn eval_vector_field(
        &mut self,
        input: &ProgramNode,
        name: &str,
        ty: &LogicalType,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        if matches!(input.data_type(), LogicalType::Scalar(_)) && !selects_payload(input) {
            return Ok(BatchValue::Scalar(Value::Null));
        }
        if matches!(unwrap_run_const(input), ProgramNode::Lowered(LoweredNode::Call { dispatch, .. })
            | ProgramNode::RowOnly(RowOnlyNode::Call { dispatch, .. })
            if dispatch.evaluation_policy().access == OperandAccess::PatchFields)
        {
            let values = self.eval_field(input, name, EvalInput::Batch(batch), mask, ctx)?;
            return build_values(ty, &values, ctx).map(BatchValue::Array);
        }
        let input = self.eval_vector(input, batch, mask, ctx)?;
        if let BatchValue::Array(vector) = &input
            && let Some(record) = vector.column.array().as_any().downcast_ref::<StructArray>()
            && record.null_count() == 0
            && let LogicalType::Struct(fields) = vector.logical.unencoded()
        {
            let Some((position, field)) = record.fields().find(name) else {
                return Ok(BatchValue::Scalar(Value::Null));
            };
            let logical = fields
                .get(name)
                .cloned()
                .unwrap_or(rtdb_columnar::from_field(field)?);
            return Ok(BatchValue::Array(Vector {
                column: ChargedColumn::shared(Arc::clone(record.column(position))),
                field: Arc::clone(field),
                logical,
            }));
        }
        evaluate_rows(ty, mask.len(), ctx, |row| {
            Ok(match input.read(row)? {
                Value::Struct(fields) => fields.get(name).cloned().unwrap_or(Value::Null),
                _ => Value::Null,
            })
        })
    }
}

fn struct_column(
    children: StructFields<Vector>,
    len: usize,
    ctx: &EvalContext<'_>,
) -> Result<BatchValue> {
    let logical = LogicalType::Struct(
        children
            .iter()
            .map(|(name, child)| (name.clone(), child.logical.clone()))
            .collect(),
    );
    let field = rtdb_columnar::to_field("value", &logical)?;
    let DataType::Struct(fields) = field.data_type() else {
        return Err(outside_type("A struct has no struct field"));
    };
    let array = StructArray::try_new_with_length(
        Fields::clone(fields),
        children
            .into_iter()
            .map(|(_, child)| child.column.into_array())
            .collect(),
        None,
        len,
    )
    .map_err(rtdb_columnar::arrow_error)?;
    let _metadata = ctx.budget.reserve(field.size())?;
    Vector::new(ChargedColumn::shared(Arc::new(array)), logical).map(BatchValue::Array)
}

impl ProgramRun<'_> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn eval_vector_subscript(
        &mut self,
        input: &ProgramNode,
        index: &ProgramNode,
        base: SubscriptBase,
        ty: &LogicalType,
        batch: &ColumnBatch,
        mask: &RowMask,
        ctx: &EvalContext<'_>,
    ) -> Result<BatchValue> {
        let offset = subscript_offset(base);
        if subscript_is_null(input, index, offset) {
            return Ok(BatchValue::Scalar(Value::Null));
        }
        let input = self.eval_vector(input, batch, mask, ctx)?;
        let index = self.eval_vector(index, batch, mask, ctx)?;
        if let BatchValue::Array(vector) = &input
            && let Some((list, element)) = scalar_list(vector)
        {
            let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(
                mask.len(),
                size_of::<Option<u64>>(),
            )?)?;
            let mut indices = arrow_array::builder::UInt64Builder::with_capacity(mask.len());
            for row in 0..mask.len() {
                if row & 0x3ff == 0 {
                    ctx.check_cancelled()?;
                }
                let selected = if list.array().is_null(row) {
                    None
                } else {
                    subscript_index(&index.read(row)?, offset)?.and_then(|index| {
                        let range = list.elements(row);
                        (index < range.len()).then(|| (range.start + index) as u64)
                    })
                };
                indices.append_option(selected);
            }
            let indices = indices.finish();
            let values =
                kernel::take_from_any_indices(list.values().as_ref(), &indices, ctx.budget)?;
            let element = if values.array().logical_null_count() == 0 {
                element
            } else {
                element.maybe()
            };
            return Vector::new(ChargedColumn::shared(Arc::clone(values.array())), element)
                .map(BatchValue::Array);
        }
        evaluate_rows(ty, mask.len(), ctx, |row| {
            subscript_value(&input.read(row)?, &index.read(row)?, offset)
        })
    }
}

enum ListVector<'a> {
    Variable(&'a ListArray),
    Fixed(&'a arrow_array::FixedSizeListArray),
}

impl ListVector<'_> {
    fn array(&self) -> &dyn Array {
        match self {
            Self::Variable(array) => *array,
            Self::Fixed(array) => *array,
        }
    }

    fn values(&self) -> &ArrayRef {
        match self {
            Self::Variable(array) => array.values(),
            Self::Fixed(array) => array.values(),
        }
    }

    #[allow(clippy::indexing_slicing, reason = "Callers pass a row of the array, which has one offset more than rows.")]
    fn elements(&self, row: usize) -> std::ops::Range<usize> {
        match self {
            Self::Variable(array) => {
                array.value_offsets()[row] as usize..array.value_offsets()[row + 1] as usize
            }
            Self::Fixed(array) => {
                let start = array.value_offset(row) as usize;
                start..start + array.value_length() as usize
            }
        }
    }
}

fn scalar_list(vector: &Vector) -> Option<(ListVector<'_>, LogicalType)> {
    let logical = vector.logical.unencoded();
    let logical = match logical {
        LogicalType::Maybe(inner) => *inner,
        other => other,
    };
    let LogicalType::List { kind, element } = logical else {
        return None;
    };
    if !matches!(element.as_ref(), LogicalType::Scalar(_) | LogicalType::Null)
        && !matches!(element.as_ref(), LogicalType::Maybe(inner) if matches!(inner.as_ref(), LogicalType::Scalar(_)))
    {
        return None;
    }
    let array = vector.column.array().as_any();
    let array = match kind {
        ListKind::List => ListVector::Variable(array.downcast_ref()?),
        ListKind::FixedSizeList(_) => ListVector::Fixed(array.downcast_ref()?),
        _ => return None,
    };
    Some((array, *element))
}
