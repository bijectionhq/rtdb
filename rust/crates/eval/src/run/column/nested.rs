use arrow_array::{ListArray, StructArray};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::Fields;
use rtdb_storage_encoding::logical::ListKind;

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod nested_step;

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
        list_column(vectors, &element, mask.len(), ctx)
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
        let scalar = matches!(input.data_type(), LogicalType::Scalar(_));
        if nested_step::reads_null(scalar, selects_payload(input)) {
            return Ok(BatchValue::Scalar(Value::Null));
        }
        if patches_fields(input) {
            let members = self.eval_named_field(input, name, EvalInput::Batch(batch), mask, ctx)?;
            let values = members.into_iter().map(|value| value.unwrap_or(Value::Null)).collect::<Vec<_>>();
            return build_values(ty, &values, ctx).map(BatchValue::Array);
        }
        let input = self.eval_vector(input, batch, mask, ctx)?;
        Self::project_field(&input, name, ty, mask.len(), ctx)
    }

    fn project_field(input: &BatchValue, name: &str, ty: &LogicalType, len: usize, ctx: &EvalContext<'_>) -> Result<BatchValue> {
        if let Some(child) = struct_child(input, name)? {
            return Ok(child);
        }
        evaluate_rows(ty, len, ctx, |row| {
            Ok(projected_member(input.read_ref(row)?, name).map_or(Value::Null, Cow::into_owned))
        })
    }
}

/// Whether a call computes the fields of its answer one by one.
fn patches_fields(input: &ProgramNode) -> bool {
    matches!(unwrap_run_const(input), ProgramNode::Lowered(LoweredNode::Call { dispatch, .. })
        | ProgramNode::RowOnly(RowOnlyNode::Call { dispatch, .. })
        if dispatch.evaluation_policy().access == OperandAccess::PatchFields)
}

/// The field `name` of a struct column whose children are its fields as they lie. `None` for any other input.
fn struct_child(input: &BatchValue, name: &str) -> Result<Option<BatchValue>> {
    let BatchValue::Array(vector) = input else { return Ok(None) };
    let Some(record) = vector.column.array().as_any().downcast_ref::<StructArray>() else { return Ok(None) };
    if !nested_step::reads_children(record.null_count()) { return Ok(None); }
    let declared = match &vector.logical {
        LogicalType::Struct(fields) => fields.get(name).map(LogicalType::unencoded),
        other @ (LogicalType::RunEndEncoded { .. } | LogicalType::Union(_)) => {
            let LogicalType::Struct(mut fields) = other.unencoded() else { return Ok(None) };
            fields.swap_remove(name)
        }
        _ => return Ok(None),
    };
    let Some((position, field)) = record.fields().find(name) else {
        return Ok(Some(BatchValue::Scalar(Value::Null)));
    };
    let physical = rtdb_columnar::from_field(field)?;
    let logical = declared.unwrap_or(physical);
    let column = ChargedColumn::shared(Arc::clone(record.column(position)));
    Ok(Some(BatchValue::Array(Vector { column, field: field.clone(), logical })))
}

/// The scratch of a list column: a pick for each element and an offset for each row and one more.
fn list_scratch(rows: usize, cells: usize) -> Result<usize> {
    rtdb_budget::allocation::checked_add(
        rtdb_budget::allocation::checked_mul(cells, size_of::<(usize, usize)>())?,
        rtdb_budget::allocation::checked_mul(
            rtdb_budget::allocation::checked_add(rows, 1)?,
            size_of::<i32>(),
        )?,
    )
}

/// The lists that take one element of each vector in every row.
fn list_column(vectors: Vec<Vector>, element: &LogicalType, rows: usize, ctx: &EvalContext<'_>) -> Result<BatchValue> {
    let items = vectors.len();
    let cells = rtdb_budget::allocation::checked_mul(rows, items)?;
    let _scratch = ctx.budget.reserve(list_scratch(rows, cells)?)?;
    if !nested_step::offsets_fit(cells) {
        return Err(column_index_error());
    }
    let list_type = LogicalType::List { kind: ListKind::List, element: Box::new(element.clone()) };
    let field = rtdb_columnar::to_field("value", &list_type)?;
    let DataType::List(child) = field.data_type() else {
        return Err(outside_type("A list has no list field"));
    };
    let values = if nested_step::is_empty_list(items) {
        arrow_array::new_empty_array(child.data_type())
    } else {
        list_values(vectors, element, cells, ctx)?
    };
    finish_list(rows, items, Arc::clone(child), values, list_type, ctx)
}

fn finish_list(
    rows: usize, items: usize, child: Arc<Field>, values: ArrayRef, list_type: LogicalType, ctx: &EvalContext<'_>,
) -> Result<BatchValue> {
    let offsets = (0..=rows).map(|row| nested_step::list_offset(row, items)).collect::<Vec<_>>();
    let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
    let array = ListArray::try_new(child, offsets, values, None).map_err(rtdb_columnar::arrow_error)?;
    Vector::new(ChargedColumn::built(Arc::new(array), ctx.budget)?, list_type).map(BatchValue::Array)
}

/// The elements of all lists, row by row. There is at least one vector.
fn list_values(vectors: Vec<Vector>, element: &LogicalType, cells: usize, ctx: &EvalContext<'_>) -> Result<ArrayRef> {
    let field = rtdb_columnar::to_field("value", element)?;
    let columns = vectors
        .into_iter()
        .map(|value| value.into_layout(&field, ctx))
        .collect::<Result<Vec<_>>>()?;
    let arrays = columns
        .iter()
        .map(|column| column.array().as_ref())
        .collect::<Vec<_>>();
    let picks = (0..cells).map(|place| nested_step::pick_of(place, arrays.len())).collect::<Vec<_>>();
    let bound = kernel::interleave_arrays_bound(&arrays, &picks)?;
    let values = kernel::run_bounded_array(&[], bound, ctx.budget, || {
        rtdb_columnar::copy_selected_cells(&arrays, &picks)
    })?;
    Ok(Arc::clone(values.array()))
}

fn struct_column(
    children: StructFields<Vector>,
    len: usize,
    ctx: &EvalContext<'_>,
) -> Result<BatchValue> {
    let mut types = StructFields::with_capacity(children.len());
    let mut arrays = Vec::with_capacity(children.len());
    for (name, child) in children {
        types.insert(name, child.logical);
        arrays.push(child.column.into_array());
    }
    let logical = LogicalType::Struct(types);
    let field = rtdb_columnar::to_field("value", &logical)?;
    let DataType::Struct(fields) = field.data_type() else {
        return Err(outside_type("A struct has no struct field"));
    };
    let array = StructArray::try_new_with_length(Fields::clone(fields), arrays, None, len)
        .map_err(rtdb_columnar::arrow_error)?;
    let _metadata = ctx.budget.reserve(field.size())?;
    let column = ChargedColumn::shared(Arc::new(array));
    Ok(BatchValue::Array(Vector { column, field: Arc::new(field), logical }))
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
            return subscript_list(&list, element, &index, offset, mask.len(), ctx);
        }
        evaluate_rows(ty, mask.len(), ctx, |row| {
            subscript_value(&input.read(row)?, &index.read(row)?, offset)
        })
    }
}

/// The element that `index` names in the list of each row.
fn subscript_list(
    list: &ListVector<'_>, element: LogicalType, index: &BatchValue, offset: i128, rows: usize, ctx: &EvalContext<'_>,
) -> Result<BatchValue> {
    let _scratch = ctx.budget.reserve(rtdb_budget::allocation::checked_mul(rows, size_of::<Option<u64>>())?)?;
    let mut places = arrow_array::builder::UInt64Builder::with_capacity(rows);
    for row in 0..rows {
        if column_step::read_vector_cancel_due(row) {
            ctx.check_cancelled()?;
        }
        places.append_option(subscript_place(list, index, offset, row)?);
    }
    let values = kernel::take_from_any_indices(list.values().as_ref(), &places.finish(), ctx.budget)?;
    let element = if column_step::field_is_nullable(values.array().logical_null_count()) {
        element.maybe()
    } else {
        element
    };
    Vector::new(ChargedColumn::shared(Arc::clone(values.array())), element).map(BatchValue::Array)
}

/// Where the element that `index` names in the list of `row` stands among those of all lists.
fn subscript_place(list: &ListVector<'_>, index: &BatchValue, offset: i128, row: usize) -> Result<Option<u64>> {
    if list.array().is_null(row) {
        return Ok(None);
    }
    let range = list.elements(row);
    let place = subscript_index(&index.read(row)?, offset, range.len())?;
    Ok(place.map(|index| nested_step::list_place(range.start, index)))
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
                let (start, end) = nested_step::fixed_range(array.value_offset(row) as usize, array.value_length() as usize);
                start..end
            }
        }
    }
}

fn without_maybe(logical: LogicalType) -> LogicalType {
    match logical {
        LogicalType::Maybe(inner) => *inner,
        other => other,
    }
}

fn holds_scalars(element: &LogicalType) -> bool {
    nested_step::admits_element(
        matches!(element, LogicalType::Scalar(_)),
        *element == LogicalType::Null,
        matches!(element, LogicalType::Maybe(inner) if matches!(inner.as_ref(), LogicalType::Scalar(_))),
    )
}

fn scalar_list(vector: &Vector) -> Option<(ListVector<'_>, LogicalType)> {
    let LogicalType::List { kind, element } = without_maybe(vector.logical.unencoded()) else {
        return None;
    };
    if !holds_scalars(&element) {
        return None;
    }
    Some((list_storage(vector, kind)?, *element))
}

fn list_storage(vector: &Vector, kind: ListKind) -> Option<ListVector<'_>> {
    let array = vector.column.array().as_any();
    let array = match kind {
        ListKind::List => ListVector::Variable(array.downcast_ref()?),
        ListKind::FixedSizeList(_) => ListVector::Fixed(array.downcast_ref()?),
        _ => return None,
    };
    Some(array)
}

#[cfg(test)]
#[test]
fn projected_fields_validate_the_physical_extension_even_with_a_logical_type() {
    let field = Field::new("x", DataType::Int64, false)
        .with_metadata([(rtdb_storage_encoding::extension::EXTENSION_NAME_KEY, "unknown.extension")]);
    let values: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![7]));
    let record = StructArray::try_new_with_length(Fields::from(vec![field]), vec![values], None, 1).unwrap();
    let logical = LogicalType::Struct([("x".to_owned(), LogicalType::Scalar(ScalarType::I64))].into());
    let input = BatchValue::Array(Vector::new(ChargedColumn::shared(Arc::new(record)), logical).unwrap());
    let Err(error) = struct_child(&input, "x") else { panic!() };
    assert_eq!(error.code, rtdb_columnar::errors::UNKNOWN_ARROW_EXTENSION);
}

#[cfg(test)]
#[test]
fn struct_output_moves_names_and_lends_only_visible_child_arrays() {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    let effects = DeterministicEffects::new(Seed(36), FaultPlan::empty()).unwrap().effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = crate::tests::test_ctx(&effects, &budget, &scope, &[]);
    let key = "z".repeat(128);
    let original = key.as_ptr();
    let numbers: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![11, 17]));
    let column = ChargedColumn::shared(Arc::clone(&numbers));
    let text = ChargedColumn::shared(Arc::new(arrow_array::StringArray::from(vec!["first", "last"])));
    let children = StructFields::from([
        (key, Vector::new(column, LogicalType::Scalar(ScalarType::I64)).unwrap()),
        ("a".to_owned(), Vector::new(text, LogicalType::Scalar(ScalarType::Utf8)).unwrap()),
    ]);
    let input = struct_column(children, 2, &ctx).unwrap();
    let BatchValue::Array(vector) = &input else { panic!() };
    let LogicalType::Struct(fields) = &vector.logical else { panic!() };
    let (name, _) = fields.first_key_value().unwrap();
    assert_eq!(name.as_ptr(), original);
    let record = vector.column.array().as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(record.fields().find(name).unwrap().0, 0);
    let Some(BatchValue::Array(child)) = struct_child(&input, name).unwrap() else { panic!() };
    assert!(Arc::ptr_eq(child.column.array(), &numbers));
    assert_eq!(child.read(1).unwrap(), Value::I64(17));
    assert!(matches!(struct_child(&input, "absent").unwrap(), Some(BatchValue::Scalar(Value::Null))));

    let masked = StructArray::try_new_with_length(
        record.fields().clone(), record.columns().to_vec(), Some(arrow_buffer::NullBuffer::from(vec![false, true])), 2,
    ).unwrap();
    let nullable = Vector::new(ChargedColumn::shared(Arc::new(masked)), vector.logical.clone().maybe()).unwrap();
    let input = BatchValue::Array(nullable);
    assert!(struct_child(&input, name).unwrap().is_none());
    let ty = LogicalType::Scalar(ScalarType::I64).maybe();
    let child = ProgramRun::project_field(&input, name, &ty, 2, &ctx).unwrap();
    assert_eq!(child.read(0).unwrap(), Value::Null);
    assert_eq!(child.read(1).unwrap(), Value::I64(17));
}
