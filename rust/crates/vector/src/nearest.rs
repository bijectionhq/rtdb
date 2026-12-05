//! Exact cosine ranking for native vector queries.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use arrow_array::{Array, Float32Array, Float64Array};
use arrow_schema::{DataType, Field, UnionMode};
use rtdb_columnar::{ArrowCell, EntityIdRef};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::EntityId, list_value::ListValue, numeric_list::{NumericCell, NumericSpan}, value::Value};

mod native;
pub use native::NativeNearest;

pub const MAX_NEAREST_K: usize = 256;
pub const MAX_NEAREST_DIMENSIONS: usize = 4096;
pub const MAX_NEAREST_FILTERS: usize = 8;
pub const MAX_NEAREST_FILTER_VALUES: usize = 64;
pub const MAX_NEAREST_FILTER_BYTES: usize = 1024;
pub const MAX_NEAREST_SHADOWS: usize = 64;
const MAX_NEAREST_CANDIDATES: usize = 100_000;

/// A validated probe, its filters and the size of the ranked window.
#[derive(Clone, Debug)]
pub struct NearestQuery {
    probe: Vec<f32>,
    norm: f64,
    filters: Vec<BTreeSet<Vec<u8>>>,
    k: usize,
}

impl NearestQuery {
    pub fn new(probe: Vec<f32>, filters: Vec<BTreeSet<Vec<u8>>>, k: usize) -> Result<Self> {
        if !(1..=MAX_NEAREST_DIMENSIONS).contains(&probe.len()) || !(1..=MAX_NEAREST_K).contains(&k)
            || filters.len() > MAX_NEAREST_FILTERS
            || filters.iter().any(|values| !(1..=MAX_NEAREST_FILTER_VALUES).contains(&values.len())
                || values.iter().any(|value| value.len() > MAX_NEAREST_FILTER_BYTES))
            || probe.iter().any(|value| !value.is_finite())
        {
            return Err(Anomaly::incorrect("rtdb.owned/nearest-limit", "Owned nearest exceeds its probe, filter or result bound"));
        }
        let norm = probe.iter().map(|&value| f64::from(value) * f64::from(value)).sum::<f64>().sqrt();
        if norm == 0.0 || !norm.is_finite() {
            return Err(Anomaly::incorrect("rtdb.owned/nearest-probe", "Owned nearest requires a nonzero probe"));
        }
        Ok(Self { probe, norm, filters, k })
    }


    pub fn dimensions(&self) -> usize { self.probe.len() }
    pub fn filter_count(&self) -> usize { self.filters.len() }
    pub fn k(&self) -> usize { self.k }

    fn admits<'a>(&self, cells: impl ExactSizeIterator<Item = Option<&'a [u8]>>) -> bool {
        cells.len() == self.filters.len()
            && cells.zip(&self.filters).all(|(cell, values)| cell.is_some_and(|cell| values.contains(cell)))
    }

    /// The cosine distance, or `None` for a zero-norm vector.
    fn distance(&self, vector: impl ExactSizeIterator<Item = f64>) -> Distance {
        if vector.len() != self.probe.len() {
            return Err(InvalidComponents);
        }
        let mut dot = 0.0;
        let mut norm = 0.0;
        for (&left, right) in self.probe.iter().zip(vector) {
            if !right.is_finite() { return Err(InvalidComponents); }
            dot += f64::from(left) * right;
            norm += right * right;
        }
        self.finish_distance(dot, norm)
    }

    fn finish_distance(&self, dot: f64, norm: f64) -> Distance {
        let norm = norm.sqrt();
        if norm == 0.0 { return Ok(None); }
        let distance = 1.0 - dot / (self.norm * norm);
        if !distance.is_finite() { return Ok(None); }
        Ok(Some(distance))
    }
}

type Distance = std::result::Result<Option<f64>, InvalidComponents>;

#[derive(Clone, Copy, Debug)]
struct InvalidComponents;

impl From<InvalidComponents> for Anomaly {
    fn from(_: InvalidComponents) -> Self {
        Self::incorrect("rtdb.owned/nearest-dimension", "A stored vector does not have the probe's finite dimensions")
    }
}

/// Each shadow masks the stored identity in its partition, even when it has no score.
pub struct HeldVectorOverlay {
    rows: Vec<(usize, EntityId, Distance)>,
    shadows: BTreeMap<usize, BTreeSet<EntityId>>,
    _retained: Arc<MemoryReservation>,
}

impl HeldVectorOverlay {
    pub fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { rows: Vec::new(), shadows: BTreeMap::new(), _retained: memory.reserve(4096)? })
    }

    /// Score admitted staged cells while borrowed. A component refusal surfaces during ranking.
    pub fn shadow_staged<'a>(
        &mut self, partition: usize, id: EntityIdRef<'_>, vector: Option<&[f32]>,
        filters: impl ExactSizeIterator<Item = Option<&'a [u8]>>, query: &NearestQuery,
    ) -> Result<()> {
        self.reserve_shadow(id)?;
        if self.rows.len() == MAX_NEAREST_SHADOWS { return Err(overlay_invalid()); }
        let id = id.into_owned();
        self.register_shadow(partition, &id)?;
        let distance = match vector {
            Some(vector) if query.admits(filters) => query.distance(vector.iter().copied().map(f64::from)),
            _ => Ok(None),
        };
        self.rows.push((partition, id, distance));
        Ok(())
    }

    fn shadowed(&self, partition: usize) -> Option<&BTreeSet<EntityId>> {
        self.shadows.get(&partition)
    }

    pub fn contains_shadow(&self, partition: usize, id: &EntityId) -> bool {
        self.shadows.get(&partition).is_some_and(|ids| ids.contains(id))
    }



    fn reserve_shadow(&mut self, id: EntityIdRef<'_>) -> Result<()> {
        let bytes = identity_charge(id)
            .saturating_add(id.owned_payload_bytes())
            .saturating_add(256);
        let retained = Arc::get_mut(&mut self._retained).expect("exclusive overlay reservation");
        retained.grow_to(retained.bytes().saturating_add(bytes))
    }

    fn register_shadow(&mut self, partition: usize, id: &EntityId) -> Result<()> {
        if !self.shadows.entry(partition).or_default().insert(id.clone()) {
            return Err(overlay_invalid());
        }
        Ok(())
    }
}

struct NearestHit {
    partition: usize,
    id: EntityId,
    distance: f64,
}

fn nearest_order(left: &NearestHit, partition: usize, id: EntityIdRef<'_>, distance: f64) -> std::cmp::Ordering {
    left.distance.total_cmp(&distance)
        .then_with(|| EntityIdRef::from(&left.id).cmp(&id))
        .then_with(|| left.partition.cmp(&partition))
}

/// The first `k` candidates in ascending distance, then typed identity, then partition.
struct NearestWindow {
    hits: Vec<NearestHit>,
    memory: Arc<MemoryReservation>,
    k: usize,
    total: usize,
    bytes: usize,
}

impl NearestWindow {
    fn new(memory: &Arc<MemoryBudget>, k: usize) -> Result<Self> {
        let memory = memory.reserve(4096 + (k + 1) * size_of::<NearestHit>())?;
        Ok(Self { hits: Vec::with_capacity(k + 1), memory, k, total: 0, bytes: 4096 })
    }

    fn admit(&mut self, partition: usize, id: EntityIdRef<'_>, distance: f64) -> Result<()> {
        let total = self.total_after(1)?;
        let at = self.position(partition, id, distance);
        if at < self.k {
            let full = self.hits.len() == self.k;
            let removed = if full {
                let last = self.hits.last().expect("a full window has a last hit");
                identity_charge(EntityIdRef::from(&last.id)) + 128
            } else { 0 };
            let bytes = (self.bytes - removed)
                .saturating_add(identity_charge(id) + 128);
            self.reserve_hits(bytes)?;
            if full { drop(self.hits.pop()); }
            self.hits.insert(at, NearestHit { partition, id: id.into_owned(), distance });
            self.bytes = bytes;
        }
        self.total = total;
        Ok(())
    }

    fn total_after(&self, added: usize) -> Result<usize> {
        let total = self.total.saturating_add(added);
        if total > MAX_NEAREST_CANDIDATES {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.owned/nearest-scan-limit", "Owned nearest exceeded its candidate budget"));
        }
        Ok(total)
    }

    fn position(&self, partition: usize, id: EntityIdRef<'_>, distance: f64) -> usize {
        self.hits.partition_point(|hit| nearest_order(hit, partition, id, distance).is_lt())
    }

    fn reserve_hits(&mut self, bytes: usize) -> Result<()> {
        let reservation = Arc::get_mut(&mut self.memory).expect("nearest owns its reservation");
        reservation.grow_to(bytes.max(reservation.bytes()))
    }


}

enum VectorCell<'a> {
    F32(&'a [f32]),
    F64(&'a [f64]),
    Numeric(NumericSpan<'a>),
    Decoded(Distance),
}

impl VectorCell<'_> {
    fn distance(self, query: &NearestQuery) -> Distance {
        match self {
            Self::F32(values) => query.distance(values.iter().copied().map(f64::from)),
            Self::F64(values) => query.distance(values.iter().copied()),
            Self::Numeric(values) => query.distance(values.iter().map(|value| match value {
                NumericCell::F32(value) => f64::from(value),
                NumericCell::F64(value) => value,
                NumericCell::I8(value) => f64::from(value),
                NumericCell::I16(value) => f64::from(value),
                NumericCell::I32(value) => f64::from(value),
                NumericCell::I64(value) => value as f64,
                _ => unreachable!("admitted vector component"),
            })),
            Self::Decoded(distance) => distance,
        }
    }
}

fn plain_vector_list(cell: ArrowCell<'_>) -> Option<ArrowCell<'_>> {
    let cell = match cell.field.data_type() {
        DataType::Union(..) | DataType::RunEndEncoded(..) => {
            let (selected, logical) = cell.logical_position(None).ok()?;
            if rtdb_columnar::from_field(selected.field).ok()? != logical { return None; }
            selected
        }
        _ => cell,
    };
    if cell.field.extension_type_name().is_some() { return None; }
    match cell.field.data_type() {
        DataType::List(_) => {}
        DataType::FixedSizeList(_, width) => {
            // `sequence_range` gets the fixed-size list offset through Arrow's i32 accessor.
            i32::try_from(cell.row.checked_mul(usize::try_from(*width).ok()?)?).ok()?;
        }
        _ => return None,
    }
    Some(cell)
}

fn packed_vector_element(field: &Field) -> bool {
    let signed = |ty: &DataType| matches!(ty, DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64);
    ListValue::supports_numeric_arrow(field) && match field.data_type() {
        DataType::Union(fields, UnionMode::Dense) => fields.iter().all(|(_, child)| {
            let ty = child.data_type();
            signed(ty) || matches!(ty, DataType::Float32 | DataType::Float64 | DataType::Null)
        }),
        ty => signed(ty),
    }
}

fn run_vector_span(cell: ArrowCell<'_>) -> Option<(&DataType, NumericSpan<'_>)> {
    let list = plain_vector_list(cell)?;
    rtdb_columnar::from_field(cell.field).ok()?;
    let (element, _, _) = list.sequence_range()?;
    let DataType::RunEndEncoded(_, child) = element.data_type() else { return None; };
    let ty = child.data_type();
    if !element.metadata().is_empty() || !child.metadata().is_empty()
        || !matches!(ty, DataType::Float32 | DataType::Float64 | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64)
    {
        return None;
    }
    Some((ty, list.numeric_list_span()?))
}

fn read_vector<'a>(cell: ArrowCell<'a>, query: &NearestQuery, fallback_memory: Option<&Arc<MemoryBudget>>)
    -> Result<Option<VectorCell<'a>>>
{
    let ArrowCell { field, array, row } = cell;
    if array.is_null(row) { return Ok(None); }
    if let Some(list) = plain_vector_list(cell)
        && let Some((element, values, range)) = list.sequence_range()
    {
        let has_primitive_null = || {
            values.nulls().is_some_and(|nulls| range.clone().any(|index| nulls.is_null(index)))
        };
        if element.metadata().is_empty() && matches!(element.data_type(), DataType::Float32 | DataType::Float64)
            && let Some(vector) = values.as_any().downcast_ref::<Float32Array>()
                .map(|array| VectorCell::F32(&array.values()[range.clone()]))
                .or_else(|| values.as_any().downcast_ref::<Float64Array>()
                    .map(|array| VectorCell::F64(&array.values()[range.clone()])))
        {
            if has_primitive_null() { return Err(not_a_vector()); }
            return Ok(Some(vector));
        }
        if packed_vector_element(element)
            && rtdb_value::decimal_arrow::decimal_field_parameters(list.field).is_ok()
            && let Some(span) = list.numeric_list_span_range(0..range.len())
        {
            let has_null = if matches!(element.data_type(), DataType::Union(..)) {
                span.iter().any(|value| matches!(value, NumericCell::Null))
            } else {
                has_primitive_null()
            };
            if has_null { return Err(not_a_vector()); }
            return Ok(Some(VectorCell::Numeric(span)));
        }
    }
    let _fallback = fallback_memory.map(|memory| {
        let bytes = rtdb_columnar::estimate_read_value_bytes(field, array, row)?;
        memory.reserve(bytes.saturating_mul(2))
    }).transpose()?;
    if let Some((_, span)) = run_vector_span(cell) {
        if span.iter().any(|value| matches!(value, NumericCell::Null)) { return Err(not_a_vector()); }
        return Ok(Some(VectorCell::Numeric(span)));
    }
    let value = rtdb_columnar::read_value(field, array, row)?;
    let list = match &value {
        Value::Null | Value::Undefined => return Ok(None),
        Value::List(list) | Value::FixedSizeList(list) => list,
        _ => return Err(not_a_vector()),
    };
    Ok(Some(VectorCell::Decoded(score_decoded_list(list, query)?)))
}

fn score_decoded_list(list: &ListValue, query: &NearestQuery) -> Result<Distance> {
    let list = list.view();
    let mut valid = list.len() == query.dimensions();
    let mut dot = 0.0;
    let mut norm = 0.0;
    for index in 0..list.len() {
        let component = match list.float_component(index) {
            Some(component) => component,
            None => match list.get(index).as_deref() {
                Some(Value::F32(value)) => f64::from(*value),
                Some(Value::F64(value)) => *value,
                Some(Value::I8(value)) => f64::from(*value),
                Some(Value::I16(value)) => f64::from(*value),
                Some(Value::I32(value)) => f64::from(*value),
                Some(Value::I64(value)) => *value as f64,
                _ => return Err(not_a_vector()),
            },
        };
        // A malformed cell is a decode error even if dimension or finiteness has already failed.
        valid &= component.is_finite();
        if valid {
            dot += f64::from(query.probe[index]) * component;
            norm += component * component;
        }
    }
    Ok(if valid { query.finish_distance(dot, norm) } else { Err(InvalidComponents) })
}

fn identity_charge(id: EntityIdRef<'_>) -> usize {
    size_of::<Value>() + id.owned_payload_bytes()
}

fn not_a_vector() -> Anomaly {
    Anomaly::incorrect("rtdb.owned/nearest-dimension", "A stored vector cell is not a list of numbers")
}

fn overlay_invalid() -> Anomaly {
    Anomaly::incorrect("rtdb.owned/nearest-overlay", "Invalid staged nearest overlay")
}


#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        BinaryArray, FixedSizeListArray, Int64Array, ListArray, NullArray, RecordBatch, UnionArray,
        types::{Float32Type, UInt64Type},
    };
    use rtdb_columnar::OwnedBatch;
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::UnionFields;

    fn query(filters: Vec<BTreeSet<Vec<u8>>>, k: usize) -> NearestQuery {
        NearestQuery::new(vec![1.0, 0.0], filters, k).unwrap()
    }

    #[test]
    fn nearest_window_orders_by_distance_then_identity_then_partition() {
        let memory = MemoryBudget::new(1 << 20);
        let mut window = NearestWindow::new(&memory, 3).unwrap();
        let ids = [EntityId::Integer(2), EntityId::Integer(1), EntityId::Integer(1), EntityId::Integer(0)];
        for ((partition, id), distance) in [1, 1, 0, 0].into_iter().zip(&ids).zip([0.5, 0.5, 0.5, 0.9]) {
            window.admit(partition, EntityIdRef::from(id), distance).unwrap();
        }
        let order = window.hits.iter().map(|hit| (hit.partition, hit.id.clone())).collect::<Vec<_>>();
        assert_eq!(order, vec![(0, EntityId::Integer(1)), (1, EntityId::Integer(1)), (1, EntityId::Integer(2))]);
        assert_eq!(window.total, 4);
    }



    #[test]
    fn nearest_query_measures_cosine_distance_and_skips_zero_vectors() {
        let nearest = query(Vec::new(), 1);
        assert_eq!(nearest.distance([3.0, 0.0].into_iter()).unwrap(), Some(0.0));
        assert_eq!(nearest.distance([0.0, 2.0].into_iter()).unwrap(), Some(1.0));
        assert_eq!(nearest.distance([-1.0, 0.0].into_iter()).unwrap(), Some(2.0));
        assert_eq!(nearest.distance([0.0, 0.0].into_iter()).unwrap(), None);
        assert!(nearest.distance([1.0].into_iter()).is_err());
        assert!(NearestQuery::new(vec![0.0, 0.0], Vec::new(), 1).is_err());
        assert!(NearestQuery::new(vec![f32::NAN], Vec::new(), 1).is_err());
        assert!(NearestQuery::new(vec![1.0], Vec::new(), MAX_NEAREST_K + 1).is_err());
    }

    #[test]
    fn nearest_scores_sliced_float_lists_with_the_original_component_order() {
        let floats = ListArray::from_iter_primitive::<Float32Type, _, _>([
            Some([Some(9.0), Some(7.0)]),
            Some([Some(-0.3), Some(0.125)]),
        ]).slice(1, 1);
        let doubles = FixedSizeListArray::new(
            Arc::new(Field::new("item", DataType::Float64, false)), 2,
            Arc::new(Float64Array::from(vec![9.0, 7.0, -0.3, 0.125])), None,
        ).slice(1, 1);
        let nearest = NearestQuery::new(vec![0.2, -0.9], Vec::new(), 1).unwrap();
        for (array, expected) in [
            (&floats as &dyn Array, [f64::from(-0.3f32), 0.125]),
            (&doubles as &dyn Array, [-0.3, 0.125]),
        ] {
            let field = Field::new("vector", array.data_type().clone(), false);
            let cell = read_vector(ArrowCell { field: &field, array, row: 0 }, &nearest, None).unwrap().unwrap();
            assert!(matches!(&cell, VectorCell::F32(_) | VectorCell::F64(_)));
            let mut dot = 0.0;
            let mut norm = 0.0;
            for (&probe, component) in nearest.probe.iter().zip(expected) {
                dot += f64::from(probe) * component;
                norm += component * component;
            }
            let expected = 1.0 - dot / (nearest.norm * norm.sqrt());
            assert_eq!(cell.distance(&nearest).unwrap().unwrap().to_bits(), expected.to_bits());
        }
    }

    #[test]
    fn nearest_refuses_a_null_component_before_dimension_and_finiteness_checks() {
        let array = ListArray::from_iter_primitive::<Float32Type, _, _>([Some([Some(f32::NAN), None, Some(1.0)])]);
        let field = Field::new("vector", array.data_type().clone(), false);
        let cell = ArrowCell { field: &field, array: &array, row: 0 };
        assert_eq!(read_vector(cell, &query(Vec::new(), 1), None).err(), Some(not_a_vector()));
    }

    #[test]
    fn nearest_borrows_sliced_signed_and_mixed_lists_in_component_order() {
        let large = (1_i64 << 53) + (1 << 30) + 1;
        let integers = FixedSizeListArray::new(
            Arc::new(Field::new("item", DataType::Int64, false)), 3,
            Arc::new(Int64Array::from(vec![9, 7, 6, large, -large, 125])), None,
        ).slice(1, 1);
        let fields = UnionFields::try_new([7, 4, 2, 5], [
            Field::new("i64", DataType::Int64, false),
            Field::new("f32", DataType::Float32, false),
            Field::new("f64", DataType::Float64, false),
            Field::new("null", DataType::Null, true),
        ]).unwrap();
        let mixed = UnionArray::try_new(
            fields, vec![4, 7, 4, 2, 4, 5, 4, 7, 2].into(), Some(vec![0, 0, 1, 0, 2, 0, 2, 0, 0].into()),
            vec![
                Arc::new(Int64Array::from(vec![large])),
                Arc::new(Float32Array::from(vec![9.0, -0.3, f32::NAN])),
                Arc::new(Float64Array::from(vec![0.125])),
                Arc::new(NullArray::new(1)),
            ],
        ).unwrap();
        let mixed = ListArray::try_new(
            Arc::new(Field::new("item", mixed.data_type().clone(), true)),
            OffsetBuffer::new(vec![0, 1, 4, 6, 9].into()), Arc::new(mixed), None,
        ).unwrap().slice(1, 3);
        let nearest = NearestQuery::new(vec![0.2, -0.9, 0.5], Vec::new(), 1).unwrap();
        for (array, expected) in [
            (&integers as &dyn Array, [large as f64, (-large) as f64, 125.0]),
            (&mixed as &dyn Array, [large as f64, f64::from(-0.3_f32), 0.125]),
        ] {
            let field = Field::new("vector", array.data_type().clone(), false);
            let cell = read_vector(ArrowCell { field: &field, array, row: 0 }, &nearest, None).unwrap().unwrap();
            assert!(matches!(&cell, VectorCell::Numeric(_)));
            let expected = nearest.distance(expected.into_iter()).unwrap().unwrap();
            assert_eq!(cell.distance(&nearest).unwrap().unwrap().to_bits(), expected.to_bits());
        }

        let field = Field::new("vector", mixed.data_type().clone(), false);
        let malformed = ArrowCell { field: &field, array: &mixed, row: 1 };
        assert_eq!(read_vector(malformed, &nearest, None).err(), Some(not_a_vector()));
        let nonfinite = read_vector(ArrowCell { row: 2, ..malformed }, &nearest, None).unwrap().unwrap();
        assert!(nonfinite.distance(&nearest).is_err());
    }

    #[test]
    fn nearest_refuses_unsigned_components_even_when_the_numeric_span_opens() {
        let array = ListArray::from_iter_primitive::<UInt64Type, _, _>([Some([Some(u64::MAX), Some(1)])]);
        let field = Field::new("vector", array.data_type().clone(), false);
        let cell = ArrowCell { field: &field, array: &array, row: 0 };
        assert!(cell.numeric_list_span().is_some());
        assert_eq!(read_vector(cell, &query(Vec::new(), 1), None).err(), Some(not_a_vector()));
    }

    #[test]
    fn nearest_borrows_run_encoded_components_with_the_scalar_error_order() {
        use arrow_array::{Int16Array, RunArray, types::Int16Type};

        let values = RunArray::<Int16Type>::try_new(
            &Int16Array::from(vec![2, 4, 5, 6, 7, 9, 10]),
            &Float32Array::from(vec![Some(7.0), Some(-0.3), Some(0.125), Some(f32::NAN), None, Some(1.0), Some(f32::INFINITY)]),
        ).unwrap();
        let values = Arc::new(values) as arrow_array::ArrayRef;
        let item = Arc::new(Field::new("item", values.data_type().clone(), false));
        let array = rtdb_columnar::build_list_array(item, vec![0, 2, 5, 7, 10].into(), &values, None).unwrap().slice(1, 3);
        let field = Field::new("vector", array.data_type().clone(), false);
        let query = NearestQuery::new(vec![0.25, -0.5, 0.125], Vec::new(), 1).unwrap();
        for row in 0..array.len() {
            let cell = ArrowCell { field: &field, array: array.as_ref(), row };
            let Value::List(decoded) = rtdb_columnar::read_value(&field, array.as_ref(), row).unwrap() else { panic!("Expected a list"); };
            let expected = score_decoded_list(&decoded, &query);
            let actual = read_vector(cell, &query, None).map(|vector| {
                let vector = vector.unwrap();
                assert!(matches!(vector, VectorCell::Numeric(_)));
                vector.distance(&query)
            });
            let comparable = |result: Result<Distance>| result.map(|score| score.map(|score| score.map(f64::to_bits)).map_err(Anomaly::from));
            assert_eq!(comparable(actual), comparable(expected));
        }
    }

    #[test]
    fn nearest_scores_decoded_lists_without_changing_refusal_precedence() {
        let nearest = NearestQuery::new(vec![0.25, -0.5], Vec::new(), 1).unwrap();
        let list = |values: Vec<Value>| ListValue::try_from_cells(values.into_iter().map(Ok)).unwrap();
        let decoded = list(vec![Value::I64(7), Value::F32(-0.25)]);
        let expected = nearest.distance([7.0, -0.25].into_iter()).unwrap().unwrap();
        let actual = score_decoded_list(&decoded, &nearest).unwrap().unwrap().unwrap();
        assert_eq!(actual.to_bits(), expected.to_bits());

        let invalid = list(vec![Value::F64(f64::NAN), Value::I64(7)]);
        assert!(score_decoded_list(&invalid, &nearest).unwrap().is_err());
        let malformed = list(vec![Value::F64(f64::NAN), Value::I64(7), Value::Null]);
        assert_eq!(score_decoded_list(&malformed, &nearest).err(), Some(not_a_vector()));
    }

    #[test]
    fn nearest_filters_require_every_column_to_match_one_value() {
        let nearest = query(vec![BTreeSet::from([b"a".to_vec(), b"b".to_vec()]), BTreeSet::from([b"x".to_vec()])], 1);
        assert!(nearest.admits([Some(&b"b"[..]), Some(&b"x"[..])].into_iter()));
        assert!(!nearest.admits([Some(&b"c"[..]), Some(&b"x"[..])].into_iter()));
        assert!(!nearest.admits([Some(&b"a"[..]), None].into_iter()));
    }

    #[test]
    fn nearest_overlay_refuses_a_repeated_shadow() {
        let memory = MemoryBudget::new(1 << 20);
        let nearest = query(Vec::new(), 1);
        let mut overlay = HeldVectorOverlay::new(&memory).unwrap();
        let id = EntityIdRef::String("a");
        overlay.shadow_staged(0, id, Some(&[1.0, 0.0]), std::iter::empty(), &nearest).unwrap();
        overlay.shadow_staged(1, id, None, std::iter::empty(), &nearest).unwrap();
        assert!(overlay.shadow_staged(0, id, None, std::iter::empty(), &nearest).is_err());
    }

    #[test]
    fn nearest_staged_shadows_release_arrow_and_keep_scores_and_refusals() {
        use arrow_array::ArrayRef;

        let memory = MemoryBudget::new(1 << 20);
        let nearest = query(vec![BTreeSet::from([b"yes".to_vec()])], 1);
        let vector = Arc::new(Float32Array::from(vec![-9.0, 3.0, 0.0, f32::NAN, 2.0])) as ArrayRef;
        let filter = Arc::new(BinaryArray::from(vec![
            b"no".as_slice(), b"yes".as_slice(), b"no".as_slice(), b"no".as_slice(), b"no".as_slice(),
        ])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("vector", vector), ("filter", filter)]).unwrap();
        let source = OwnedBatch::new(batch, &memory).unwrap();
        let charge = Arc::downgrade(source.reservation());
        let vector = source.batch().column(0).as_any().downcast_ref::<Float32Array>().unwrap();
        let filter = source.batch().column(1).as_any().downcast_ref::<BinaryArray>().unwrap();
        let mut overlay = HeldVectorOverlay::new(&memory).unwrap();
        let initial_bytes = overlay._retained.bytes();
        let invalid = &vector.values()[3..5];
        for (id, vector, filter) in [
            (1, Some(&vector.values()[1..3]), Some(filter.value(1))),
            (2, Some(invalid), Some(filter.value(0))),
            (3, None, Some(filter.value(1))),
            (4, Some(invalid), Some(filter.value(1))),
        ] {
            overlay.shadow_staged(0, EntityIdRef::Integer(id), vector, [filter].into_iter(), &nearest).unwrap();
        }
        drop(source);

        assert!(charge.upgrade().is_none());
        assert_eq!(overlay._retained.bytes() - initial_bytes, 4 * (size_of::<Value>() + 256));
        assert_eq!(overlay.rows[0].2.unwrap(), Some(0.0));
        assert!(overlay.contains_shadow(0, &EntityId::Integer(2)));
        assert_eq!(overlay.rows[1].2.unwrap(), None);
        assert!(overlay.contains_shadow(0, &EntityId::Integer(3)));
        assert_eq!(overlay.rows[2].2.unwrap(), None);
        let error = Anomaly::from(overlay.rows[3].2.unwrap_err());
        assert_eq!(error.code, "rtdb.owned/nearest-dimension");
    }

}
