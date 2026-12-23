use std::sync::Arc;

use arrow_array::{Array, ArrayRef};
use rtdb_value::error::{Anomaly, Result};

use crate::funded::check_slice;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};

/// The charge of an allocation that nothing else holds yet, to resize or to hand on.
pub(crate) fn sole_charge(reservation: &mut Arc<MemoryReservation>) -> Result<&mut MemoryReservation> {
    Arc::get_mut(reservation).ok_or_else(|| {
        Anomaly::from_code(crate::errors::SHARED_ALLOCATION_RESERVATION, "A charge was shared before its allocation settled")
    })
}

/// An Arrow column paired with its memory charge (Pass I §3.2).
///
/// Built columns MUST go through [`ChargedColumn::built`] or [`ChargedColumn::with_reservation`],
/// making an uncharged built column unrepresentable; zero-copy borrowed inputs use [`ChargedColumn::shared`].
#[derive(Clone, Debug)]
pub struct ChargedColumn {
    array: ArrayRef,
    charge: Option<Arc<MemoryReservation>>,
}

impl ChargedColumn {
    /// Wraps a zero-copy shared/borrowed Arrow column whose backing is already funded by its owner.
    pub fn shared(array: ArrayRef) -> Self {
        Self { array, charge: None }
    }

    /// Carries an already funded column's buffer reservations into the consumer's working set.
    pub fn from_funded(column: crate::FundedColumn, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let charge = match column.owners() {
            [] => None,
            [owner] => Some(Arc::clone(owner.reservation())),
            _ => Some(column.retain_backing(memory, 0)?),
        };
        Ok(Self { array: Arc::clone(column.array()), charge })
    }

    /// Charges a newly built Arrow column to `memory` and attaches the reservation to its buffers
    /// so clones and slices keep the allocation charged.
    pub fn built(array: ArrayRef, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bytes = array.get_array_memory_size();
        let reservation = memory.reserve(bytes)?;
        let column = crate::FundedColumn::admit_transport(array, Arc::clone(&reservation), None)?;
        Ok(Self { array: Arc::clone(column.array()), charge: Some(reservation) })
    }

    /// Adopts a built Arrow column under an existing reservation covering its buffers.
    pub fn with_reservation(array: ArrayRef, reservation: Arc<MemoryReservation>) -> Result<Self> {
        if array.get_array_memory_size() > reservation.bytes() {
            return Err(Anomaly::from_code(rtdb_budget::errors::UNDERSIZED_RESERVATION, "Charged column allocation exceeds its reservation"));
        }
        let column = crate::FundedColumn::admit_transport(array, Arc::clone(&reservation), None)?;
        Ok(Self { array: Arc::clone(column.array()), charge: Some(reservation) })
    }

    pub fn array(&self) -> &ArrayRef { &self.array }
    pub fn into_array(self) -> ArrayRef { self.array }
    pub fn charge(&self) -> Option<&Arc<MemoryReservation>> { self.charge.as_ref() }
    pub fn len(&self) -> usize { self.array.len() }
    pub fn is_empty(&self) -> bool { self.array.is_empty() }

    pub fn slice(&self, offset: usize, length: usize) -> Result<Self> {
        check_slice(offset, length, self.array.len())?;
        Ok(Self {
            array: self.array.slice(offset, length),
            charge: self.charge.clone(),
        })
    }
}

/// A stored Arrow column paired with its Arrow field, optional logical type, and memory charge
/// (Pass I §3.2, cross-pass X4').
#[derive(Clone, Debug)]
pub struct StoredVector {
    pub column: ChargedColumn,
    pub field: Arc<arrow_schema::Field>,
    pub logical: Option<rtdb_value::logical::LogicalType>,
}

impl StoredVector {
    pub fn new(
        column: ChargedColumn,
        field: Arc<arrow_schema::Field>,
        logical: Option<rtdb_value::logical::LogicalType>,
    ) -> Self {
        Self { column, field, logical }
    }

    pub fn shared(
        array: ArrayRef,
        field: Arc<arrow_schema::Field>,
        logical: Option<rtdb_value::logical::LogicalType>,
    ) -> Self {
        Self::new(ChargedColumn::shared(array), field, logical)
    }

    pub fn built(
        array: ArrayRef,
        field: Arc<arrow_schema::Field>,
        logical: Option<rtdb_value::logical::LogicalType>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        Ok(Self::new(ChargedColumn::built(array, memory)?, field, logical))
    }

    pub fn array(&self) -> &ArrayRef { self.column.array() }
    pub fn field(&self) -> &Arc<arrow_schema::Field> { &self.field }
    pub fn logical(&self) -> Option<&rtdb_value::logical::LogicalType> { self.logical.as_ref() }
    pub fn charge(&self) -> Option<&Arc<MemoryReservation>> { self.column.charge() }
    pub fn len(&self) -> usize { self.column.len() }
    pub fn is_empty(&self) -> bool { self.column.is_empty() }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Selection {
    All,
    Range { offset: usize, length: usize },
    Indices(Vec<u32>),
}

impl Selection {
    pub fn validate(&self, row_count: usize) -> Result<()> {
        match self {
            Self::All => Ok(()),
            Self::Range { offset, length } => check_slice(*offset, *length, row_count),
            Self::Indices(indices) if indices.iter().all(|index| (*index as usize) < row_count) => Ok(()),
            Self::Indices(_) => Err(Anomaly::from_code(crate::errors::ROW_INDEX, "Selection index exceeds batch length")),
        }
    }
}

#[cfg(test)]
mod charged_column_tests {
    use super::*;
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field};
    use rtdb_value::logical::{LogicalType, ScalarType};

    #[test]
    fn charged_column_built_charges_memory_and_releases_on_drop() {
        let budget = MemoryBudget::new(1 << 20);
        let array: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3, 4]));
        let charged = ChargedColumn::built(array, &budget).unwrap();
        assert_eq!(charged.len(), 4);
        assert!(budget.used_bytes() > 0);
        let slice = charged.slice(1, 2).unwrap();
        assert_eq!(slice.len(), 2);
        drop(charged);
        assert!(budget.used_bytes() > 0);
        drop(slice);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn stored_vector_wraps_charged_column_with_field_and_logical_type() {
        let budget = MemoryBudget::new(1 << 20);
        let array: ArrayRef = Arc::new(Int64Array::from(vec![10, 20]));
        let field = Arc::new(Field::new("x", DataType::Int64, false));
        let logical = LogicalType::Scalar(ScalarType::I64);
        let vec = StoredVector::built(array, Arc::clone(&field), Some(logical.clone()), &budget).unwrap();
        assert_eq!(vec.len(), 2);
        assert_eq!(vec.field().name(), "x");
        assert_eq!(vec.logical(), Some(&logical));
        assert!(vec.charge().is_some());
        drop(vec);
        assert_eq!(budget.used_bytes(), 0);
    }
}
