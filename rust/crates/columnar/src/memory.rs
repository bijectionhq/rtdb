use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use arrow_array::{Array, ArrayRef};
use rtdb_value::error::{Anomaly, Result};

use crate::funded::{check_slice, visit_data_buffers};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod memory_step;

/// The charge of an allocation that nothing else holds yet, to resize or to hand on.
pub(crate) fn sole_charge(reservation: &mut Arc<MemoryReservation>) -> Result<&mut MemoryReservation> {
    Arc::get_mut(reservation).ok_or_else(|| {
        Anomaly::from_code(crate::errors::SHARED_ALLOCATION_RESERVATION, "A charge was shared before its allocation settled")
    })
}

/// Charges what the estimate of `built` was too low by. `charge` holds `before` for other things. A buffer that `built` has
/// from one of `sources` is their owner's to pay.
pub(crate) fn cover_built(
    charge: &mut Arc<MemoryReservation>, before: usize, built: &dyn Array, sources: &[&dyn Array],
) -> Result<()> {
    let mut lent = BTreeSet::new();
    for source in sources {
        visit_data_buffers(&source.to_data(), &mut |buffer| { lent.insert(buffer.data_ptr().as_ptr() as usize); });
    }
    let mut new = BTreeMap::new();
    visit_data_buffers(&built.to_data(), &mut |buffer| {
        let base = buffer.data_ptr().as_ptr() as usize;
        if let Some((owner, bytes)) = memory_step::backing(base, buffer.capacity(), lent.contains(&base)) {
            new.insert(owner, bytes);
        }
    });
    let allocated = new.into_values().try_fold(0usize, memory_step::added).ok_or_else(crate::size_error)?;
    let bytes = memory_step::built_bytes(before, built.get_array_memory_size(), built.get_buffer_memory_size(), allocated)
        .ok_or_else(crate::size_error)?;
    sole_charge(charge)?.cover(bytes)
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
        use crate::funded_step::{SoleOwnerKind, sole_owner_kind};

        let owners = column.owners();
        let charge = match sole_owner_kind(owners.len()) {
            SoleOwnerKind::Empty => None,
            SoleOwnerKind::Sole => owners.first().map(|owner| Arc::clone(owner.reservation())),
            SoleOwnerKind::Multiple => Some(column.retain_backing(memory, 0)?),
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
        if !crate::charge_step::reservation_fits(array.get_array_memory_size(), reservation.bytes()) {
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
    pub logical: Option<rtdb_storage_encoding::logical::LogicalType>,
}

impl StoredVector {
    pub fn new(
        column: ChargedColumn,
        field: Arc<arrow_schema::Field>,
        logical: Option<rtdb_storage_encoding::logical::LogicalType>,
    ) -> Self {
        Self { column, field, logical }
    }

    pub fn shared(
        array: ArrayRef,
        field: Arc<arrow_schema::Field>,
        logical: Option<rtdb_storage_encoding::logical::LogicalType>,
    ) -> Self {
        Self::new(ChargedColumn::shared(array), field, logical)
    }

    pub fn built(
        array: ArrayRef,
        field: Arc<arrow_schema::Field>,
        logical: Option<rtdb_storage_encoding::logical::LogicalType>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        Ok(Self::new(ChargedColumn::built(array, memory)?, field, logical))
    }

    pub fn array(&self) -> &ArrayRef { self.column.array() }
    pub fn field(&self) -> &Arc<arrow_schema::Field> { &self.field }
    pub fn logical(&self) -> Option<&rtdb_storage_encoding::logical::LogicalType> { self.logical.as_ref() }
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
            Self::Indices(indices) if crate::selection_step::indices_fit(indices, row_count) => Ok(()),
            Self::Indices(_) => Err(Anomaly::from_code(crate::errors::ROW_INDEX, "Selection index exceeds batch length")),
        }
    }
}

#[cfg(test)]
mod charged_column_tests {
    use super::*;
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field};
    use rtdb_storage_encoding::logical::{LogicalType, ScalarType};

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

    #[test]
    fn a_built_column_accepts_its_full_charge_and_refuses_a_byte_less() {
        let memory = MemoryBudget::new(1 << 20);
        let array: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let bytes = array.get_array_memory_size();
        assert!(ChargedColumn::with_reservation(Arc::clone(&array), memory.reserve(bytes - 1).unwrap()).is_err());
        let column = ChargedColumn::with_reservation(array, memory.reserve(bytes).unwrap()).unwrap();
        assert_eq!(column.charge().unwrap().bytes(), bytes);
    }

    #[test]
    fn two_columns_over_one_allocation_pay_for_it_once() {
        let memory = MemoryBudget::new(1 << 20);
        let source: ArrayRef = Arc::new(Int64Array::from(vec![7; 1000]));
        let array = arrow_array::StructArray::from(vec![
            (Arc::new(Field::new("x", DataType::Int64, false)), Arc::clone(&source)),
            (Arc::new(Field::new("y", DataType::Int64, false)), Arc::clone(&source)),
        ]);
        let mut charge = memory.reserve(1).unwrap();
        let mut lent = memory.reserve(1).unwrap();
        cover_built(&mut charge, 20, &array, &[]).unwrap();
        cover_built(&mut lent, 20, &array, &[source.as_ref()]).unwrap();
        assert_eq!(charge.bytes(), lent.bytes() + source.get_buffer_memory_size());
        assert!(cover_built(&mut charge, usize::MAX, &array, &[]).is_err());
    }

    #[test]
    fn an_estimate_that_was_too_low_is_made_good() {
        let memory = MemoryBudget::new(1 << 20);
        let source: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![7; 1000]));
        let mut charge = memory.reserve(1).unwrap();
        cover_built(&mut charge, 100, source.as_ref(), &[]).unwrap();
        assert!(charge.bytes() >= 8100);
        let mut lent = memory.reserve(1).unwrap();
        cover_built(&mut lent, 0, source.slice(10, 20).as_ref(), &[source.as_ref()]).unwrap();
        assert!(lent.bytes() < 1000, "the owner of the source pays for its buffer");
        let tight = MemoryBudget::new(1000);
        assert!(cover_built(&mut tight.reserve(1).unwrap(), 0, source.as_ref(), &[]).is_err());
    }
}
