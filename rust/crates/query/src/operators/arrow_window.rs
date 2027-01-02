//! Borrowed rows of one Arrow array, with its values and validity addressed in the same coordinates.

use arrow_array::{Array, ArrowPrimitiveType, BooleanArray, DictionaryArray, GenericByteArray, PrimitiveArray, types::{ArrowDictionaryKeyType, ByteArrayType}};
use arrow_buffer::{BooleanBuffer, NullBuffer, bit_chunk_iterator::BitChunks};
use arrow_schema::{DataType, Field};
use rtdb_columnar::Column;
use rtdb_storage_encoding::logical::LogicalType;

#[derive(Clone, Copy)]
pub(crate) struct ArrowWindow<T> {
    source: T,
    first: usize,
    len: usize,
}

impl<T> ArrowWindow<T> {
    pub(super) fn len(&self) -> usize { self.len }

    fn over<U>(&self, source: U) -> ArrowWindow<U> {
        ArrowWindow { source, first: self.first, len: self.len }
    }
}

impl<'a> ArrowWindow<&'a dyn Array> {
    pub(super) fn column(column: &'a Column) -> Option<(Self, &'a Field, Option<&'a LogicalType>)> {
        let (source, field, logical, first, len) = match column {
            Column::Arrow { array, field, logical } => (array, field, logical, 0, array.len()),
            Column::Selected(selected) => {
                let len = selected.cells.len();
                let ((array, field, logical, _), rows) = selected.contiguous_source(0..len)?;
                if rows.len() != len { return None; }
                (array, field, logical, rows.start, len)
            }
        };
        if source.nulls().is_some_and(|nulls| nulls.len() != source.len()) { return None; }
        Some((Self { source: source.as_ref(), first, len }, field, logical.as_ref()))
    }

    pub(super) fn downcast<A: Array + 'static>(self) -> Option<ArrowWindow<&'a A>> {
        Some(self.over(self.source.as_any().downcast_ref::<A>()?))
    }

    pub(super) fn primitives<T: ArrowPrimitiveType>(self) -> Option<&'a [T::Native]> {
        let values = self.source.as_any().downcast_ref::<PrimitiveArray<T>>()?.values();
        values.get(self.first..self.first.checked_add(self.len)?)
    }

    pub(super) fn dictionary<K: ArrowDictionaryKeyType>(self) -> Option<(&'a [K::Native], &'a dyn Array)> {
        let dict = self.source.as_any().downcast_ref::<DictionaryArray<K>>()?;
        let keys = dict.keys().values().get(self.first..self.first.checked_add(self.len)?)?;
        Some((keys, dict.values().as_ref()))
    }
}

impl<'a, A: Array + ?Sized> ArrowWindow<&'a A> {
    #[cfg(test)]
    pub(super) fn all(source: &'a A) -> Self { Self { source, first: 0, len: source.len() } }

    pub(super) fn data_type(self) -> &'a DataType { self.source.data_type() }

    pub(super) fn nulls(self) -> Option<ArrowWindow<&'a NullBuffer>> {
        self.source.nulls().map(|nulls| self.over(nulls))
    }

    pub(super) fn is_valid(self, row: usize) -> bool { self.source.is_valid(self.first + row) }
}

impl<'a, T: ByteArrayType> ArrowWindow<&'a GenericByteArray<T>> {
    pub(super) fn value(self, row: usize) -> &'a T::Native { self.source.value(self.first + row) }
}

impl<'a> ArrowWindow<&'a BooleanArray> {
    pub(super) fn values(self) -> ArrowWindow<&'a BooleanBuffer> { self.over(self.source.values()) }
}

impl<'a> ArrowWindow<&'a NullBuffer> {
    pub(super) fn validity(source: &'a NullBuffer, first: usize, len: usize) -> Option<Self> {
        (first.checked_add(len)? <= source.len()).then_some(Self { source, first, len })
    }

    pub(super) fn present(self, row: usize) -> bool { self.source.is_valid(self.first + row) }

    #[cfg(test)]
    pub(super) fn mask(source: &'a NullBuffer) -> Self { Self { source, first: 0, len: source.len() } }

    pub(super) fn inner(self) -> ArrowWindow<&'a BooleanBuffer> { self.over(self.source.inner()) }

    pub(super) fn source_has_nulls(self) -> bool { self.source.null_count() != 0 }

    pub(super) fn null_count(self) -> usize {
        if self.len == self.source.len() || self.source.null_count() == 0 { return self.source.null_count(); }
        let bits = self.source.inner();
        self.len - bits.inner().count_set_bits_offset(bits.offset() + self.first, self.len)
    }
}

impl<'a> ArrowWindow<&'a BooleanBuffer> {
    pub(super) fn bit_chunks(self) -> BitChunks<'a> {
        BitChunks::new(self.source.values(), self.source.offset() + self.first, self.len)
    }
}
