use arrow_buffer::{ArrowNativeType, Buffer};
use arrow_data::ArrayData;
use rtdb_value::error::{Anomaly, Result};

use crate::lib_w42_step;

pub(crate) const STREAM_ALIGNMENT: usize = 8;

pub fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_columnar::errors::INVALID_ARROW, error.to_string())
}

/// The bytes of a place that a length or an offset in a file named.
pub fn within(bytes: &[u8], place: std::ops::Range<usize>) -> Result<&[u8]> {
    bytes.get(place).ok_or_else(|| invalid("Arrow place passes the end of its bytes"))
}

/// The zeros of an alignment gap.
pub fn zeros(gap: usize) -> &'static [u8] {
    const ZEROS: &[u8; 64] = &[0; 64];
    lib_w42_step::padding(ZEROS, gap)
}

pub fn buffer_of(data: &ArrayData, position: usize) -> Result<&Buffer> {
    data.buffers().get(position).ok_or_else(|| invalid("Arrow column lacks a buffer of its layout"))
}

pub fn child_of(data: &ArrayData, position: usize) -> Result<&ArrayData> {
    data.child_data().get(position).ok_or_else(|| invalid("Arrow column lacks a child of its layout"))
}

/// The offsets of a column's rows, with the first and the last of them.
pub(crate) fn row_offsets<O: ArrowNativeType>(data: &ArrayData) -> Result<(&[O], usize, usize)> {
    let short = || invalid("Arrow column has fewer offsets than rows");
    let offsets = buffer_of(data, 0)?.typed_data::<O>().get(data.offset()..).and_then(|rows| rows.get(..=data.len())).ok_or_else(short)?;
    let (Some(first), Some(last)) = (offsets.first(), offsets.last()) else { return Err(short()); };
    Ok((offsets, first.as_usize(), last.as_usize()))
}

pub fn read_error(error: std::io::Error) -> Anomaly { crate::errors::unread(error, invalid) }

/// A bound that some `usize` holds.
pub fn addressable<T>(bound: Option<T>) -> Result<T> { bound.ok_or_else(|| invalid("Arrow allocation exceeds addressable memory")) }
pub fn allocation_add(left: usize, right: usize) -> Result<usize> { addressable(crate::admission_step::checked_allocation_add(left, right)) }
pub fn allocation_mul(left: usize, right: usize) -> Result<usize> { addressable(crate::admission_step::checked_allocation_mul(left, right)) }
