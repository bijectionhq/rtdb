//! One-dimensional PostgreSQL arrays shared by value and Bind readers.
use std::borrow::Cow;
use arrow_array::{ArrowPrimitiveType, PrimitiveArray, builder::PrimitiveBuilder};
use {rtdb_storage_encoding::array_text::visit_array_elements, rtdb_value::error::Result};
use super::{PgType, codec_step, invalid};

#[path = "arrays_w47_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arrays_w47_step;

#[path = "float_array_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod float_array_step;
use float_array_step::Header;

pub(crate) fn visit_array<'a>(
    text: &'a str, mut visit: impl FnMut(Option<Cow<'a, str>>) -> Result<()>,
) -> Result<()> {
    let (text, expected) = parse_text_bounds(text.trim())?;
    let inner = text.strip_prefix('{').and_then(|s| s.strip_suffix('}'))
        .ok_or_else(|| invalid("PostgreSQL array must be one-dimensional"))?;
    let mut count = 0;
    if !inner.trim().is_empty() {
        visit_array_elements(text, true, |value| {
            count += 1;
            visit(value)
        })?;
    }
    if !arrays_w47_step::count_matches(expected, count) {
        return Err(invalid("PostgreSQL array bounds do not match its element count"));
    }
    Ok(())
}

fn parse_text_bounds(text: &str) -> Result<(&str, Option<usize>)> {
    let Some(bounds) = text.strip_prefix('[') else { return Ok((text, None)); };
    let (bounds, contents) = bounds.split_once(']').ok_or_else(|| invalid("Invalid PostgreSQL array bounds"))?;
    let contents = contents.trim_start().strip_prefix('=').ok_or_else(|| invalid("PostgreSQL array must be one-dimensional"))?;
    let (lower, upper) = bounds.split_once(':').ok_or_else(|| invalid("Invalid PostgreSQL array bounds"))?;
    let lower: i32 = lower.trim().parse().map_err(invalid)?;
    let upper: i32 = upper.trim().parse().map_err(invalid)?;
    let count = codec_step::float_array_bounds_count(lower, upper)
        .ok_or_else(|| invalid("Invalid PostgreSQL array bounds"))?;
    if !float_array_step::bounds_hold(i32::try_from(count).map_err(invalid)?, lower) {
        return Err(invalid("Invalid PostgreSQL array bounds"));
    }
    Ok((contents.trim(), Some(count)))
}

/// An array whose header and minimum room for every length word have been checked.
pub(super) struct BinaryElements<'a> {
    input: &'a [u8],
    count: usize,
    nullable: bool,
}

impl<'a> BinaryElements<'a> {
    pub(super) fn read(mut input: &'a [u8], ty: PgType) -> Result<Self> {
        let (count, nullable) = read_count(&mut input, ty)?;
        if !codec_step::binary_array_count_fits(count, input.len()) {
            return Err(invalid("Binary array count exceeds remaining bytes"));
        }
        Ok(Self { input, count, nullable })
    }

    pub(super) fn count(&self) -> usize { self.count }

    /// Nulls and empty strings occupy only their length words.
    pub(super) fn payload_bytes(&self) -> usize { self.input.len() - self.count * 4 }

    pub(super) fn visit(self, mut visit: impl FnMut(Option<&'a [u8]>) -> Result<()>) -> Result<()> {
        let Self { mut input, count, nullable } = self;
        for _ in 0..count {
            let value = read_element(&mut input)?;
            if !arrays_w47_step::accepts_element(nullable, value.is_none()) {
                return Err(invalid("Unexpected NULL in binary array"));
            }
            visit(value)?;
        }
        if float_array_step::has_trailing(input.len()) {
            return Err(invalid("Trailing bytes in PostgreSQL binary value"));
        }
        Ok(())
    }

    pub(super) fn primitive<T: ArrowPrimitiveType>(
        self, decode: impl Fn(&[u8]) -> Result<T::Native>,
    ) -> Result<PrimitiveArray<T>> {
        let mut builder = PrimitiveBuilder::<T>::with_capacity(self.count);
        self.visit(|bytes| {
            builder.append_option(bytes.map(&decode).transpose()?);
            Ok(())
        })?;
        Ok(builder.finish())
    }
}

fn integer(input: &mut &[u8]) -> Result<i32> {
    let (bytes, rest) = input
        .split_first_chunk()
        .ok_or_else(|| invalid("Truncated PostgreSQL binary value"))?;
    *input = rest;
    Ok(i32::from_be_bytes(*bytes))
}

/// Reads the header of an array and checks the declared element type even for empty arrays.
fn read_count(input: &mut &[u8], ty: PgType) -> Result<(usize, bool)> {
    let dimensions = integer(input)?;
    let flags = integer(input)?;
    let same_element = Some(integer(input)?) == ty.descriptor().element_oid;
    let count = match float_array_step::header(dimensions, flags, same_element) {
        Header::Empty => 0,
        Header::OneDimension => read_dimension(input)?,
        Header::OtherElement => return Err(invalid("Unsupported binary array element OID")),
        Header::UnknownFlags => return Err(invalid("Invalid binary array flags")),
        Header::ManyDimensions => return Err(invalid("PostgreSQL array must be one-dimensional")),
    };
    Ok((count, arrays_w47_step::allows_nulls(flags)))
}

fn read_dimension(input: &mut &[u8]) -> Result<usize> {
    let count = integer(input)?;
    let lower = integer(input)?;
    if !float_array_step::bounds_hold(count, lower) {
        return Err(invalid("Invalid PostgreSQL array bounds"));
    }
    usize::try_from(count).map_err(invalid)
}

/// The bytes of the next element, or `None` for a null.
fn read_element<'a>(input: &mut &'a [u8]) -> Result<Option<&'a [u8]>> {
    let length = integer(input)?;
    if float_array_step::is_null(length) {
        return Ok(None);
    }
    let length = usize::try_from(length).map_err(invalid)?;
    let (bytes, rest) = input
        .split_at_checked(length)
        .ok_or_else(|| invalid("Truncated PostgreSQL binary value"))?;
    *input = rest;
    Ok(Some(bytes))
}
