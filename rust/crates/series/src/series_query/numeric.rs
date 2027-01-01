//! Numeric sample values in network byte order. Read counts only after
//! checking the remaining extent, and charge each owned field before copying.
use super::*;
use std::collections::BTreeMap;
use rtdb_schema::model::F64;
use crate::series_frames::{Frame, Spacing};
#[cfg(feature = "execution")]
use crate::{pending::Pending, series_axis::frame_size_valid};
#[cfg(feature = "execution")]
use rtdb_value::model::entry_bytes;

#[cfg_attr(not(feature = "execution"), allow(dead_code, reason = "Only an execution decodes stored values."))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod numeric_w40_step;
use numeric_w40_step::{Spaced, Stored, spacing_tag, stored_count, value_tag};
#[cfg(feature = "execution")]
use numeric_w40_step::{tagged_spacing, tagged_value};

fn malformed() -> Anomaly { invalid_predicate("Invalid numeric series value") }

const FIELDS: &[u8; 4] = b"RTN1";
const FRAME: &[u8; 4] = b"RTF1";
const HEADER: usize = 8;

fn payload_len(bytes: &mut &[u8], magic: &[u8; 4]) -> Result<usize> {
    if take::<4>(bytes)? != *magic { return Err(malformed()); }
    Ok(u32::from_be_bytes(take(bytes)?) as usize)
}

impl Input {
    /// Only the first storage page is available when sizing the buffer.
    pub fn prefix_len(self, mut first: &[u8], stored: u64) -> Result<usize> {
        let magic = match self { Self::Fields => FIELDS, Self::Frames => FRAME };
        let len = payload_len(&mut first, magic)?;
        numeric_w40_step::stored_end(HEADER, len, stored).ok_or_else(malformed)
    }
}

fn split<'a>(mut bytes: &'a [u8], magic: &[u8; 4]) -> Result<(&'a [u8], &'a [u8])> {
    let len = payload_len(&mut bytes, magic)?;
    bytes.split_at_checked(len).ok_or_else(malformed)
}

fn attach(mut bytes: Vec<u8>, attachment: &[u8]) -> Result<Vec<u8>> {
    let len = numeric_w40_step::payload_extent(bytes.len(), HEADER).ok_or_else(malformed)?;
    bytes.get_mut(4..HEADER).ok_or_else(malformed)?.copy_from_slice(&len.to_be_bytes());
    bytes.extend_from_slice(attachment);
    Ok(bytes)
}

fn replace(bytes: &[u8], magic: &[u8; 4], attachment: &[u8]) -> Result<Vec<u8>> {
    let (_, old) = split(bytes, magic)?;
    let kept = bytes.get(..bytes.len() - old.len()).ok_or_else(malformed)?;
    Ok([kept, attachment].concat())
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (word, rest) = bytes.split_first_chunk::<N>().ok_or_else(malformed)?;
    *bytes = rest;
    Ok(*word)
}

#[cfg(feature = "execution")]
fn name<'a>(bytes: &mut &'a [u8]) -> Result<&'a str> {
    let length = usize::from(u16::from_be_bytes(take(bytes)?));
    let (field, rest) = bytes.split_at_checked(length).ok_or_else(malformed)?;
    *bytes = rest;
    std::str::from_utf8(field).map_err(|_| malformed())
}

fn write_name(bytes: &mut Vec<u8>, field: &str) -> Result<()> {
    bytes.extend(stored_count(field.len()).ok_or_else(malformed)?.to_be_bytes());
    bytes.extend(field.as_bytes());
    Ok(())
}

fn write_decimal(bytes: &mut Vec<u8>, scale: u8, unscaled: i128) -> Result<()> {
    let valid = Value::decimal(unscaled, u32::from(scale)).is_some();
    let (tag, scale) = numeric_w40_step::decimal_header(valid, scale).ok_or_else(malformed)?;
    bytes.extend([tag, scale]);
    bytes.extend(unscaled.to_be_bytes());
    Ok(())
}

fn write_value(bytes: &mut Vec<u8>, value: &Value) -> Result<()> {
    match value {
        Value::Null => bytes.push(value_tag(Stored::Null)),
        Value::Int64(n) => { bytes.push(value_tag(Stored::Int64)); bytes.extend(n.to_be_bytes()); }
        Value::Float64(F64(n)) => { bytes.push(value_tag(Stored::Float64)); bytes.extend(n.to_be_bytes()); }
        Value::Decimal { scale, unscaled } => write_decimal(bytes, *scale, *unscaled)?,
        _ => return Err(malformed()),
    }
    Ok(())
}

pub fn encode_fields(fields: &BTreeMap<String, Value>) -> Result<Vec<u8>> {
    encode_fields_with_attachment(fields, &[])
}

/// Encode RTN1 fields followed by the caller's opaque bytes.
pub fn encode_fields_with_attachment(fields: &BTreeMap<String, Value>, attachment: &[u8]) -> Result<Vec<u8>> {
    let mut bytes = FIELDS.to_vec();
    bytes.extend([0; 4]);
    for (field, value) in fields {
        write_name(&mut bytes, field)?;
        write_value(&mut bytes, value)?;
    }
    attach(bytes, attachment)
}

/// Borrow the suffix after checking the RTN1 header and extent only.
pub fn fields_attachment(bytes: &[u8]) -> Result<&[u8]> {
    Ok(split(bytes, FIELDS)?.1)
}

/// Preserve the RTN1 header and fields verbatim without decoding them.
pub fn replace_fields_attachment(bytes: &[u8], attachment: &[u8]) -> Result<Vec<u8>> {
    replace(bytes, FIELDS, attachment)
}

#[cfg(feature = "execution")]
fn read_value(bytes: &mut &[u8]) -> Result<Value> {
    let [tag] = take::<1>(bytes)?;
    Ok(match tagged_value(tag).ok_or_else(malformed)? {
        Stored::Null => Value::Null,
        Stored::Int64 => Value::Int64(i64::from_be_bytes(take(bytes)?)),
        Stored::Float64 => Value::Float64(F64(f64::from_be_bytes(take(bytes)?))),
        Stored::Decimal => {
            let [scale] = take::<1>(bytes)?;
            Value::decimal(i128::from_be_bytes(take(bytes)?), u32::from(scale)).ok_or_else(malformed)?
        }
    })
}

#[cfg(feature = "execution")]
pub(super) fn fields(bytes: &[u8], memory: &mut impl Admission) -> Result<(BTreeMap<String, Value>, u64)> {
    let (mut bytes, _) = split(bytes, FIELDS)?;
    let mut out = BTreeMap::new();
    let mut memory = Pending::new(memory);
    while !bytes.is_empty() {
        let field = name(&mut bytes)?;
        let value = read_value(&mut bytes)?;
        memory.charge(numeric_w40_step::field_charge(entry_bytes::<String, Value>(), field.len()))?;
        if out.insert(field.to_owned(), value).is_some() { return Err(malformed()); }
    }
    Ok((out, memory.retain()))
}

fn write_spacing(bytes: &mut Vec<u8>, spacing: &Spacing) {
    match spacing {
        Spacing::Step(step) => { bytes.push(spacing_tag(Spaced::Step)); bytes.extend(step.to_be_bytes()); }
        Spacing::Offsets(offsets) => {
            bytes.push(spacing_tag(Spaced::Offsets));
            for offset in offsets { bytes.extend(offset.to_be_bytes()); }
        }
    }
}

pub fn encode_frame(at: i64, samples: usize, spacing: Spacing, columns: BTreeMap<String, Vec<f64>>) -> Result<Vec<u8>> {
    encode_frame_with_attachment(at, samples, spacing, columns, &[])
}

/// Encode an RTF1 frame followed by the caller's opaque bytes.
pub fn encode_frame_with_attachment(
    at: i64, samples: usize, spacing: Spacing, columns: BTreeMap<String, Vec<f64>>, attachment: &[u8],
) -> Result<Vec<u8>> {
    let mut bytes = FRAME.to_vec();
    bytes.extend([0; 4]);
    bytes.extend(stored_count(samples).ok_or_else(malformed)?.to_be_bytes());
    write_spacing(&mut bytes, &spacing);
    for (field, values) in &columns {
        write_name(&mut bytes, field)?;
        for number in values { bytes.extend(number.to_be_bytes()); }
    }
    Frame::new(at, samples, spacing, columns)?;
    attach(bytes, attachment)
}

/// Borrow the suffix after checking the RTF1 header and extent only.
pub fn frame_attachment(bytes: &[u8]) -> Result<&[u8]> {
    Ok(split(bytes, FRAME)?.1)
}

/// Preserve the RTF1 header and frame verbatim without decoding them.
pub fn replace_frame_attachment(bytes: &[u8], attachment: &[u8]) -> Result<Vec<u8>> {
    replace(bytes, FRAME, attachment)
}

#[cfg(feature = "execution")]
/// `n` words of eight bytes. The caller has charged them.
fn words<T>(bytes: &mut &[u8], n: usize, read: fn([u8; 8]) -> T) -> Result<Vec<T>> {
    let mut words = Vec::with_capacity(n);
    for _ in 0..n { words.push(read(take(bytes)?)); }
    Ok(words)
}

#[cfg(feature = "execution")]
fn read_spacing(bytes: &mut &[u8], n: usize, memory: &mut impl Admission) -> Result<Spacing> {
    let [tag] = take::<1>(bytes)?;
    match tagged_spacing(tag).ok_or_else(malformed)? {
        Spaced::Step => Ok(Spacing::Step(i64::from_be_bytes(take(bytes)?))),
        Spaced::Offsets => {
            memory.charge(numeric_w40_step::numbers_charge(n))?;
            Ok(Spacing::Offsets(words(bytes, n, i64::from_be_bytes)?))
        }
    }
}

#[cfg(feature = "execution")]
pub(super) fn frame(at: i64, bytes: &[u8], memory: &mut impl Admission) -> Result<(Frame, u64)> {
    let (mut bytes, _) = split(bytes, FRAME)?;
    let n = usize::from(u16::from_be_bytes(take(&mut bytes)?));
    if !frame_size_valid(n) { return Err(malformed()); }
    let mut memory = Pending::new(memory);
    memory.charge(size_of::<Frame>() as u64)?;
    let spacing = read_spacing(&mut bytes, n, &mut memory)?;
    let mut columns = BTreeMap::new();
    while !bytes.is_empty() {
        let field = name(&mut bytes)?;
        memory.charge(numeric_w40_step::column_charge(entry_bytes::<String, Vec<f64>>(), field.len(), n))?;
        let column = words(&mut bytes, n, f64::from_be_bytes)?;
        numeric_w40_step::distinct_column(columns.insert(field.to_owned(), column).is_some()).ok_or_else(malformed)?;
    }
    Ok((Frame::new(at, n, spacing, columns)?, memory.retain()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::workspace::Workspace;

    #[test]
    fn first_page_sizes_the_numeric_prefix_against_the_stored_extent() {
        let header = b"RTF1\0\x04\0\0";
        assert_eq!(Input::Frames.prefix_len(header, 300_000).unwrap(), 262_152);
        assert!(Input::Frames.prefix_len(header, 262_151).is_err());
        assert!(Input::Fields.prefix_len(header, 300_000).is_err());
        assert!(Input::Fields.prefix_len(b"RTN1\0", 300_000).is_err());
    }

    #[test]
    fn fields_borrow_and_replace_opaque_bytes_without_charging_them() {
        let map = [("x".into(), Value::Int64(1))].into();
        let plain = encode_fields(&map).unwrap();
        assert_eq!(&plain[..8], b"RTN1\0\0\0\x0c");
        assert!(fields_attachment(&plain).unwrap().is_empty());
        let suffix = vec![0xff; 1 << 16];
        let bytes = encode_fields_with_attachment(&map, &suffix).unwrap();
        assert!(std::ptr::eq(fields_attachment(&bytes).unwrap(), &bytes[plain.len()..]));
        assert_eq!(fields_attachment(&bytes).unwrap(), suffix.as_slice());
        let changed = replace_fields_attachment(&bytes, b"\0").unwrap();
        assert_eq!(fields_attachment(&changed).unwrap(), b"\0");
        assert_eq!(replace_fields_attachment(&changed, &[]).unwrap(), plain);
        let (_, held) = fields(&plain, &mut Workspace::default()).unwrap();
        assert_eq!(fields(&bytes, &mut Workspace::new(held)).unwrap(), (map, held));
    }

    #[test]
    fn frame_suffix_is_outside_the_columns_and_their_admission() {
        let columns = BTreeMap::from([("x".into(), vec![1., 2.])]);
        let spacing = Spacing::Offsets(vec![0, 3]);
        let plain = encode_frame(-5, 2, spacing.clone(), columns.clone()).unwrap();
        assert_eq!(&plain[..8], b"RTF1\0\0\0\x26");
        assert!(frame_attachment(&plain).unwrap().is_empty());
        let suffix = vec![0xff; 1 << 16];
        let bytes = encode_frame_with_attachment(-5, 2, spacing.clone(), columns.clone(), &suffix).unwrap();
        assert!(std::ptr::eq(frame_attachment(&bytes).unwrap(), &bytes[plain.len()..]));
        assert_eq!(frame_attachment(&bytes).unwrap(), suffix.as_slice());
        let changed = replace_frame_attachment(&bytes, b"\0").unwrap();
        assert_eq!(frame_attachment(&changed).unwrap(), b"\0");
        assert_eq!(replace_frame_attachment(&changed, &[]).unwrap(), plain);
        let (_, held) = frame(-5, &plain, &mut Workspace::default()).unwrap();
        let expected = Frame::new(-5, 2, spacing, columns).unwrap();
        assert_eq!(frame(-5, &bytes, &mut Workspace::new(held)).unwrap(), (expected, held));
    }

    #[test]
    fn wrong_magic_and_truncated_extents_refuse_even_for_attachment_access() {
        let mut memory = Workspace::default();
        let row = encode_fields(&[("x".into(), Value::Null)].into()).unwrap();
        let block = encode_frame(0, 1, Spacing::Step(1), BTreeMap::new()).unwrap();
        for bytes in (0..row.len()).map(|n| &row[..n]).chain([block.as_slice()]) {
            assert!(fields_attachment(bytes).is_err());
            assert!(replace_fields_attachment(bytes, &[]).is_err());
            assert!(fields(bytes, &mut memory).is_err());
        }
        for bytes in (0..block.len()).map(|n| &block[..n]).chain([row.as_slice()]) {
            assert!(frame_attachment(bytes).is_err());
            assert!(replace_frame_attachment(bytes, &[]).is_err());
            assert!(frame(0, bytes, &mut memory).is_err());
        }
        assert_eq!(memory.charged(), 0);
    }

    #[test]
    fn malformed_payloads_cannot_consume_attachment_bytes_and_return_partial_admissions() {
        let mut memory = Workspace::default();
        memory.charge(17).unwrap();
        for bytes in [
            &b"RTN1\0\0\0\x05\0\x01x\0\0\0\0"[..],
            b"RTN1\0\0\0\x04\0\x01x\xff",
            b"RTN1\0\0\0\x08\0\x01x\0\0\x01x\0",
            b"RTN1\0\0\0\x04\0\x01x\x01\0\0\0\0\0\0\0\0",
        ] {
            assert!(fields_attachment(bytes).is_ok());
            assert!(fields(bytes, &mut memory).is_err());
            assert_eq!(memory.charged(), 17);
        }
        let bytes = b"RTF1\0\0\0\x03\0\x02\x01";
        let bytes = replace_frame_attachment(bytes, &[0; 16]).unwrap();
        assert!(frame(0, &bytes, &mut memory).is_err());
        assert_eq!(memory.charged(), 17);
    }
}
