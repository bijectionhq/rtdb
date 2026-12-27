//! Numeric sample values in network byte order. Read counts only after
//! checking the remaining extent, and charge each owned field before copying.
use super::*;
use crate::read::series::Pending;
use crate::{series_frames::{Frame, Spacing, MAX_FRAME_SAMPLES}, workspace::entry_bytes};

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
    pub(crate) fn prefix_len(self, mut first: &[u8], stored: u64) -> Result<usize> {
        let magic = match self { Self::Fields => FIELDS, Self::Frames => FRAME };
        let len = payload_len(&mut first, magic)?;
        HEADER.checked_add(len).filter(|&end| end as u64 <= stored).ok_or_else(malformed)
    }
}

fn split<'a>(mut bytes: &'a [u8], magic: &[u8; 4]) -> Result<(&'a [u8], &'a [u8])> {
    let len = payload_len(&mut bytes, magic)?;
    bytes.split_at_checked(len).ok_or_else(malformed)
}

fn attach(mut bytes: Vec<u8>, attachment: &[u8]) -> Result<Vec<u8>> {
    let len = u32::try_from(bytes.len() - HEADER).map_err(|_| malformed())?;
    bytes[4..HEADER].copy_from_slice(&len.to_be_bytes());
    bytes.extend_from_slice(attachment);
    Ok(bytes)
}

fn replace(bytes: &[u8], magic: &[u8; 4], attachment: &[u8]) -> Result<Vec<u8>> {
    let (_, old) = split(bytes, magic)?;
    Ok([&bytes[..bytes.len() - old.len()], attachment].concat())
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (word, rest) = bytes.split_first_chunk::<N>().ok_or_else(malformed)?;
    *bytes = rest;
    Ok(*word)
}

fn name<'a>(bytes: &mut &'a [u8]) -> Result<&'a str> {
    let length = usize::from(u16::from_be_bytes(take(bytes)?));
    let (field, rest) = bytes.split_at_checked(length).ok_or_else(malformed)?;
    *bytes = rest;
    std::str::from_utf8(field).map_err(|_| malformed())
}

fn write_name(bytes: &mut Vec<u8>, field: &str) -> Result<()> {
    bytes.extend(u16::try_from(field.len()).map_err(|_| malformed())?.to_be_bytes());
    bytes.extend(field.as_bytes());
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
        match value {
            Value::Null => bytes.push(0),
            Value::Int64(n) => { bytes.push(1); bytes.extend(n.to_be_bytes()); }
            Value::Float64(F64(n)) => { bytes.push(2); bytes.extend(n.to_be_bytes()); }
            Value::Decimal { scale, unscaled } if Value::decimal(*unscaled, u32::from(*scale)).is_some() => {
                bytes.extend([3, *scale]);
                bytes.extend(unscaled.to_be_bytes());
            }
            _ => return Err(malformed()),
        }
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

pub(super) fn fields(bytes: &[u8], memory: &mut impl Admission) -> Result<(BTreeMap<String, Value>, u64)> {
    let (mut bytes, _) = split(bytes, FIELDS)?;
    let mut out = BTreeMap::new();
    let mut memory = Pending::new(memory);
    while !bytes.is_empty() {
        let field = name(&mut bytes)?;
        let value = match take::<1>(&mut bytes)? {
            [0] => Value::Null,
            [1] => Value::Int64(i64::from_be_bytes(take(&mut bytes)?)),
            [2] => Value::Float64(F64(f64::from_be_bytes(take(&mut bytes)?))),
            [3] => {
                let [scale] = take::<1>(&mut bytes)?;
                Value::decimal(i128::from_be_bytes(take(&mut bytes)?), u32::from(scale)).ok_or_else(malformed)?
            }
            _ => return Err(malformed()),
        };
        let charge = (entry_bytes::<String, Value>() + field.len()) as u64;
        memory.charge(charge)?;
        if out.insert(field.to_owned(), value).is_some() { return Err(malformed()); }
    }
    Ok((out, memory.retain()))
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
    bytes.extend(u16::try_from(samples).map_err(|_| malformed())?.to_be_bytes());
    match &spacing {
        Spacing::Step(step) => { bytes.push(0); bytes.extend(step.to_be_bytes()); }
        Spacing::Offsets(offsets) => {
            bytes.push(1);
            for offset in offsets { bytes.extend(offset.to_be_bytes()); }
        }
    }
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

pub(super) fn frame(at: i64, bytes: &[u8], memory: &mut impl Admission) -> Result<(Frame, u64)> {
    let (mut bytes, _) = split(bytes, FRAME)?;
    let n = usize::from(u16::from_be_bytes(take(&mut bytes)?));
    if !(1..=MAX_FRAME_SAMPLES).contains(&n) { return Err(malformed()); }
    let mut memory = Pending::new(memory);
    memory.charge(size_of::<Frame>() as u64)?;
    let spacing = match take::<1>(&mut bytes)? {
        [0] => Spacing::Step(i64::from_be_bytes(take(&mut bytes)?)),
        [1] => {
            memory.charge((8 * n) as u64)?;
            let mut offsets = Vec::with_capacity(n);
            for _ in 0..n { offsets.push(i64::from_be_bytes(take(&mut bytes)?)); }
            Spacing::Offsets(offsets)
        }
        _ => return Err(malformed()),
    };
    let mut columns = BTreeMap::new();
    while !bytes.is_empty() {
        let field = name(&mut bytes)?;
        let charge = (entry_bytes::<String, Vec<f64>>() + field.len() + 8 * n) as u64;
        memory.charge(charge)?;
        let mut column = Vec::with_capacity(n);
        for _ in 0..n { column.push(f64::from_be_bytes(take(&mut bytes)?)); }
        if columns.insert(field.to_owned(), column).is_some() { return Err(malformed()); }
    }
    Ok((Frame::new(at, n, spacing, columns)?, memory.retain()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workspace::Workspace;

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
