//! Numeric sample values in network byte order. Read counts only after
//! checking the remaining extent, and charge each owned field before copying.
use super::*;
use crate::read::series::Pending;
use crate::{series_frames::{Frame, Spacing, MAX_FRAME_SAMPLES}, workspace::entry_bytes};

pub(super) fn malformed() -> Anomaly { invalid_predicate("Invalid numeric series value") }

pub(super) fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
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
    let mut bytes = b"RTN1".to_vec();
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
    Ok(bytes)
}

pub(super) fn fields(mut bytes: &[u8], memory: &mut impl Admission) -> Result<(BTreeMap<String, Value>, u64)> {
    if take::<4>(&mut bytes)? != *b"RTN1" { return Err(malformed()); }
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
    let mut bytes = b"RTF1".to_vec();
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
    Ok(bytes)
}

pub(super) fn frame(at: i64, mut bytes: &[u8], memory: &mut impl Admission) -> Result<(Frame, u64)> {
    if take::<4>(&mut bytes)? != *b"RTF1" { return Err(malformed()); }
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

#[test]
fn truncated_records_return_partial_admissions() {
    let mut memory = crate::workspace::Workspace::default();
    memory.charge(17).unwrap();
    let mut bytes = encode_fields(&[("x".into(), Value::Int64(1))].into()).unwrap();
    bytes.push(0);
    assert!(fields(&bytes, &mut memory).is_err());
    assert_eq!(memory.charged(), 17);
    assert!(frame(0, b"RTF1\0\x02\x01", &mut memory).is_err());
    assert_eq!(memory.charged(), 17);
}
