//! Borrow framed cells from a canonical row image. Only the operator's clear
//! body fields are materialized. The enclosing sample is never rewritten.
use super::{
    Admission, BTreeMap, F64, Operator, Result, RowFrame, RowSpacing, Value,
    numeric::{malformed, take}, size_of,
};
use crate::{read::series::Pending, series_frames::{Frame, MAX_FRAME_SAMPLES, Spacing}, workspace::entry_bytes};

const NULL: u8 = 0x02;
const INTEGER: u8 = 0x04;
const FLOAT: u8 = 0x05;
const DECIMAL: u8 = 0x06;
const BYTES: u8 = 0x0a;
const LIST: u8 = 0x0c;
const RECORD: u8 = 0x0d;
const SIGNED: u8 = 0x10;
const UNSIGNED: u8 = 0x11;
const NUMBER: u8 = 0x12;

fn word(input: &mut &[u8]) -> Result<usize> { Ok(u32::from_be_bytes(take(input)?) as usize) }

fn payload<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = word(input)?;
    let (body, rest) = input.split_at_checked(len).ok_or_else(malformed)?;
    *input = rest;
    Ok(body)
}

#[derive(Clone, Copy)]
struct Cell<'a> {
    tag: u8,
    count: usize,
    bytes: &'a [u8],
}

impl<'a> Cell<'a> {
    fn read(input: &mut &'a [u8]) -> Result<Self> {
        let [tag] = take::<1>(input)?;
        let count = match tag {
            LIST | RECORD => word(input)?,
            0x02..=0x0b | 0x0e | SIGNED | UNSIGNED | NUMBER | 0x19 | 0x1b => 0,
            _ => return Err(malformed()),
        };
        let bytes = payload(input)?;
        Ok(Self { tag, count, bytes })
    }

    fn record(self, mut visit: impl FnMut(&'a str, Self) -> Result<()>) -> Result<()> {
        if self.tag != RECORD { return Err(malformed()); }
        let mut bytes = self.bytes;
        let mut prior = None;
        for _ in 0..self.count {
            let name = std::str::from_utf8(payload(&mut bytes)?).map_err(|_| malformed())?;
            if prior.replace(name).is_some_and(|last| last >= name) { return Err(malformed()); }
            visit(name, Self::read(&mut bytes)?)?;
        }
        if !bytes.is_empty() { return Err(malformed()); }
        Ok(())
    }

    fn array<T>(self, samples: usize, mut convert: impl FnMut(Self) -> Result<T>) -> Result<Vec<T>> {
        if self.tag != LIST || self.count != samples { return Err(malformed()); }
        let mut bytes = self.bytes;
        let mut out = Vec::with_capacity(samples);
        for _ in 0..samples { out.push(convert(Self::read(&mut bytes)?)?); }
        if !bytes.is_empty() { return Err(malformed()); }
        Ok(out)
    }

    fn eight(self) -> Result<[u8; 8]> { self.bytes.try_into().map_err(|_| malformed()) }

    fn whole(self) -> Result<i64> {
        match self.tag {
            INTEGER | SIGNED => Ok(i64::from_be_bytes(self.eight()?)),
            UNSIGNED => i64::try_from(u64::from_be_bytes(self.eight()?)).map_err(|_| malformed()),
            FLOAT | NUMBER => {
                let x = f64::from_be_bytes(self.eight()?);
                if x.fract() != 0.0 || x.abs() >= 9_007_199_254_740_992.0 { return Err(malformed()); }
                Ok(x as i64)
            }
            _ => Err(malformed()),
        }
    }

    // Untagged protocol numbers have the binary64 domain. A tagged Int64
    // remains exact even beyond the consecutive integer range of binary64.
    fn number(self) -> Result<f64> {
        let bytes = self.eight()?;
        match self.tag {
            SIGNED => Ok(i64::from_be_bytes(bytes) as f64),
            UNSIGNED => Ok(u64::from_be_bytes(bytes) as f64),
            NUMBER if f64::from_be_bytes(bytes).is_finite() => Ok(f64::from_be_bytes(bytes)),
            FLOAT => {
                let x = f64::from_be_bytes(bytes);
                if x.is_nan() && x.to_bits() != 0x7ff8_0000_0000_0000 { return Err(malformed()); }
                Ok(x)
            }
            _ => Err(malformed()),
        }
    }

    fn scalar(self) -> Result<Value> {
        match self.tag {
            NULL if self.bytes.is_empty() => Ok(Value::Null),
            INTEGER => Ok(Value::Int64(self.whole()?)),
            DECIMAL => {
                let (&scale, coefficient) = self.bytes.split_last().ok_or_else(malformed)?;
                let n = i128::from_be_bytes(coefficient.try_into().map_err(|_| malformed())?);
                if scale > 0 && n % 10 == 0 { return Err(malformed()); }
                Value::decimal(n, u32::from(scale)).ok_or_else(malformed)
            }
            FLOAT | SIGNED | UNSIGNED | NUMBER => Ok(Value::Float64(F64(self.number()?))),
            _ => Err(malformed()),
        }
    }
}

fn body<'a>(mut bytes: &'a [u8], operator: &Operator, layout: Option<&RowFrame>) -> Result<Cell<'a>> {
    let envelope = Cell::read(&mut bytes)?;
    if !bytes.is_empty() || !(4..=5).contains(&envelope.count) { return Err(malformed()); }
    let mut body = None;
    let mut offsets = false;
    let mut address = false;
    let mut custody = false;
    envelope.record(|name, cell| {
        match (name, cell.tag) {
            ("address", RECORD) => {
                cell.record(|_, _| Ok(()))?;
                address = true;
            }
            ("body", RECORD) => body = Some(cell),
            ("custody", BYTES) => custody = true,
            ("offsets", RECORD) => {
                cell.record(|field, offset| {
                    let axis = layout.is_some_and(|layout| {
                        layout.samples == field || matches!(&layout.spacing, RowSpacing::Offsets(name) if name == field)
                    });
                    if offset.tag != INTEGER || axis || operator.fields().any(|name| name == field) {
                        return Err(malformed());
                    }
                    offset.eight()?;
                    Ok(())
                })?;
                offsets = true;
            }
            ("seal", BYTES) => {}
            _ => return Err(malformed()),
        }
        Ok(())
    })?;
    if !address || !custody || !offsets { return Err(malformed()); }
    body.ok_or_else(malformed)
}

pub(super) fn fields(
    bytes: &[u8], operator: &Operator, memory: &mut impl Admission,
) -> Result<(BTreeMap<String, Value>, u64)> {
    let mut pending = Pending::new(memory);
    let mut fields = BTreeMap::new();
    body(bytes, operator, None)?.record(|field, cell| {
        if operator.fields().any(|name| name == field) {
            let value = cell.scalar()?;
            pending.charge((entry_bytes::<String, Value>() + field.len()) as u64)?;
            fields.insert(field.to_owned(), value);
        }
        Ok(())
    })?;
    Ok((fields, pending.retain()))
}

pub(super) fn frame(
    at: i64, bytes: &[u8], operator: &Operator, layout: &RowFrame, memory: &mut impl Admission,
) -> Result<(Frame, u64)> {
    let row = body(bytes, operator, Some(layout))?;
    let mut samples = None;
    let mut offsets = None;
    row.record(|name, cell| {
        if name == layout.samples.as_str() { samples = Some(usize::try_from(cell.whole()?).map_err(|_| malformed())?); }
        if let RowSpacing::Offsets(field) = &layout.spacing && name == field.as_str() { offsets = Some(cell); }
        Ok(())
    })?;
    let n = samples.filter(|n| (1..=MAX_FRAME_SAMPLES).contains(n)).ok_or_else(malformed)?;
    let mut pending = Pending::new(memory);
    pending.charge(size_of::<Frame>() as u64)?;
    let (spacing, reach) = match &layout.spacing {
        RowSpacing::Step(step) => (Spacing::Step(*step), step.checked_mul((n - 1) as i64).ok_or_else(malformed)?),
        RowSpacing::Offsets(_) => {
            pending.charge((8 * n) as u64)?;
            let offsets = offsets.ok_or_else(malformed)?.array(n, Cell::whole)?;
            let last = *offsets.last().ok_or_else(malformed)?;
            (Spacing::Offsets(offsets), last)
        }
    };
    if reach > layout.span_micros { return Err(malformed()); }
    let mut columns = BTreeMap::new();
    row.record(|field, cell| {
        if operator.fields().any(|name| name == field) {
            pending.charge((entry_bytes::<String, Vec<f64>>() + field.len() + 8 * n) as u64)?;
            let values = cell.array(n, |entry| match entry.tag {
                NULL if entry.bytes.is_empty() => Ok(f64::NAN),
                _ => entry.number(),
            })?;
            columns.insert(field.to_owned(), values);
        }
        Ok(())
    })?;
    if operator.fields().any(|name| !columns.contains_key(name)) { return Err(malformed()); }
    Ok((Frame::new(at, n, spacing, columns)?, pending.retain()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{query::Group, series_buckets::SeriesMeasure, series_query::{Input, Reduction},
        series_resample::Method, workspace::Workspace};

    fn framed(tag: u8, count: Option<u32>, bytes: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        if let Some(count) = count { out.extend(count.to_be_bytes()); }
        out.extend((bytes.len() as u32).to_be_bytes());
        out.extend(bytes);
        out
    }

    fn record(cells: &[(&str, Vec<u8>)]) -> Vec<u8> {
        let mut bytes = Vec::new();
        for (name, value) in cells {
            bytes.extend((name.len() as u32).to_be_bytes());
            bytes.extend(name.as_bytes());
            bytes.extend(value);
        }
        framed(0x0d, Some(cells.len() as u32), &bytes)
    }

    fn image(body: Vec<u8>, sealed: bool) -> Vec<u8> {
        let mut root = vec![
            ("address", record(&[("id", framed(9, None, b"id"))])),
            ("body", body),
            ("custody", framed(10, None, b"private")),
            ("offsets", record(&[("clock", framed(4, None, &(-3i64).to_be_bytes()))])),
        ];
        if sealed { root.push(("seal", framed(10, None, b"key"))); }
        record(&root)
    }

    fn run(input: Input, operator: Operator, bytes: &[u8]) -> Result<Vec<Group>> {
        let plan = Reduction { input, operator };
        let mut grid = None;
        let mut memory = Workspace::new(64 << 10);
        let mut fold = plan.begin(&mut grid, plan.support()?, &mut memory)?;
        fold.push(0, bytes, &mut memory)?;
        fold.finish(&mut memory)
    }

    #[test]
    fn only_selected_clear_body_cells_contribute() -> Result<()> {
        let value = 9_007_199_254_740_993i64;
        let mut decimal = (-125i128).to_be_bytes().to_vec();
        decimal.push(2);
        let row = record(&[
            ("d", framed(6, None, &decimal)),
            ("encrypted", framed(10, None, b"ciphertext")),
            ("id", framed(9, None, b"id")),
            ("x", framed(4, None, &value.to_be_bytes())),
        ]);
        let buckets = Operator::Buckets { edges: vec![0, 1], span: 1, measures: vec![
            SeriesMeasure::First("x".into()), SeriesMeasure::First("d".into()), SeriesMeasure::Present("missing".into()),
        ] };
        for sealed in [false, true] {
            let bytes = image(row.clone(), sealed);
            let result = run(Input::RowFields, buckets.clone(), &bytes)?;
            assert_eq!(result[0].measures, [Value::Int64(value), Value::Decimal { scale: 2, unscaled: -125 }, Value::Int64(0)]);
            for name in ["x", "encrypted", "clock"] {
                let read = Operator::Resample { instants: vec![0], field: name.into(), method: Method::Previous, max_gap: 1 };
                let result = run(Input::RowFields, read, &bytes);
                if name == "x" { assert_eq!(result?[0].measures[0], Value::Int64(value)); }
                else { assert!(result.is_err()); }
            }
            assert!(run(Input::Fields, buckets.clone(), &bytes).is_err());
            assert!(run(Input::RowFields, buckets.clone(), &bytes[..bytes.len() - 1]).is_err());
        }
        Ok(())
    }

    #[test]
    fn frame_columns_use_the_body_axis_and_release_malformed_input() -> Result<()> {
        let count = framed(0x11, None, &2u64.to_be_bytes());
        let offsets = [0i64, 3].map(|n| framed(4, None, &n.to_be_bytes())).concat();
        let data = [framed(2, None, &[]), framed(0x12, None, &7.5f64.to_be_bytes())].concat();
        let image = image(record(&[
            ("clock", count.clone()), ("n", count), ("times", framed(12, Some(2), &offsets)), ("x", framed(12, Some(2), &data)),
        ]), false);
        let read = Operator::Resample { instants: vec![0, 3], field: "x".into(), method: Method::Previous, max_gap: 1 };
        for spacing in [RowSpacing::Step(3), RowSpacing::Offsets("times".into())] {
            let mut layout = RowFrame { samples: "n".into(), spacing, span_micros: 3 };
            let result = run(Input::RowFrames(layout.clone()), read.clone(), &image)?;
            assert_eq!(result[0].measures[0], Value::Null);
            assert_eq!(result[1].measures[0], Value::Float64(F64(7.5)));
            layout.samples = "clock".into();
            assert!(run(Input::RowFrames(layout.clone()), read.clone(), &image).is_err());
            layout.samples = "n".into();
            layout.span_micros = 2;
            let mut memory = Workspace::default();
            assert!(frame(0, &image, &read, &layout, &mut memory).is_err());
            assert_eq!(memory.charged(), 0);
        }
        Ok(())
    }
}
