use std::io::{BufReader, Read, Seek, SeekFrom};
use std::ops::ControlFlow;
use std::sync::Arc;

use arrow_schema::Schema;
use rtdb_columnar::FundedBatch;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_schema_vocab::copy_format::CopyFormat;
use rtdb_pg_codec::transit::{DecodedTransit, TransitCodec};
use rtdb_session::{IngestDocuments, PutDocuments};
use {rtdb_storage_encoding::{logical::{ListKind, LogicalType}, ordered::StructFields, id::TableRef, value::Value}, rtdb_value::error::Result};

use super::{io_error, protocol};

const PAGE_ROWS: usize = 128;

pub(super) enum TransitDocuments {
    Arrow(IngestDocuments),
    Rows(Vec<StructFields<Value>>, Held),
}

/// The charge for the decoded values that are held.
#[derive(Default)]
pub(super) struct Held(Option<Arc<MemoryReservation>>);

impl Held {
    /// Adds the charge for one value, and room for the `cells` that it is spread over: each stands beside its row, in a list
    /// that grows.
    fn add(&mut self, mut charge: Arc<MemoryReservation>, cells: usize) -> Result<()> {
        let room = cells.checked_mul(4 * std::mem::size_of::<(usize, Value)>())
            .ok_or_else(|| protocol("COPY allocation overflow"))?;
        let mut room = charge.budget().reserve(room)?;
        let shared = || protocol("The charge of a COPY value is shared");
        Arc::get_mut(&mut charge).ok_or_else(shared)?.absorb(Arc::get_mut(&mut room).ok_or_else(shared)?)?;
        match &mut self.0 {
            Some(held) => Arc::get_mut(held).ok_or_else(shared)?.absorb(Arc::get_mut(&mut charge).ok_or_else(shared)?),
            None => {
                self.0 = Some(charge);
                Ok(())
            }
        }
    }
}

impl TransitDocuments {
    pub(super) fn row_count(&self) -> usize {
        match self {
            Self::Arrow(documents) => documents.row_count(),
            Self::Rows(rows, _) => rows.len(),
        }
    }

    pub(super) fn into_operation(self, table: TableRef, memory: &Arc<MemoryBudget>) -> Result<PutDocuments> {
        match self {
            Self::Arrow(documents) => Ok(PutDocuments::arrow(table, documents)),
            Self::Rows(rows, _held) => PutDocuments::rows(table, rows, memory),
        }
    }
}

pub(super) fn read(
    file: &mut (impl Read + Seek), format: CopyFormat, size: usize, owns_transaction: bool, memory: &Arc<MemoryBudget>,
) -> Result<TransitDocuments> {
    {
        let mut pages = DocumentPages::default();
        let staged = visit(file, format, size, memory, |decoded| {
            let valid_id = pages.append(decoded)?;
            if !valid_id || (pages.rows == PAGE_ROWS && !pages.flush(owns_transaction, memory)) {
                pages = DocumentPages::default();
                return Ok(ControlFlow::Break(()));
            }
            Ok(ControlFlow::Continue(()))
        })?;
        if staged.is_continue()
            && pages.flush(owns_transaction, memory)
            && !pages.finished.is_empty()
            && let Ok(documents) = IngestDocuments::coalesce(pages.finished, memory)
        {
            return Ok(TransitDocuments::Arrow(documents));
        }
    }

    // The row writer owns layouts whose union order or nested field presence can change across
    // pages or operations, and the original document used by a missing-ID diagnostic.
    let (mut rows, mut held) = (Vec::new(), Held::default());
    let _ = visit(file, format, size, memory, |decoded| {
        let (value, charge) = decoded.into_parts();
        let Value::Struct(fields) = value else { return Err(expected_document()); };
        held.add(charge, 1)?;
        rows.push(fields);
        Ok(ControlFlow::Continue(()))
    })?;
    Ok(TransitDocuments::Rows(rows, held))
}

fn visit(
    file: &mut (impl Read + Seek), format: CopyFormat, size: usize, memory: &Arc<MemoryBudget>,
    consume: impl FnMut(DecodedTransit) -> Result<ControlFlow<()>>,
) -> Result<ControlFlow<()>> {
    file.seek(SeekFrom::Start(0)).map_err(io_error)?;
    let reader = BufReader::new(file);
    if format == CopyFormat::TransitJson {
        TransitCodec::visit_json_sequence(reader, io_error, memory, consume)
    } else {
        TransitCodec::visit_msgpack_sequence(reader, size, io_error, memory, consume)
    }
}

fn expected_document() -> rtdb_value::error::Anomaly {
    protocol("COPY Transit values must be documents")
}

#[derive(Default)]
struct DocumentPages {
    rows: usize,
    columns: StructFields<Vec<(usize, Value)>>,
    types: StructFields<LogicalType>,
    finished: Vec<IngestDocuments>,
    /// Pays for `columns`.
    held: Held,
}

impl DocumentPages {
    fn append(&mut self, decoded: DecodedTransit) -> Result<bool> {
        let (value, charge) = decoded.into_parts();
        let Value::Struct(fields) = value else { return Err(expected_document()); };
        self.held.add(charge, fields.len())?;
        let mut valid_id = false;
        for (name, value) in fields {
            if name == "_id" {
                valid_id = matches!(&value, Value::Utf8(_) | Value::Keyword(_) | Value::I8(_) | Value::I16(_)
                    | Value::I32(_) | Value::I64(_) | Value::Uuid(_));
            }
            let column = self.columns.entry(name).or_default();
            if let Some((_, prior)) = column.last_mut().filter(|(row, _)| *row == self.rows) {
                *prior = value;
            } else {
                column.push((self.rows, value));
            }
        }
        self.rows += 1;
        Ok(valid_id)
    }

    fn flush(&mut self, owns_transaction: bool, memory: &Arc<MemoryBudget>) -> bool {
        if self.rows == 0 { return true; }
        match self.finish_page(owns_transaction, memory) {
            Ok(Some(page)) => {
                self.rows = 0;
                self.held = Held::default();
                self.finished.push(page);
                true
            }
            Ok(None) | Err(_) => false,
        }
    }

    fn finish_page(&mut self, owns_transaction: bool, memory: &Arc<MemoryBudget>) -> Result<Option<IngestDocuments>> {
        if !owns_transaction && !self.finished.is_empty()
            && (self.columns.len() != self.types.len() || self.columns.keys().any(|name| !self.types.contains_key(name)))
        {
            return Ok(None);
        }
        let metadata = memory.reserve(4096)?;
        let mut fields = Vec::with_capacity(self.columns.len());
        let mut columns = Vec::with_capacity(self.columns.len());
        for (name, entries) in std::mem::take(&mut self.columns) {
            let ty = sparse_column_type(self.rows, &entries);
            let shape = match &ty { LogicalType::Maybe(inner) => inner.as_ref(), _ => &ty };
            if !compatible(shape) || (!owns_transaction && ty.nullable()) { return Ok(None); }
            if *shape != LogicalType::Null {
                match self.types.get(&name) {
                    Some(existing) if existing != shape => return Ok(None),
                    Some(_) => {}
                    None => { self.types.insert(name.clone(), shape.clone()); }
                }
            }
            let cells = sparse_column_cells(self.rows, &entries).collect::<Vec<_>>();
            columns.push(rtdb_columnar::copy_funded_column_refs(&ty, &cells, memory)?);
            fields.push(rtdb_columnar::to_field(name, &ty)?);
        }
        let batch = FundedBatch::from_columns(Arc::new(Schema::new(fields)), columns, self.rows)?.with_schema_reservation(metadata);
        IngestDocuments::from_payload(&batch, memory)
    }
}

fn sparse_column_type(rows: usize, entries: &[(usize, Value)]) -> LogicalType {
    let mut ty = LogicalType::Nothing;
    let mut next_row = 0;
    for (row, value) in entries {
        if *row > next_row { ty = ty.join(&LogicalType::Null); }
        let actual = value.logical_type();
        if ty != actual { ty = ty.join(&actual); }
        next_row = *row + 1;
    }
    if next_row < rows { ty = ty.join(&LogicalType::Null); }
    ty
}

fn sparse_column_cells(rows: usize, entries: &[(usize, Value)]) -> impl ExactSizeIterator<Item = &Value> {
    let mut entries = entries.iter().peekable();
    (0..rows).map(move |row| entries.next_if(|(index, _)| *index == row).map_or(&Value::Null, |(_, value)| value))
}

fn compatible(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Null | LogicalType::Scalar(_) => true,
        LogicalType::List { kind: ListKind::List, element } => match element.as_ref() {
            LogicalType::Maybe(inner) => matches!(inner.as_ref(), LogicalType::Scalar(_)),
            LogicalType::Null | LogicalType::Nothing | LogicalType::Scalar(_) => true,
            _ => false,
        },
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_pg_codec::transit::{TransitValue as T, wire as transit};
    use std::io::Cursor;

    const FORMATS: [CopyFormat; 2] = [CopyFormat::TransitJson, CopyFormat::TransitMsgpack];

    fn encode(format: CopyFormat, value: &T) -> Vec<u8> {
        match format {
            CopyFormat::TransitJson => transit::encode_json(value).unwrap(),
            CopyFormat::TransitMsgpack => transit::encode_msgpack(value).unwrap(),
            _ => unreachable!(),
        }
    }

    fn read_bytes(bytes: &[u8], format: CopyFormat, owns_transaction: bool, memory: &Arc<MemoryBudget>) -> Result<TransitDocuments> {
        read(&mut Cursor::new(bytes), format, bytes.len(), owns_transaction, memory)
    }

    #[test]
    fn transit_copy_combines_heterogeneous_pages_into_one_arrow_write() {
        let memory = MemoryBudget::new(1 << 28);
        let messages = (0..PAGE_ROWS + 2).map(|row| {
            let mut fields = vec![
                (T::Keyword("xt/id".into()), T::Bool(false)),
                (T::String("vector".into()), T::Array(vec![T::Float(-0.0), T::Null, T::Float(2.5)])),
                (T::String("_id".into()), T::Integer(row as i64)),
            ];
            let label = match row % PAGE_ROWS {
                1 => Some(T::Null),
                3 => Some(T::String("text".into())),
                0 if row >= PAGE_ROWS => Some(T::String("new page".into())),
                _ => None,
            };
            if let Some(label) = label {
                fields.push((T::String("label".into()), T::Bool(true)));
                fields.push((T::Keyword("label".into()), label));
            }
            if row >= PAGE_ROWS {
                fields.push((T::String("new".into()), T::Bool(row % 2 == 0)));
            }
            T::Map(fields)
        }).collect::<Vec<_>>();
        for format in FORMATS {
            let bytes = messages.iter().flat_map(|message| encode(format, message)).collect::<Vec<_>>();
            let actual = read_bytes(&bytes, format, true, &memory).unwrap();
            assert_eq!(actual.row_count(), messages.len());
            let table = TableRef::new("public", "docs");
            assert!(matches!(actual, TransitDocuments::Arrow(_)));
            actual.into_operation(table, &memory).unwrap();
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn transit_copy_reports_wire_errors_before_document_conversion_errors() {
        let memory = MemoryBudget::new(1 << 22);
        for (format, tail) in [(CopyFormat::TransitJson, b"\n\n}".as_slice()), (CopyFormat::TransitMsgpack, b"\xdd\0".as_slice())] {
            for prefix in [Vec::new(), encode(format, &T::Map(Vec::new()))] {
                let mut bytes = prefix;
                bytes.extend(encode(format, &T::Integer(1)));
                let Err(document) = read_bytes(&bytes, format, false, &memory) else { panic!("Expected invalid document") };
                assert_eq!(document, expected_document());
                bytes.extend_from_slice(tail);
                let expected = match format {
                    CopyFormat::TransitJson => transit::decode_json_sequence(&bytes, &memory),
                    _ => transit::decode_msgpack_sequence(&bytes, &memory),
                }.unwrap_err();
                let Err(actual) = read_bytes(&bytes, format, false, &memory) else { panic!("Expected invalid wire value") };
                assert_eq!(actual, expected);
            }
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn transit_copy_charges_each_use_of_a_cached_name_and_refuses_what_does_not_fit() {
        // The JSON writer has no short codes, so its text is made here. The other writer uses them.
        let document = |format, length: usize, uses: usize| {
            let name = "a".repeat(length);
            if format == CopyFormat::TransitJson {
                return format!("{{\"_id\":1,\"n\":[\"~:{name}\"{}]}}", ",\"^0\"".repeat(uses - 1)).into_bytes();
            }
            encode(format, &T::Map(vec![
                (T::String("_id".into()), T::Integer(1)),
                (T::String("n".into()), T::Array(vec![T::Keyword(name); uses])),
            ]))
        };
        let memory = MemoryBudget::new(1 << 22);
        for format in FORMATS {
            let fits = document(format, 64, 16);
            assert_eq!(read_bytes(&fits, format, true, &memory).unwrap().row_count(), 1);
            // The text is under 20 KiB, and its names together have 16 MiB.
            let large = document(format, 1 << 13, 1 << 11);
            assert!(large.len() < 20 << 10);
            let Err(refused) = read_bytes(&large, format, true, &memory) else { panic!("Expected a memory refusal") };
            assert_eq!(refused.kind, memory.reserve(1 << 23).unwrap_err().kind);
            assert_eq!(memory.used_bytes(), 0);
            assert_eq!(read_bytes(&fits, format, true, &memory).unwrap().row_count(), 1);
        }
        assert!(memory.peak_bytes() <= 1 << 22);
    }

    #[test]
    fn transit_copy_keeps_original_missing_id_diagnostics() {
        let memory = MemoryBudget::new(1 << 22);
        let document = |id| T::Map(vec![(T::String("_id".into()), T::Integer(id))]);
        let rejected = T::Map(vec![(T::String("field".into()), T::Null)]);
        for format in FORMATS {
            let messages = (0..PAGE_ROWS as i64).map(document).chain([rejected.clone(), document(-1)]);
            let bytes = messages.flat_map(|message| encode(format, &message)).collect::<Vec<_>>();
            let actual = read_bytes(&bytes, format, true, &memory).unwrap();
            let TransitDocuments::Rows(rows, held) = actual else { panic!("Expected row diagnostic input") };
            assert_eq!(rows.len(), PAGE_ROWS + 2);
            for (row, fields) in rows[..PAGE_ROWS].iter().enumerate() {
                assert_eq!(fields.get("_id"), Some(&Value::I64(row as i64)));
            }
            assert_eq!(rows[PAGE_ROWS].keys().map(String::as_str).collect::<Vec<_>>(), ["field"]);
            assert_eq!(rows[PAGE_ROWS].get("field"), Some(&Value::Null));
            assert_eq!(rows[PAGE_ROWS + 1].get("_id"), Some(&Value::I64(-1)));
            drop(held);
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn transit_copy_keeps_nullable_rows_for_union_order_in_an_open_transaction() {
        let memory = MemoryBudget::new(1 << 22);
        let bytes = br#"{"_id":1,"v":null}{"_id":2,"v":7}"#;
        let auto = read_bytes(bytes, CopyFormat::TransitJson, true, &memory).unwrap();
        let explicit = read_bytes(bytes, CopyFormat::TransitJson, false, &memory).unwrap();
        assert!(matches!(auto, TransitDocuments::Arrow(_)));
        assert!(matches!(explicit, TransitDocuments::Rows(..)));

        let table = TableRef::new("public", "docs");
        auto.into_operation(table.clone(), &memory).unwrap();
        explicit.into_operation(table, &memory).unwrap();
        assert_eq!(memory.used_bytes(), 0);
    }
}
