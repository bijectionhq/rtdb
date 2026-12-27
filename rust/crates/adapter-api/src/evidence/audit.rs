//! Decoding and offline checking of the proofs of an audited read, from the reply alone.
//!
//! No server sends such proofs today. [`rtdb_frame_evidence::audit`] says what an accepted page shows and what it does not.

use std::io::Cursor;

use arrow_array::{
    Array, BinaryArray, BooleanArray, Decimal128Array, FixedSizeBinaryArray, FixedSizeListArray, Float32Array,
    Float64Array, Int64Array, ListArray, RecordBatch, StringArray, StructArray, TimestampMicrosecondArray,
    UInt64Array,
};
use rtdb_arrow_ipc::reader::StreamReader;
use arrow_schema::{DataType, Fields};
use {rtdb_frame_evidence::{audit::{AuditScope, CanonicalRowEncoder, CatalogPathProof, IndexedRowAuditProof, LiveRowProof, PageRowProof, QuorumAnchor, ReadAuditEvidence, RecordOpening, ReturnedRowAudit, RowAuditProof, VerifiedAudit, verify_read_audit}, certificate::{Invalid, SealedFrame}, fence_evidence::FenceClaim}, rtdb_history::merkle::{Hash, RangeProof, TreeRoot}};
use rtdb_typed_model::model::{EXPIRES, ID, KEY_PREFIX, Row, UNITS, VALID_FROM, VALID_TO, Value};
use rtdb_value::error::Result;

use crate::{
    v1::tables::{self as proto, answer},
    evidence::certificate::{required, sealed_frame},
    typed::rows::ORIGIN,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod audit_step;

fn take32(bytes: &[u8]) -> Result<[u8; 32]> {
    bytes.try_into().map_err(|_| Invalid::Malformed.anomaly())
}

fn take16(bytes: &[u8]) -> Result<[u8; 16]> {
    bytes.try_into().map_err(|_| Invalid::Malformed.anomaly())
}

fn decode_sealed_frame(wire: &proto::owner_frame::Sealed) -> Result<SealedFrame> {
    sealed_frame(required(&wire.sealed)?, required(&wire.frame)?)
}

fn decode_tree_root(wire: &proto::AuditTreeRoot) -> Result<TreeRoot> {
    let root = take32(&wire.root)?;
    if !audit_step::is_tree(wire.size, rtdb_history::merkle::MAX_LEAVES, root == rtdb_history::merkle::empty_root()) {
        return Err(Invalid::Malformed.anomaly());
    }
    Ok(TreeRoot { root, size: wire.size })
}

fn decode_range_proof(wire: &proto::AuditRangeProof) -> Result<RangeProof> {
    let left = wire.left.iter().map(|b| take32(b)).collect::<Result<Vec<Hash>>>()?;
    let right = wire.right.iter().map(|b| take32(b)).collect::<Result<Vec<Hash>>>()?;
    Ok(RangeProof { first: wire.first, left, right })
}

/// An opening without the place of the commitment ties its record to nothing, so it does not decode.
fn decode_record_opening(wire: &proto::AuditRecordOpening) -> Result<RecordOpening> {
    Ok(RecordOpening {
        record_salt: take32(&wire.record_salt)?,
        record_plaintext: wire.record_plaintext.to_vec(),
        commitment_offset: *required(&wire.commitment_offset)?,
    })
}

fn decode_catalog_path(wire: &proto::CatalogPathProof) -> Result<CatalogPathProof> {
    Ok(CatalogPathProof {
        file_descriptor_bytes: wire.file_descriptor_bytes.to_vec(),
        dir_commitment_offset: wire.dir_commitment_offset,
        leaf_page_bytes: wire.leaf_page_bytes.to_vec(),
        file_in_leaf_offset: wire.file_in_leaf_offset,
        table_page_bytes: wire.table_page_bytes.to_vec(),
        leaf_digest_in_table_offset: wire.leaf_digest_in_table_offset,
        top_page_bytes: wire.top_page_bytes.to_vec(),
        table_digest_in_top_offset: wire.table_digest_in_top_offset,
        top_digest: take32(&wire.top_digest)?,
        root_publish_frame: Box::new(decode_sealed_frame(required(&wire.root_publish_frame)?)?),
        root_publish_opening: decode_record_opening(required(&wire.root_publish_opening)?)?,
    })
}

/// Decodes the proofs and checks none of them. A proof that lacks a part of its binding does not decode.
fn decode_read_audit(wire: &proto::ReadAuditEvidence) -> Result<ReadAuditEvidence> {
    let cut_frame = Box::new(decode_sealed_frame(required(&wire.cut_frame)?)?);
    let quorum_anchor = wire
        .quorum_anchor
        .as_ref()
        .map(|anchor| {
            Ok::<_, rtdb_value::error::Anomaly>(QuorumAnchor {
                claim: FenceClaim {
                    database: take16(&anchor.database_id)?,
                    writer_epoch: anchor.writer_epoch,
                    through: anchor.through,
                    chain: take32(&anchor.chain)?,
                },
                checkpoint_bytes: anchor.checkpoint_bytes.to_vec(),
            })
        })
        .transpose()?;
    let mut row_proofs = Vec::with_capacity(wire.row_proofs.len());
    for entry in &wire.row_proofs {
        let proof = match required(&entry.source)? {
            proto::row_audit_proof::Source::Persisted(p) => RowAuditProof::Persisted(PageRowProof {
                row_index: p.row_index,
                page_salt: take32(&p.page_salt)?,
                row_root: decode_tree_root(required(&p.row_root)?)?,
                row_proof: decode_range_proof(required(&p.row_proof)?)?,
                page_index: p.page_index,
                page_digest: take32(&p.page_digest)?,
                dir_salt: take32(&p.dir_salt)?,
                dir_tree: decode_tree_root(required(&p.dir_tree)?)?,
                dir_proof: decode_range_proof(required(&p.dir_proof)?)?,
                catalog_path: decode_catalog_path(required(&p.catalog_path)?)?,
            }),
            proto::row_audit_proof::Source::Live(l) => RowAuditProof::Live(LiveRowProof {
                row_index: l.row_index,
                row_salt: take32(&l.row_salt)?,
                row_root: decode_tree_root(required(&l.row_root)?)?,
                row_proof: decode_range_proof(required(&l.row_proof)?)?,
                origin_frame: Box::new(decode_sealed_frame(required(&l.origin_frame)?)?),
                record_opening: decode_record_opening(required(&l.record_opening)?)?,
            }),
        };
        row_proofs.push(IndexedRowAuditProof {
            answer_index: entry.answer_index,
            row_ordinal: entry.row_ordinal,
            proof,
        });
    }
    Ok(ReadAuditEvidence { cut_frame, quorum_anchor, row_proofs })
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod value_step {
    use rtdb_typed_model::model::{F32, F64, Value};
    use std::collections::BTreeMap;
    #[cfg(verus_keep_ghost)]
    use vstd::prelude::*;

    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
    pub(super) enum Fixed<'a> {
        Null,
        Bool(bool),
        Int(i64),
        Float(&'a F64),
        Decimal(u8, i128),
        Time(i64),
        Point(&'a F64, &'a F64),
    }

    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
    pub(super) enum Part<'a> {
        Fixed(Fixed<'a>),
        Text(&'a String),
        Binary(&'a Vec<u8>),
        Vector(&'a Vec<F32>),
        List(&'a Vec<Value>),
        Struct(&'a BTreeMap<String, Value>),
    }

    /// The canonical row format shares one byte representation for ids, geometry and binary.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match value {
            Value::Null => Part::Fixed(Fixed::Null),
            Value::Bool(v) => Part::Fixed(Fixed::Bool(*v)),
            Value::Int64(v) => Part::Fixed(Fixed::Int(*v)),
            Value::Float64(v) => Part::Fixed(Fixed::Float(v)),
            Value::Decimal { scale, unscaled } => Part::Fixed(Fixed::Decimal(*scale, *unscaled)),
            Value::Timestamp(v) => Part::Fixed(Fixed::Time(*v)),
            Value::Point { lon, lat } => Part::Fixed(Fixed::Point(lon, lat)),
            Value::Utf8(v) => Part::Text(v),
            Value::Binary(v) => Part::Binary(v),
            Value::Geometry(v) => Part::Binary(v),
            Value::Id(v) => Part::Binary(v),
            Value::Vector(v) => Part::Vector(v),
            Value::List(v) => Part::List(v),
            Value::Struct(v) => Part::Struct(v),
        },
    ))]
    pub(super) fn project(value: &Value) -> Part<'_> {
        Part::Fixed(match value {
            Value::Null => Fixed::Null,
            Value::Bool(v) => Fixed::Bool(*v),
            Value::Int64(v) => Fixed::Int(*v),
            Value::Float64(v) => Fixed::Float(v),
            Value::Decimal { scale, unscaled } => Fixed::Decimal(*scale, *unscaled),
            Value::Timestamp(v) => Fixed::Time(*v),
            Value::Point { lon, lat } => Fixed::Point(lon, lat),
            Value::Utf8(v) => return Part::Text(v),
            Value::Binary(v) | Value::Id(v) | Value::Geometry(v) => return Part::Binary(v),
            Value::Vector(v) => return Part::Vector(v),
            Value::List(v) => return Part::List(v),
            Value::Struct(v) => return Part::Struct(v),
        })
    }
}

fn encode_fixed(encoder: &mut CanonicalRowEncoder, value: value_step::Fixed<'_>) {
    use value_step::Fixed;
    match value {
        Fixed::Null => encoder.write_null(),
        Fixed::Bool(v) => encoder.write_bool(v),
        Fixed::Int(v) => encoder.write_i64(v),
        Fixed::Float(v) => encoder.write_f64(v.0),
        Fixed::Decimal(scale, unscaled) => encoder.write_decimal(scale, unscaled),
        Fixed::Time(v) => encoder.write_timestamp(v),
        Fixed::Point(lon, lat) => encoder.write_point(lon.0, lat.0),
    }
}

fn encode_list<T>(encoder: &mut CanonicalRowEncoder, values: &[T], write: impl Fn(&mut CanonicalRowEncoder, &T)) {
    encoder.begin_list(values.len());
    for v in values {
        write(encoder, v);
    }
}

fn encode_typed_value(encoder: &mut CanonicalRowEncoder, value: &Value) {
    use value_step::Part;
    match value_step::project(value) {
        Part::Fixed(fixed) => encode_fixed(encoder, fixed),
        Part::Text(v) => encoder.write_utf8(v),
        Part::Binary(v) => encoder.write_binary(v),
        Part::Vector(values) => encode_list(encoder, values, |encoder, v| encoder.write_f32(v.0)),
        Part::List(values) => encode_list(encoder, values, encode_typed_value),
        Part::Struct(fields) => {
            let non_null: Vec<_> = fields.iter().filter_map(|(name, value)| {
                audit_step::named_field(audit_step::Scope::Member, name, value, value.is_null())
            }).collect();
            encoder.begin_struct(non_null.len());
            for (name, val) in non_null {
                encoder.write_column_name(name);
                encode_typed_value(encoder, val);
            }
        }
    }
}

/// The canonical bytes of a typed [`Row`] and its `_origin` version, as [`canonical_arrow_row_bytes`] gives them for the row
/// of an answer.
pub fn canonical_row_bytes(row: &Row, origin: u64) -> Vec<u8> {
    let mut encoder = CanonicalRowEncoder::new();
    let units: Vec<&[u8]> = row.units.iter().map(Vec::as_slice).collect();
    encoder.write_header(&row.id, &row.place, &units, row.valid.from, row.valid.to, row.expires, origin);
    let non_null: Vec<_> = row
        .columns
        .iter()
        .filter_map(|(name, value)| {
            let scope = audit_step::Scope::Column(name.as_bytes().first().copied());
            audit_step::named_field(scope, name, value, value.is_null())
        })
        .collect();
    encoder.write_column_count(non_null.len());
    for (name, value) in non_null {
        encoder.write_column_name(name);
        encode_typed_value(&mut encoder, value);
    }
    encoder.finish()
}

/// The array behind a column, as the type that its schema tells.
fn cells<T: 'static>(array: &dyn Array) -> Result<&T> {
    array.as_any().downcast_ref::<T>().ok_or_else(|| Invalid::Malformed.anomaly())
}

/// The column `name` of a batch.
fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    let at = batch.schema_ref().index_of(name).map_err(|_| Invalid::Malformed.anomaly())?;
    cells(batch.column(at).as_ref())
}

/// The time that the column `name` holds at `row`, after whether it holds none.
fn time_cell(batch: &RecordBatch, name: &str, row: usize) -> Result<(bool, i64)> {
    let times = column::<TimestampMicrosecondArray>(batch, name)?;
    Ok((times.is_null(row), times.value(row)))
}

fn encode_arrow_cell(encoder: &mut CanonicalRowEncoder, array: &dyn Array, row: usize) -> Result<()> {
    if array.is_null(row) {
        encoder.write_null();
        return Ok(());
    }
    match array.data_type() {
        DataType::Utf8 | DataType::Binary | DataType::FixedSizeBinary(_) => encode_arrow_bytes(encoder, array, row),
        DataType::FixedSizeList(_, _) => encode_arrow_items(encoder, cells::<FixedSizeListArray>(array)?.value(row).as_ref()),
        DataType::List(_) => encode_arrow_items(encoder, cells::<ListArray>(array)?.value(row).as_ref()),
        DataType::Struct(fields) => encode_arrow_struct(encoder, cells(array)?, fields, row),
        _ => encode_arrow_number(encoder, array, row),
    }
}

fn encode_arrow_number(encoder: &mut CanonicalRowEncoder, array: &dyn Array, row: usize) -> Result<()> {
    match array.data_type() {
        DataType::Boolean => encoder.write_bool(cells::<BooleanArray>(array)?.value(row)),
        DataType::Int64 => encoder.write_i64(cells::<Int64Array>(array)?.value(row)),
        DataType::Float64 => encoder.write_f64(cells::<Float64Array>(array)?.value(row)),
        DataType::Float32 => encoder.write_f32(cells::<Float32Array>(array)?.value(row)),
        DataType::Decimal128(_, scale) => {
            let scale = audit_step::written_scale(*scale).ok_or_else(|| Invalid::Malformed.anomaly())?;
            encoder.write_decimal(scale, cells::<Decimal128Array>(array)?.value(row));
        }
        DataType::Timestamp(_, _) => encoder.write_timestamp(cells::<TimestampMicrosecondArray>(array)?.value(row)),
        _ => return Err(Invalid::Malformed.anomaly()),
    }
    Ok(())
}

fn encode_arrow_bytes(encoder: &mut CanonicalRowEncoder, array: &dyn Array, row: usize) -> Result<()> {
    match array.data_type() {
        DataType::Utf8 => encoder.write_utf8(cells::<StringArray>(array)?.value(row)),
        DataType::Binary => encoder.write_binary(cells::<BinaryArray>(array)?.value(row)),
        DataType::FixedSizeBinary(_) => encoder.write_binary(cells::<FixedSizeBinaryArray>(array)?.value(row)),
        _ => return Err(Invalid::Malformed.anomaly()),
    }
    Ok(())
}

fn encode_arrow_items(encoder: &mut CanonicalRowEncoder, items: &dyn Array) -> Result<()> {
    encoder.begin_list(items.len());
    for at in 0..items.len() {
        encode_arrow_cell(encoder, items, at)?;
    }
    Ok(())
}

fn encode_arrow_struct(encoder: &mut CanonicalRowEncoder, array: &StructArray, fields: &Fields, row: usize) -> Result<()> {
    let mut entries: Vec<(&str, &dyn Array)> = fields
        .iter()
        .enumerate()
        .filter_map(|(idx, field)| {
            let col = array.column(idx).as_ref();
            audit_step::named_field(audit_step::Scope::Member, field.name().as_str(), col, col.is_null(row))
        })
        .collect();
    entries.sort_unstable_by(|left, right| left.0.cmp(right.0));
    encoder.begin_struct(entries.len());
    for (name, col) in entries {
        encoder.write_column_name(name);
        encode_arrow_cell(encoder, col, row)?;
    }
    Ok(())
}

/// The declared columns of a batch that hold a value at `row`, by name.
fn written_columns(batch: &RecordBatch, row: usize) -> Vec<(&str, &dyn Array)> {
    let mut declared: Vec<(&str, &dyn Array)> = batch
        .schema_ref()
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(idx, field)| {
            let (name, col) = (field.name().as_str(), batch.column(idx).as_ref());
            let scope = audit_step::Scope::Column(name.as_bytes().first().copied());
            audit_step::named_field(scope, name, col, col.is_null(row))
        })
        .collect();
    declared.sort_unstable_by(|left, right| left.0.cmp(right.0));
    declared
}

/// Encodes one row of a wire `Rows.arrow_ipc` [`RecordBatch`] into `(origin_version, canonical_row_bytes)`.
pub fn canonical_arrow_row_bytes(batch: &RecordBatch, row: usize) -> Result<(u64, Vec<u8>)> {
    let id = column::<BinaryArray>(batch, ID)?.value(row);
    let place = column::<BinaryArray>(batch, KEY_PREFIX)?.value(row);
    let row_units = column::<ListArray>(batch, UNITS)?.value(row);
    let row_units = cells::<BinaryArray>(row_units.as_ref())?;
    let units: Vec<&[u8]> = (0..row_units.len()).map(|at| row_units.value(at)).collect();
    let (always, from) = time_cell(batch, VALID_FROM, row)?;
    let (endless, to) = time_cell(batch, VALID_TO, row)?;
    let (kept, expires) = time_cell(batch, EXPIRES, row)?;
    let origin = column::<UInt64Array>(batch, ORIGIN)?.value(row);

    let mut encoder = CanonicalRowEncoder::new();
    let (from, to) = (audit_step::begins_at(always, from), audit_step::stated_time(endless, to));
    encoder.write_header(id, place, &units, from, to, audit_step::stated_time(kept, expires), origin);
    let declared = written_columns(batch, row);
    encoder.write_column_count(declared.len());
    for (name, col) in declared {
        encoder.write_column_name(name);
        encode_arrow_cell(&mut encoder, col, row)?;
    }
    Ok((origin, encoder.finish()))
}

fn extract_ipc_rows(ipc: &[u8]) -> Result<Vec<(u64, Vec<u8>)>> {
    let reader = StreamReader::try_new(Cursor::new(ipc), None).map_err(|_| Invalid::Malformed.anomaly())?.with_own_buffers();
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|_| Invalid::Malformed.anomaly())?;
        for row in 0..batch.num_rows() {
            rows.push(canonical_arrow_row_bytes(&batch, row)?);
        }
    }
    Ok(rows)
}

/// The rows of one answer. An answer of another shape, such as a count or a join, has no proof, so a page that holds one is
/// refused.
fn answer_rows(answer: &proto::Answer) -> Result<&[u8]> {
    use answer::{Answer, section_page::Fragment};
    match required(&answer.answer)? {
        Answer::Rows(rows) | Answer::Ranked(rows) => Ok(&rows.arrow_ipc),
        Answer::Nearest(nearest) => Ok(&nearest.arrow_ipc),
        Answer::SectionPage(section) => match required(&section.fragment)? {
            Fragment::Rows(rows) => Ok(&rows.arrow_ipc),
            Fragment::Count(_) | Fragment::Groups(_) => Err(Invalid::Downgrade.anomaly()),
        },
        Answer::Count(_) | Answer::Groups(_) | Answer::Total(_) | Answer::Fused(_) | Answer::Described(_)
        | Answer::Joined(_) => Err(Invalid::Downgrade.anomaly()),
    }
}

/// Checks that every row of an audited page is proved, for the cell and the database of `scope`. A page without proofs,
/// without a row or with an answer that is not rows is refused.
///
/// The proof covers a row's identity, place, units, times, origin version and declared columns. Of the columns that the
/// answer adds, such as a score or the ancestor that wrote a row, it says nothing.
pub fn verify_audited_read_page(page: &proto::ReadPage, scope: AuditScope<'_>) -> Result<VerifiedAudit> {
    let cut = super::certificate::told_cut(required(&page.cut)?)?;
    if cut.database != scope.database {
        return Err(Invalid::Identity.anomaly());
    }
    let wire_audit = page.audit.as_ref().ok_or_else(|| Invalid::Downgrade.anomaly())?;
    let evidence = decode_read_audit(wire_audit)?;

    let mut owned_rows: Vec<(u32, u32, u64, Vec<u8>)> = Vec::new();
    for (answer_idx, answer) in page.answers.iter().enumerate() {
        let answer_index = audit_step::wire_number(answer_idx).ok_or_else(|| Invalid::Malformed.anomaly())?;
        for (ordinal, (origin, canonical)) in extract_ipc_rows(answer_rows(answer)?)?.into_iter().enumerate() {
            let row_ordinal = audit_step::wire_number(ordinal).ok_or_else(|| Invalid::Malformed.anomaly())?;
            owned_rows.push((answer_index, row_ordinal, origin, canonical));
        }
    }

    let returned: Vec<ReturnedRowAudit<'_>> = owned_rows
        .iter()
        .map(|(answer_index, row_ordinal, origin_version, canonical)| ReturnedRowAudit {
            answer_index: *answer_index,
            row_ordinal: *row_ordinal,
            origin_version: *origin_version,
            canonical_bytes: canonical.as_slice(),
        })
        .collect();

    verify_read_audit(&evidence, scope, cut.position, &returned).map_err(Invalid::anomaly)
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use rtdb_typed_model::model::{ColumnDef, ColumnType, F32, F64, TableDef, TableName, ValidTime};

    use super::*;
    use crate::typed::rows::{ReadExtra, ReadExtras, encode};

    #[test]
    fn canonical_lists_keep_null_slots_and_point_order() {
        let value = Value::List(vec![
            Value::Null,
            Value::Point { lon: F64(7.5), lat: F64(-3.0) },
            Value::Vector(vec![F32(1.0), F32(-0.0)]),
        ]);
        let mut actual = CanonicalRowEncoder::new();
        encode_typed_value(&mut actual, &value);
        let mut expected = CanonicalRowEncoder::new();
        expected.begin_list(3);
        expected.write_null();
        expected.write_point(7.5, -3.0);
        expected.begin_list(2);
        expected.write_f32(1.0);
        expected.write_f32(-0.0);
        assert_eq!(actual.finish(), expected.finish());
    }

    fn test_def() -> TableDef {
        let col = |name: &str, ty: ColumnType| ColumnDef { name: name.to_owned(), ty, nullable: true, backfill: None };
        TableDef {
            table: TableName::new("app", "audited").unwrap(),
            columns: vec![
                col("flag", ColumnType::Bool),
                col("n", ColumnType::Int64),
                col("score", ColumnType::Float64),
                col("price", ColumnType::Decimal { precision: 10, scale: 2 }),
                col("name", ColumnType::Utf8),
                col("tag", ColumnType::Id),
                col("vec", ColumnType::Vector { dims: 2 }),
                col("loc", ColumnType::Point),
            ],
            valid_mode: true.into(),
            expires: true,
            indexes: Vec::new(),
            primary_key: vec!["_id".into()], place_by: None,
        }
    }

    fn test_row() -> Row {
        Row {
            id: b"row-1".to_vec(),
            place: b"place-1".to_vec(),
            units: BTreeSet::from([b"unit-a".to_vec(), b"unit-b".to_vec()]),
            valid: ValidTime { from: 100, to: Some(200) },
            expires: Some(999),
            columns: BTreeMap::from([
                ("flag".to_owned(), Value::Bool(true)),
                ("n".to_owned(), Value::Int64(42)),
                ("score".to_owned(), Value::Float64(F64(3.25))),
                ("price".to_owned(), Value::Decimal { scale: 2, unscaled: 1234 }),
                ("name".to_owned(), Value::Utf8("alice".to_owned())),
                ("tag".to_owned(), Value::Id(b"id-9".to_vec())),
                ("vec".to_owned(), Value::Vector(vec![F32(0.5), F32(-0.5)])),
                ("loc".to_owned(), Value::Point { lon: F64(2.35), lat: F64(48.85) }),
            ]),
        }
    }

    #[test]
    fn both_audit_encoders_keep_nested_underscores_and_drop_null_members_in_name_order() {
        use std::sync::Arc;
        use arrow_array::ArrayRef;
        use arrow_schema::Field;

        let column = |name: &str, value: Option<i64>| {
            let field = Arc::new(Field::new(name, DataType::Int64, true));
            let array: ArrayRef = Arc::new(Int64Array::from(vec![value]));
            (field, array)
        };
        let arrow = StructArray::from(vec![column("z", Some(2)), column("missing", None), column("_x", Some(1))]);
        let typed = Value::Struct(BTreeMap::from([
            ("missing".into(), Value::Null), ("_x".into(), Value::Int64(1)), ("z".into(), Value::Int64(2)),
        ]));
        let mut expected = CanonicalRowEncoder::new();
        expected.begin_struct(2);
        expected.write_column_name("_x");
        expected.write_i64(1);
        expected.write_column_name("z");
        expected.write_i64(2);
        let expected = expected.finish();
        let mut from_arrow = CanonicalRowEncoder::new();
        encode_arrow_cell(&mut from_arrow, &arrow, 0).unwrap();
        let mut from_typed = CanonicalRowEncoder::new();
        encode_typed_value(&mut from_typed, &typed);
        assert_eq!(from_arrow.finish(), expected);
        assert_eq!(from_typed.finish(), expected);

        let mut row = test_row();
        let without_system = canonical_row_bytes(&row, 7);
        row.columns.insert("_x".into(), Value::Int64(1));
        row.columns.insert("missing".into(), Value::Null);
        assert_eq!(canonical_row_bytes(&row, 7), without_system);
    }

    #[test]
    fn canonical_arrow_row_bytes_matches_typed_row_bytes_across_all_types() {
        let def = test_def();
        let row = test_row();
        let origin = 7u64;
        let ipc = encode(&def, &[row.clone()], Some(ReadExtras::Rows(&[ReadExtra { origin, ..Default::default() }]))).unwrap();
        let extracted = extract_ipc_rows(&ipc).unwrap();
        assert_eq!(extracted.len(), 1);
        assert_eq!(extracted[0].0, origin);
        assert_eq!(extracted[0].1, canonical_row_bytes(&row, origin));
    }
}
