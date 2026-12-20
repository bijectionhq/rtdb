//! Wire encoding, canonical row hashing, and keyless offline verification for opt-in read audit proofs.

use std::io::Cursor;

use arrow_array::{
    Array, BinaryArray, BooleanArray, Decimal128Array, FixedSizeBinaryArray, FixedSizeListArray, Float32Array,
    Float64Array, Int64Array, ListArray, RecordBatch, StringArray, StructArray, TimestampMicrosecondArray,
    UInt64Array,
};
use arrow_ipc::reader::StreamReader;
use arrow_schema::DataType;
use bytes::Bytes;
use rtdb_history::{
    audit::{
        CanonicalRowEncoder, CatalogPathProof, IndexedRowAuditProof, LiveRowProof, PageRowProof, QuorumAnchor,
        ReadAuditEvidence, RecordOpening, ReturnedRowAudit, RowAuditProof, VerifiedAudit, verify_read_audit,
    },
    certificate::{IdentityVerifier, Invalid, SealedFrame},
    fence_evidence::FenceClaim,
    merkle::{Hash, RangeProof, TreeRoot},
};
use rtdb_typed::model::{EXPIRES, ID, PLACE, Row, UNITS, VALID_FROM, VALID_TO, Value};
use rtdb_value::error::Result;

use crate::{
    data::v1::{self as proto, answer},
    evidence::certificate::{required, sealed_frame},
    typed::rows::ORIGIN,
};

fn take32(bytes: &[u8]) -> Result<[u8; 32]> {
    bytes.try_into().map_err(|_| Invalid::Malformed.anomaly())
}

fn take16(bytes: &[u8]) -> Result<[u8; 16]> {
    bytes.try_into().map_err(|_| Invalid::Malformed.anomaly())
}

fn encode_sealed_frame(frame: &SealedFrame) -> Result<proto::owner_frame::Sealed> {
    let mut seal_bytes = Vec::new();
    frame.seal.put(&mut seal_bytes);
    let header_bytes = frame.opening.header.encode().map_err(|_| Invalid::Malformed.anomaly())?;
    Ok(proto::owner_frame::Sealed {
        sealed: Some(proto::SealEvidence {
            segment_id: Bytes::copy_from_slice(&frame.genesis.id().0.to_be_bytes()),
            genesis: Bytes::from(frame.genesis.bytes()),
            seal: Bytes::from(seal_bytes),
            kind: proto::SealKind::Exact.into(),
        }),
        frame: Some(proto::FrameEvidence {
            header: Bytes::from(header_bytes),
            record_leaf: Bytes::copy_from_slice(&frame.opening.record_leaf),
            batch_index: frame.path.index,
            siblings: frame.path.siblings.iter().map(|s| Bytes::copy_from_slice(s)).collect(),
        }),
    })
}

fn decode_sealed_frame(wire: &proto::owner_frame::Sealed) -> Result<SealedFrame> {
    sealed_frame(required(&wire.sealed)?, required(&wire.frame)?)
}

fn encode_tree_root(tree: &TreeRoot) -> proto::AuditTreeRoot {
    proto::AuditTreeRoot {
        root: Bytes::copy_from_slice(&tree.root),
        size: tree.size,
    }
}

fn decode_tree_root(wire: &proto::AuditTreeRoot) -> Result<TreeRoot> {
    let root = take32(&wire.root)?;
    if wire.size > rtdb_history::merkle::MAX_LEAVES
        || (wire.size == 0 && root != rtdb_history::merkle::empty_root())
    {
        return Err(Invalid::Malformed.anomaly());
    }
    Ok(TreeRoot { root, size: wire.size })
}

fn encode_range_proof(proof: &RangeProof) -> proto::AuditRangeProof {
    proto::AuditRangeProof {
        first: proof.first,
        left: proof.left.iter().map(|h| Bytes::copy_from_slice(h)).collect(),
        right: proof.right.iter().map(|h| Bytes::copy_from_slice(h)).collect(),
    }
}

fn decode_range_proof(wire: &proto::AuditRangeProof) -> Result<RangeProof> {
    let left = wire.left.iter().map(|b| take32(b)).collect::<Result<Vec<Hash>>>()?;
    let right = wire.right.iter().map(|b| take32(b)).collect::<Result<Vec<Hash>>>()?;
    Ok(RangeProof { first: wire.first, left, right })
}

fn encode_record_opening(opening: &RecordOpening) -> proto::AuditRecordOpening {
    proto::AuditRecordOpening {
        record_salt: Bytes::copy_from_slice(&opening.record_salt),
        record_plaintext: Bytes::copy_from_slice(&opening.record_plaintext),
        commitment_offset: opening.commitment_offset,
    }
}

fn decode_record_opening(wire: &proto::AuditRecordOpening) -> Result<RecordOpening> {
    Ok(RecordOpening {
        record_salt: take32(&wire.record_salt)?,
        record_plaintext: wire.record_plaintext.to_vec(),
        commitment_offset: wire.commitment_offset,
    })
}

fn encode_catalog_path(path: &CatalogPathProof) -> Result<proto::CatalogPathProof> {
    Ok(proto::CatalogPathProof {
        file_descriptor_bytes: Bytes::copy_from_slice(&path.file_descriptor_bytes),
        dir_commitment_offset: path.dir_commitment_offset,
        leaf_page_bytes: Bytes::copy_from_slice(&path.leaf_page_bytes),
        file_in_leaf_offset: path.file_in_leaf_offset,
        table_page_bytes: Bytes::copy_from_slice(&path.table_page_bytes),
        leaf_digest_in_table_offset: path.leaf_digest_in_table_offset,
        top_page_bytes: Bytes::copy_from_slice(&path.top_page_bytes),
        table_digest_in_top_offset: path.table_digest_in_top_offset,
        top_digest: Bytes::copy_from_slice(&path.top_digest),
        root_publish_frame: path.root_publish_frame.as_deref().map(encode_sealed_frame).transpose()?,
        root_publish_opening: path.root_publish_opening.as_ref().map(encode_record_opening),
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
        root_publish_frame: wire
            .root_publish_frame
            .as_ref()
            .map(decode_sealed_frame)
            .transpose()?
            .map(Box::new),
        root_publish_opening: wire
            .root_publish_opening
            .as_ref()
            .map(decode_record_opening)
            .transpose()?,
    })
}

/// Encodes [`ReadAuditEvidence`] onto the `rtdb.data.v1` wire.
pub fn encode_read_audit(evidence: &ReadAuditEvidence) -> Result<proto::ReadAuditEvidence> {
    let cut_frame = evidence.cut_frame.as_deref().map(encode_sealed_frame).transpose()?;
    let quorum_anchor = evidence.quorum_anchor.as_ref().map(|anchor| proto::QuorumAnchor {
        database_id: Bytes::copy_from_slice(&anchor.claim.database),
        writer_epoch: anchor.writer_epoch,
        through: anchor.claim.through,
        chain: Bytes::copy_from_slice(&anchor.claim.chain),
        checkpoint_bytes: Bytes::copy_from_slice(&anchor.checkpoint_bytes),
    });
    let mut row_proofs = Vec::with_capacity(evidence.row_proofs.len());
    for indexed in &evidence.row_proofs {
        let source = match &indexed.proof {
            RowAuditProof::Persisted(p) => proto::row_audit_proof::Source::Persisted(proto::PageRowProof {
                row_index: p.row_index,
                page_salt: Bytes::copy_from_slice(&p.page_salt),
                row_root: Some(encode_tree_root(&p.row_root)),
                row_proof: Some(encode_range_proof(&p.row_proof)),
                page_index: p.page_index,
                page_digest: Bytes::copy_from_slice(&p.page_digest),
                dir_salt: Bytes::copy_from_slice(&p.dir_salt),
                dir_tree: Some(encode_tree_root(&p.dir_tree)),
                dir_proof: Some(encode_range_proof(&p.dir_proof)),
                catalog_path: Some(encode_catalog_path(&p.catalog_path)?),
            }),
            RowAuditProof::Live(l) => proto::row_audit_proof::Source::Live(proto::LiveRowProof {
                row_index: l.row_index,
                row_salt: Bytes::copy_from_slice(&l.row_salt),
                row_root: Some(encode_tree_root(&l.row_root)),
                row_proof: Some(encode_range_proof(&l.row_proof)),
                origin_frame: Some(encode_sealed_frame(&l.origin_frame)?),
                record_opening: l.record_opening.as_ref().map(encode_record_opening),
            }),
        };
        row_proofs.push(proto::RowAuditProof {
            answer_index: indexed.answer_index,
            row_ordinal: indexed.row_ordinal,
            source: Some(source),
        });
    }
    Ok(proto::ReadAuditEvidence { cut_frame, quorum_anchor, row_proofs })
}

/// Decodes wire [`proto::ReadAuditEvidence`] into [`ReadAuditEvidence`] (without verifying it).
pub fn decode_read_audit(wire: &proto::ReadAuditEvidence) -> Result<ReadAuditEvidence> {
    let cut_frame = wire
        .cut_frame
        .as_ref()
        .map(decode_sealed_frame)
        .transpose()?
        .map(Box::new);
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
                writer_epoch: anchor.writer_epoch,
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
                record_opening: l
                    .record_opening
                    .as_ref()
                    .map(decode_record_opening)
                    .transpose()?,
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

fn encode_typed_value(encoder: &mut CanonicalRowEncoder, value: &Value) {
    match value {
        Value::Null => encoder.write_null(),
        Value::Bool(v) => encoder.write_bool(*v),
        Value::Int64(v) => encoder.write_i64(*v),
        Value::Float64(v) => encoder.write_f64(v.0),
        Value::Decimal { scale, unscaled } => encoder.write_decimal(*scale, *unscaled),
        Value::Utf8(v) => encoder.write_utf8(v),
        Value::Binary(v) | Value::Id(v) | Value::Geometry(v) => encoder.write_binary(v),
        Value::Timestamp(v) => encoder.write_timestamp(*v),
        Value::Vector(values) => {
            encoder.begin_list(values.len());
            for v in values {
                encoder.write_f32(v.0);
            }
        }
        Value::Point { lon, lat } => encoder.write_point(lon.0, lat.0),
        Value::List(values) => {
            encoder.begin_list(values.len());
            for v in values {
                encode_typed_value(encoder, v);
            }
        }
        Value::Struct(fields) => {
            let non_null: Vec<(&String, &Value)> = fields.iter().filter(|(_, v)| !v.is_null()).collect();
            encoder.begin_struct(non_null.len());
            for (name, val) in non_null {
                encoder.write_column_name(name);
                encode_typed_value(encoder, val);
            }
        }
    }
}

/// Encodes a typed [`Row`] and its `_origin` version into the canonical audit byte representation,
/// byte-for-byte identical to `rtdb_format::page_directory::canonical_stored_event_bytes`.
pub fn canonical_row_bytes(row: &Row, origin: u64) -> Vec<u8> {
    let mut encoder = CanonicalRowEncoder::new();
    let units: Vec<&[u8]> = row.units.iter().map(Vec::as_slice).collect();
    encoder.write_header(&row.id, &row.place, &units, row.valid.from, row.valid.to, row.expires, origin);
    let non_null: Vec<(&String, &Value)> = row
        .columns
        .iter()
        .filter(|(name, value)| !name.starts_with('_') && !value.is_null())
        .collect();
    encoder.write_column_count(non_null.len());
    for (name, value) in non_null {
        encoder.write_column_name(name);
        encode_typed_value(&mut encoder, value);
    }
    encoder.finish()
}

fn encode_arrow_cell(encoder: &mut CanonicalRowEncoder, array: &dyn Array, row: usize) -> Result<()> {
    if array.is_null(row) {
        encoder.write_null();
        return Ok(());
    }
    match array.data_type() {
        DataType::Boolean => {
            let arr = array.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| Invalid::Malformed.anomaly())?;
            encoder.write_bool(arr.value(row));
        }
        DataType::Int64 => {
            let arr = array.as_any().downcast_ref::<Int64Array>().ok_or_else(|| Invalid::Malformed.anomaly())?;
            encoder.write_i64(arr.value(row));
        }
        DataType::Float64 => {
            let arr = array.as_any().downcast_ref::<Float64Array>().ok_or_else(|| Invalid::Malformed.anomaly())?;
            encoder.write_f64(arr.value(row));
        }
        DataType::Float32 => {
            let arr = array.as_any().downcast_ref::<Float32Array>().ok_or_else(|| Invalid::Malformed.anomaly())?;
            encoder.write_f32(arr.value(row));
        }
        DataType::Decimal128(_, scale) => {
            let arr = array.as_any().downcast_ref::<Decimal128Array>().ok_or_else(|| Invalid::Malformed.anomaly())?;
            let scale = u8::try_from(*scale).map_err(|_| Invalid::Malformed.anomaly())?;
            encoder.write_decimal(scale, arr.value(row));
        }
        DataType::Utf8 => {
            let arr = array.as_any().downcast_ref::<StringArray>().ok_or_else(|| Invalid::Malformed.anomaly())?;
            encoder.write_utf8(arr.value(row));
        }
        DataType::Binary => {
            let arr = array.as_any().downcast_ref::<BinaryArray>().ok_or_else(|| Invalid::Malformed.anomaly())?;
            encoder.write_binary(arr.value(row));
        }
        DataType::FixedSizeBinary(_) => {
            let arr = array.as_any().downcast_ref::<FixedSizeBinaryArray>().ok_or_else(|| Invalid::Malformed.anomaly())?;
            encoder.write_binary(arr.value(row));
        }
        DataType::Timestamp(_, _) => {
            let arr = array.as_any().downcast_ref::<TimestampMicrosecondArray>().ok_or_else(|| Invalid::Malformed.anomaly())?;
            encoder.write_timestamp(arr.value(row));
        }
        DataType::FixedSizeList(_, _) => {
            let arr = array.as_any().downcast_ref::<FixedSizeListArray>().ok_or_else(|| Invalid::Malformed.anomaly())?;
            let slice = arr.value(row);
            encoder.begin_list(slice.len());
            for idx in 0..slice.len() {
                encode_arrow_cell(encoder, slice.as_ref(), idx)?;
            }
        }
        DataType::List(_) => {
            let arr = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| Invalid::Malformed.anomaly())?;
            let slice = arr.value(row);
            encoder.begin_list(slice.len());
            for idx in 0..slice.len() {
                encode_arrow_cell(encoder, slice.as_ref(), idx)?;
            }
        }
        DataType::Struct(fields) => {
            let arr = array.as_any().downcast_ref::<StructArray>().ok_or_else(|| Invalid::Malformed.anomaly())?;
            let mut entries: Vec<(&str, &dyn Array)> = fields
                .iter()
                .enumerate()
                .filter_map(|(idx, field)| {
                    let col = arr.column(idx).as_ref();
                    (!col.is_null(row)).then_some((field.name().as_str(), col))
                })
                .collect();
            entries.sort_unstable_by(|left, right| left.0.cmp(right.0));
            encoder.begin_struct(entries.len());
            for (name, col) in entries {
                encoder.write_column_name(name);
                encode_arrow_cell(encoder, col, row)?;
            }
        }
        _ => return Err(Invalid::Malformed.anomaly()),
    }
    Ok(())
}

/// Encodes one row of a wire `Rows.arrow_ipc` [`RecordBatch`] into `(origin_version, canonical_row_bytes)`.
pub fn canonical_arrow_row_bytes(batch: &RecordBatch, row: usize) -> Result<(u64, Vec<u8>)> {
    let schema = batch.schema();
    let id = batch
        .column(schema.index_of(ID).map_err(|_| Invalid::Malformed.anomaly())?)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| Invalid::Malformed.anomaly())?
        .value(row);
    let place = batch
        .column(schema.index_of(PLACE).map_err(|_| Invalid::Malformed.anomaly())?)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| Invalid::Malformed.anomaly())?
        .value(row);
    let units_list = batch
        .column(schema.index_of(UNITS).map_err(|_| Invalid::Malformed.anomaly())?)
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| Invalid::Malformed.anomaly())?;
    let units_arr = units_list.value(row);
    let units_bin = units_arr
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| Invalid::Malformed.anomaly())?;
    let units: Vec<&[u8]> = (0..units_bin.len()).map(|i| units_bin.value(i)).collect();
    let valid_from_arr = batch
        .column(schema.index_of(VALID_FROM).map_err(|_| Invalid::Malformed.anomaly())?)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or_else(|| Invalid::Malformed.anomaly())?;
    let valid_from = if valid_from_arr.is_null(row) { i64::MIN } else { valid_from_arr.value(row) };
    let valid_to_arr = batch
        .column(schema.index_of(VALID_TO).map_err(|_| Invalid::Malformed.anomaly())?)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or_else(|| Invalid::Malformed.anomaly())?;
    let valid_to = (!valid_to_arr.is_null(row)).then(|| valid_to_arr.value(row));
    let expires_arr = batch
        .column(schema.index_of(EXPIRES).map_err(|_| Invalid::Malformed.anomaly())?)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or_else(|| Invalid::Malformed.anomaly())?;
    let expires = (!expires_arr.is_null(row)).then(|| expires_arr.value(row));
    let origin = batch
        .column(schema.index_of(ORIGIN).map_err(|_| Invalid::Malformed.anomaly())?)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(|| Invalid::Malformed.anomaly())?
        .value(row);

    let mut encoder = CanonicalRowEncoder::new();
    encoder.write_header(id, place, &units, valid_from, valid_to, expires, origin);

    let mut declared: Vec<(&str, &dyn Array)> = schema
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(idx, field)| {
            let name = field.name().as_str();
            if name.starts_with('_') {
                return None;
            }
            let col = batch.column(idx).as_ref();
            (!col.is_null(row)).then_some((name, col))
        })
        .collect();
    declared.sort_unstable_by(|left, right| left.0.cmp(right.0));
    encoder.write_column_count(declared.len());
    for (name, col) in declared {
        encoder.write_column_name(name);
        encode_arrow_cell(&mut encoder, col, row)?;
    }
    Ok((origin, encoder.finish()))
}

fn extract_ipc_rows(ipc: &[u8]) -> Result<Vec<(u64, Vec<u8>)>> {
    let reader = StreamReader::try_new(Cursor::new(ipc), None).map_err(|_| Invalid::Malformed.anomaly())?;
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|_| Invalid::Malformed.anomaly())?;
        for row in 0..batch.num_rows() {
            rows.push(canonical_arrow_row_bytes(&batch, row)?);
        }
    }
    Ok(rows)
}

/// Keyless client-side offline verifier for an audited [`proto::ReadPage`].
///
/// Decodes every returned row directly from `page.answers[*].arrow_ipc`, computes its canonical row bytes,
/// and verifies every row proof, catalog path, writer `SealedFrame`, and optional keeper quorum anchor
/// with zero storage keys and zero network access.
pub fn verify_audited_read_page(
    page: &proto::ReadPage,
    database: [u8; 16],
    keepers: Option<&dyn IdentityVerifier>,
) -> Result<VerifiedAudit> {
    let cut = required(&page.cut)?;
    if cut.database_id.as_ref() != database {
        return Err(Invalid::Identity.anomaly());
    }
    let wire_audit = page.audit.as_ref().ok_or_else(|| Invalid::Downgrade.anomaly())?;
    let evidence = decode_read_audit(wire_audit)?;

    let mut owned_rows: Vec<(u32, u32, u64, Vec<u8>)> = Vec::new();
    for (answer_idx, answer) in page.answers.iter().enumerate() {
        let answer_index = u32::try_from(answer_idx).map_err(|_| Invalid::Malformed.anomaly())?;
        let ipc = match answer.answer.as_ref() {
            Some(answer::Answer::Rows(rows)) | Some(answer::Answer::Ranked(rows)) => Some(rows.arrow_ipc.as_ref()),
            Some(answer::Answer::Nearest(nearest)) => Some(nearest.arrow_ipc.as_ref()),
            Some(answer::Answer::SectionPage(section)) => match section.fragment.as_ref() {
                Some(answer::section_page::Fragment::Rows(rows)) => Some(rows.arrow_ipc.as_ref()),
                _ => None,
            },
            _ => None,
        };
        if let Some(ipc) = ipc {
            for (ordinal, (origin, canonical)) in extract_ipc_rows(ipc)?.into_iter().enumerate() {
                let row_ordinal = u32::try_from(ordinal).map_err(|_| Invalid::Malformed.anomaly())?;
                owned_rows.push((answer_index, row_ordinal, origin, canonical));
            }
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

    verify_read_audit(&evidence, database, cut.position, &returned, keepers).map_err(Invalid::anomaly)
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use rtdb_history::audit::{audit_dir_commitment, audit_page_leaf, audit_row_leaf};
    use rtdb_typed::model::{ColumnDef, ColumnType, F32, F64, TableDef, TableName, ValidTime};

    use super::*;
    use crate::typed::rows::{ReadExtra, ReadExtras, encode};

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
            instant_series: false,
            valid_time: true,
            expires: true,
            indexes: Vec::new(),
            place_by: None,
            domain: None,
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

    #[test]
    fn verify_audited_read_page_passes_persisted_and_rejects_tamper() {
        let db = [0x99u8; 16];
        let def = test_def();
        let row_persisted = test_row();

        let ipc = encode(
            &def,
            &[row_persisted.clone()],
            Some(ReadExtras::Rows(&[ReadExtra { origin: 2, ..Default::default() }])),
        )
        .unwrap();

        let p_bytes = canonical_row_bytes(&row_persisted, 2);

        let page_salt = [0x11; 32];
        let p_leaf = audit_row_leaf(&page_salt, 0, &p_bytes);
        let p_row_root = TreeRoot::of(&[p_leaf]);
        let p_row_proof = RangeProof::prove(&[p_leaf], 0, 1).unwrap();
        let page_digest = [0x22; 32];
        let dir_salt = [0x33; 32];
        let page_leaf = audit_page_leaf(0, &page_digest, &page_salt, &p_row_root);
        let dir_tree = TreeRoot::of(&[page_leaf]);
        let dir_proof = RangeProof::prove(&[page_leaf], 0, 1).unwrap();
        let dir_commitment = audit_dir_commitment(&dir_salt, &dir_tree);

        let mut file_descriptor_bytes = vec![0x08, 0x01];
        let dir_commitment_offset = file_descriptor_bytes.len() as u32;
        file_descriptor_bytes.extend_from_slice(&rtdb_history::audit::PUBLICATION_DIR_COMMITMENT_PREFIX);
        file_descriptor_bytes.extend_from_slice(&dir_commitment);
        let leaf_page_bytes = file_descriptor_bytes.clone();
        let leaf_digest = rtdb_history::audit::catalog_page_digest(&leaf_page_bytes);
        let table_page_bytes = leaf_digest.to_vec();
        let table_digest = rtdb_history::audit::catalog_page_digest(&table_page_bytes);
        let top_page_bytes = table_digest.to_vec();
        let top_digest = rtdb_history::audit::catalog_page_digest(&top_page_bytes);

        let audit = ReadAuditEvidence {
            cut_frame: None,
            quorum_anchor: None,
            row_proofs: vec![IndexedRowAuditProof {
                answer_index: 0,
                row_ordinal: 0,
                proof: RowAuditProof::Persisted(PageRowProof {
                    row_index: 0,
                    page_salt,
                    row_root: p_row_root,
                    row_proof: p_row_proof,
                    page_index: 0,
                    page_digest,
                    dir_salt,
                    dir_tree,
                    dir_proof,
                    catalog_path: CatalogPathProof {
                        file_descriptor_bytes,
                        dir_commitment_offset,
                        leaf_page_bytes,
                        file_in_leaf_offset: 0,
                        table_page_bytes,
                        leaf_digest_in_table_offset: 0,
                        top_page_bytes,
                        table_digest_in_top_offset: 0,
                        top_digest,
                        root_publish_frame: None,
                        root_publish_opening: None,
                    },
                }),
            }],
        };

        let page = proto::ReadPage {
            cut: Some(proto::Cut {
                database_id: Bytes::copy_from_slice(&db),
                position: 0,
                time_micros: Some(1_700_000_000_000_000),
            }),
            answers: vec![proto::Answer {
                answer: Some(answer::Answer::Rows(answer::Rows {
                    arrow_ipc: ipc,
                    ..Default::default()
                })),
                ..Default::default()
            }],
            complete: true,
            audit: Some(encode_read_audit(&audit).unwrap()),
            ..Default::default()
        };

        let verified = verify_audited_read_page(&page, db, None).unwrap();
        assert_eq!(verified.verified_rows, 1);
        assert_eq!(verified.persisted_rows, 1);
        assert_eq!(verified.live_rows, 0);

        // Tamper with a returned row value in arrow_ipc -> verification MUST fail.
        let mut tampered_row = row_persisted.clone();
        tampered_row.columns.insert("n".to_owned(), Value::Int64(43));
        let tampered_ipc = encode(
            &def,
            &[tampered_row],
            Some(ReadExtras::Rows(&[ReadExtra { origin: 2, ..Default::default() }])),
        )
        .unwrap();
        let mut tampered_page = page.clone();
        tampered_page.answers[0].answer = Some(answer::Answer::Rows(answer::Rows {
            arrow_ipc: tampered_ipc,
            ..Default::default()
        }));
        assert!(verify_audited_read_page(&tampered_page, db, None).is_err());

        // Tamper with catalog page -> verification MUST fail.
        let mut tampered_catalog = page.clone();
        if let Some(proto::row_audit_proof::Source::Persisted(p)) =
            tampered_catalog.audit.as_mut().unwrap().row_proofs[0].source.as_mut()
        {
            let mut top = p.catalog_path.as_ref().unwrap().top_page_bytes.to_vec();
            top[0] ^= 1;
            p.catalog_path.as_mut().unwrap().top_page_bytes = top.into();
        }
        assert!(verify_audited_read_page(&tampered_catalog, db, None).is_err());

        // Missing audit field fails with Downgrade.
        let mut no_audit = page;
        no_audit.audit = None;
        assert!(verify_audited_read_page(&no_audit, db, None).is_err());
    }
}
