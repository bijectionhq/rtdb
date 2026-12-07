//! Pure synchronous PostgreSQL row decoder assembled from `rtdb-pg-codec::source_value` and
//! `rtdb-record-decode` primitives (Pass F §1.4, §3.3, M11, M15, D4, I10-19, I10-20, I10-21).
//!
//! - Emits `DecodedRow` directly with NO Arrow intermediate.
//! - Refuses unmapped PostgreSQL types unless listed in `DecodeEnvironment::text_types`.
//! - Refuses tuple/relation width mismatch as `DecodeError::Protocol` (never truncated).

use rtdb_pg_codec::{
    Format,
    source_value::{PgTypeInfo, admit_source_type, decode_source_value},
};
use rtdb_record_decode::{DecodeContext, DecodeError, DecodedRow, Decoder, RawRecord};
use rtdb_source_state::RtdbCheck;
use rtdb_value::{ordered::StructFields, value::Value};
use serde::{Deserialize, Serialize};

/// One PostgreSQL column description with schema-qualified type info (never raw OID-16384 transit).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgColumnDef {
    pub name: String,
    pub oid: u32,
    pub type_schema: String,
    pub type_name: String,
    pub format: PgCellFormat,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PgCellFormat {
    Text,
    Binary,
}

impl From<PgCellFormat> for Format {
    fn from(value: PgCellFormat) -> Self {
        match value {
            PgCellFormat::Text => Format::Text,
            PgCellFormat::Binary => Format::Binary,
        }
    }
}

/// Relation schema admitted from pgoutput `Relation`/`Type` messages or catalog queries.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgRelation {
    pub schema: String,
    pub table: String,
    pub columns: Vec<PgColumnDef>,
}

/// Raw cell tuple serialized by `PgUpstreamReader` into `RawRecord::value` so all I/O stays in
/// the reader and all decoding stays pure and synchronous inside [`PgRowDecoder`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgTuplePayload {
    pub relation: PgRelation,
    /// `None` for SQL NULL; `Some(bytes)` for non-null cell payload.
    pub cells: Vec<Option<Vec<u8>>>,
}

/// Pure synchronous Postgres row decoder (holds NO I/O handle and NO clock).
#[derive(Clone, Debug)]
pub struct PgRowDecoder {
    context: DecodeContext,
}

impl PgRowDecoder {
    pub fn new(context: DecodeContext) -> Self {
        Self { context }
    }

    pub fn decode_tuple(&self, tuple: &PgTuplePayload) -> Result<StructFields<Value>, DecodeError> {
        // I10-19: tuple/relation width mismatch is a Protocol fault, NEVER truncated.
        if tuple.cells.len() != tuple.relation.columns.len() {
            return Err(DecodeError::protocol(
                RtdbCheck::TupleRelationWidthMismatch,
                format!(
                    "Postgres tuple has {} cells for relation {}.{} with {} columns",
                    tuple.cells.len(),
                    tuple.relation.schema,
                    tuple.relation.table,
                    tuple.relation.columns.len()
                ),
            ));
        }

        let mut fields = StructFields::default();
        for (col, cell) in tuple.relation.columns.iter().zip(&tuple.cells) {
            let ty_info = PgTypeInfo {
                oid: col.oid,
                schema: col.type_schema.clone(),
                name: col.type_name.clone(),
            };
            // M15: unmapped type is refused at relation/column admission unless in text_types.
            let admitted_type = admit_source_type(&ty_info, &self.context)
                .map_err(|r| r.with_field(col.name.clone()))?;
            let value = match cell {
                None => Value::Null,
                Some(bytes) => decode_source_value(admitted_type, col.format.into(), bytes)
                    .map_err(|r| r.with_field(col.name.clone()))?,
            };
            fields.insert(col.name.clone(), value);
        }
        Ok(fields)
    }
}

impl Decoder for PgRowDecoder {
    fn decode(&self, record: &RawRecord) -> Result<DecodedRow, DecodeError> {
        let Some(bytes) = &record.value else {
            return Err(DecodeError::protocol(
                RtdbCheck::InvalidWireFrame,
                "Postgres RawRecord is missing tuple payload",
            ));
        };
        let tuple: PgTuplePayload = serde_json::from_slice(bytes).map_err(|e| {
            DecodeError::protocol(
                RtdbCheck::InvalidWireFrame,
                format!("Malformed Postgres tuple payload: {e}"),
            )
        })?;
        let fields = self
            .decode_tuple(&tuple)
            .map_err(|e| e.with_position(record.position.clone()))?;
        Ok(DecodedRow {
            position: record.position.clone(),
            origin: record.origin.clone(),
            timestamp: record.timestamp,
            key: None,
            fields,
            is_delete: record.is_delete,
        })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_source_state::{DecodeEnvironment, RefusalCode};

    use super::*;

    #[test]
    fn width_mismatch_is_protocol_fault_and_unmapped_type_is_refused() {
        let ctx = DecodeContext::from_environment(&DecodeEnvironment::default()).unwrap();
        let decoder = PgRowDecoder::new(ctx);
        let rel = PgRelation {
            schema: "public".into(),
            table: "items".into(),
            columns: vec![
                PgColumnDef {
                    name: "id".into(),
                    oid: 20,
                    type_schema: "pg_catalog".into(),
                    type_name: "int8".into(),
                    format: PgCellFormat::Text,
                },
                PgColumnDef {
                    name: "name".into(),
                    oid: 25,
                    type_schema: "pg_catalog".into(),
                    type_name: "text".into(),
                    format: PgCellFormat::Text,
                },
            ],
        };
        let mismatch = PgTuplePayload {
            relation: rel.clone(),
            cells: vec![Some(b"1".to_vec())],
        };
        assert!(matches!(
            decoder.decode_tuple(&mismatch),
            Err(DecodeError::Protocol { check: RtdbCheck::TupleRelationWidthMismatch, .. })
        ));

        let unmapped = PgTuplePayload {
            relation: PgRelation {
                schema: "public".into(),
                table: "items".into(),
                columns: vec![PgColumnDef {
                    name: "tag".into(),
                    oid: 16384,
                    type_schema: "public".into(),
                    type_name: "citext".into(),
                    format: PgCellFormat::Text,
                }],
            },
            cells: vec![Some(b"hello".to_vec())],
        };
        let Err(DecodeError::Refusal(r)) = decoder.decode_tuple(&unmapped) else {
            panic!("expected Refusal");
        };
        assert_eq!(r.code, RefusalCode::UnmappedType);
        assert_eq!(r.field_path, vec!["tag"]);
        assert_eq!(r.upstream_type.as_deref(), Some("public.citext"));
    }
}
