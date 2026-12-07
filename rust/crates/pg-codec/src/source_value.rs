//! Pure PostgreSQL source value admission built over `rtdb-record-decode` primitives
//! (Pass F §1.4, §3.3, M15, D4, I10-20).
//!
//! Unmapped PostgreSQL types are refused at relation admission unless their schema-qualified name
//! (`schema.type`) appears in the binding's folded `DecodeEnvironment::text_types`. OID-16384
//! transit is never admitted here.

use rtdb_record_decode::{
    DecodeContext, Refusal,
    admit::{admit_decimal_str, admit_utf8, admit_uuid_str},
};
use rtdb_source_state::RefusalCode;
use rtdb_value::{pg::PgType, value::Value};

use crate::Format;

/// Schema-qualified PostgreSQL column type identity from the catalog or pgoutput `Type` message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgTypeInfo {
    pub oid: u32,
    pub schema: String,
    pub name: String,
}

impl PgTypeInfo {
    pub fn qualified_name(&self) -> String {
        format!("{}.{}", self.schema, self.name)
    }
}

/// Admitted PostgreSQL source column decoder classification (M15).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PgSourceType {
    Bool,
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Numeric,
    Text,
    Bytea,
    Uuid,
    Date,
    Time,
    Timestamp,
    Timestamptz,
    Interval,
    Json,
    Jsonb,
    TsTzRange,
    Int4Array,
    Int8Array,
    TextArray,
    Float4Array,
    Float8Array,
    /// Unmapped upstream type explicitly opted into text decoding via `DecodeEnvironment::text_types`.
    TextOptIn,
}

impl PgSourceType {
    pub fn builtin_oid(self) -> Option<u32> {
        Some(match self {
            Self::Bool => 16,
            Self::Bytea => 17,
            Self::Int8 => 20,
            Self::Int2 => 21,
            Self::Int4 => 23,
            Self::Text | Self::TextOptIn => 25,
            Self::Json => 114,
            Self::Float4 => 700,
            Self::Float8 => 701,
            Self::Int4Array => 1007,
            Self::TextArray => 1009,
            Self::Int8Array => 1016,
            Self::Float4Array => 1021,
            Self::Float8Array => 1022,
            Self::Date => 1082,
            Self::Time => 1083,
            Self::Timestamp => 1114,
            Self::Timestamptz => 1184,
            Self::Interval => 1186,
            Self::Numeric => 1700,
            Self::Uuid => 2950,
            Self::Jsonb => 3802,
            Self::TsTzRange => 3910,
        })
    }
}

/// Admits a PostgreSQL column type at relation admission time (M15, I10-20).
/// Refuses unmapped types unless their schema-qualified name appears in `ctx.is_text_type`.
/// Never accepts OID 16384 as transit.
pub fn admit_source_type(
    ty: &PgTypeInfo,
    ctx: &DecodeContext,
) -> Result<PgSourceType, Refusal> {
    if ty.schema == "pg_catalog" {
        let builtin = match ty.name.as_str() {
            "bool" => Some(PgSourceType::Bool),
            "int2" => Some(PgSourceType::Int2),
            "int4" => Some(PgSourceType::Int4),
            "int8" => Some(PgSourceType::Int8),
            "float4" => Some(PgSourceType::Float4),
            "float8" => Some(PgSourceType::Float8),
            "numeric" => Some(PgSourceType::Numeric),
            "text" | "varchar" | "bpchar" | "name" | "char" => Some(PgSourceType::Text),
            "bytea" => Some(PgSourceType::Bytea),
            "uuid" => Some(PgSourceType::Uuid),
            "date" => Some(PgSourceType::Date),
            "time" => Some(PgSourceType::Time),
            "timestamp" => Some(PgSourceType::Timestamp),
            "timestamptz" => Some(PgSourceType::Timestamptz),
            "interval" => Some(PgSourceType::Interval),
            "json" => Some(PgSourceType::Json),
            "jsonb" => Some(PgSourceType::Jsonb),
            "tstzrange" => Some(PgSourceType::TsTzRange),
            "_int4" => Some(PgSourceType::Int4Array),
            "_int8" => Some(PgSourceType::Int8Array),
            "_text" | "_varchar" => Some(PgSourceType::TextArray),
            "_float4" => Some(PgSourceType::Float4Array),
            "_float8" => Some(PgSourceType::Float8Array),
            _ => None,
        };
        if let Some(mapped) = builtin {
            return Ok(mapped);
        }
    }
    if ctx.is_text_type(&ty.schema, &ty.name) {
        return Ok(PgSourceType::TextOptIn);
    }
    Err(Refusal::new(
        RefusalCode::UnmappedType,
        format!("PostgreSQL type {} is unmapped and not listed in text_types", ty.qualified_name()),
    )
    .with_upstream_type(ty.qualified_name()))
}

/// Decodes one PostgreSQL source column value strictly through exact admission primitives.
pub fn decode_source_value(
    ty: PgSourceType,
    format: Format,
    bytes: &[u8],
) -> Result<Value, Refusal> {
    match (format, ty) {
        (Format::Text, PgSourceType::Text | PgSourceType::TextOptIn) => {
            Ok(Value::Utf8(admit_utf8(bytes)?))
        }
        (Format::Text, PgSourceType::Numeric) => {
            let text = admit_utf8(bytes)?;
            Ok(Value::Decimal(admit_decimal_str(&text, None)?))
        }
        (Format::Text, PgSourceType::Uuid) => {
            let text = admit_utf8(bytes)?;
            Ok(Value::Uuid(admit_uuid_str(&text)?))
        }
        (Format::Text, PgSourceType::Float4Array | PgSourceType::Float8Array) => {
            let pg = if ty == PgSourceType::Float4Array {
                PgType::Float4s
            } else {
                PgType::Float8s
            };
            crate::float_array::read_value(pg, Format::Text, bytes)
                .map_err(|e| Refusal::new(RefusalCode::InvalidField, e.to_string()))
        }
        (Format::Text, other) => {
            let text = admit_utf8(bytes)?;
            let oid = other.builtin_oid().expect("mapped type has builtin oid");
            crate::text::read_text(oid, &text)
                .map_err(|e| Refusal::new(RefusalCode::InvalidField, e.to_string()))
        }
        (Format::Binary, PgSourceType::Text | PgSourceType::TextOptIn) => {
            Ok(Value::Utf8(admit_utf8(bytes)?))
        }
        (Format::Binary, PgSourceType::Float4Array | PgSourceType::Float8Array) => {
            let pg = if ty == PgSourceType::Float4Array {
                PgType::Float4s
            } else {
                PgType::Float8s
            };
            crate::float_array::read_value(pg, Format::Binary, bytes)
                .map_err(|e| Refusal::new(RefusalCode::InvalidField, e.to_string()))
        }
        (Format::Binary, other) => {
            let oid = other.builtin_oid().expect("mapped type has builtin oid");
            let pg = PgType::from_oid(oid as i32).ok_or_else(|| {
                Refusal::new(
                    RefusalCode::UnmappedType,
                    format!("No binary PostgreSQL decoder for {other:?}"),
                )
            })?;
            crate::binary::read(pg, bytes)
                .map_err(|e| Refusal::new(RefusalCode::InvalidField, e.to_string()))
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_source_state::DecodeEnvironment;

    use super::*;

    #[test]
    fn unmapped_postgres_type_is_refused_unless_opted_in_by_schema_qualified_name() {
        let default_ctx = DecodeContext::from_environment(&DecodeEnvironment::default()).unwrap();
        let citext = PgTypeInfo {
            oid: 16384,
            schema: "public".into(),
            name: "citext".into(),
        };
        let err = admit_source_type(&citext, &default_ctx).unwrap_err();
        assert_eq!(err.code, RefusalCode::UnmappedType);
        assert_eq!(err.upstream_type.as_deref(), Some("public.citext"));

        let mut env = DecodeEnvironment::default();
        env.text_types.insert("public.citext".into());
        let opt_in_ctx = DecodeContext::from_environment(&env).unwrap();
        assert_eq!(admit_source_type(&citext, &opt_in_ctx).unwrap(), PgSourceType::TextOptIn);
        assert_eq!(
            decode_source_value(PgSourceType::TextOptIn, Format::Text, b"abc").unwrap(),
            Value::Utf8("abc".into())
        );
        assert_eq!(
            decode_source_value(PgSourceType::TextOptIn, Format::Text, &[0xff]).unwrap_err().code,
            RefusalCode::InvalidUtf8
        );
    }

    #[test]
    fn exact_numeric_refuses_nan_and_admits_exact_scale() {
        assert_eq!(
            decode_source_value(PgSourceType::Numeric, Format::Text, b"NaN")
                .unwrap_err()
                .code,
            RefusalCode::InvalidDecimal
        );
        assert!(matches!(
            decode_source_value(PgSourceType::Numeric, Format::Text, b"123.45").unwrap(),
            Value::Decimal(_)
        ));
    }
}
