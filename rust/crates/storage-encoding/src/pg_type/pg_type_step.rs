//! PostgreSQL catalog fields, array relationships, union widening and typemods.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum PgType {
    Default, Null, Int8, Int4, Int2, Float4, Float8, Bool, Text, VarChar, Numeric,
    Timestamp, TimestampTz, Date, Time, Interval, Duration, TsTzRange, Bytes,
    Int4s, Int8s, Texts, Uuid, Keyword, Oid, RegClass, RegProc, Json, JsonLd, Jsonb, Transit, Float4s, Float8s,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn array_for(oid: i32) -> Option<i32> {
    match oid { 20 => Some(1016), 23 => Some(1007), 25 => Some(1009), 700 => Some(1021), 701 => Some(1022), _ => None }
}

pub open spec fn element_of(oid: i32) -> Option<i32> {
    match oid { 1016 => Some(20), 1007 => Some(23), 1009 => Some(25), 1021 => Some(700), 1022 => Some(701), _ => None }
}

pub open spec fn accepts(untyped: bool, null: bool, same: bool, array: bool, empty: bool) -> bool {
    untyped || null || same || (array && empty)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match ty {
        PgType::Default => out.1 == 0 && out.2 == -1 && out.3 == 'S'
                && out.0@ == "default"@ && out.4@ == ""@ && out.5@ == ""@,
        PgType::Null => out.1 == 25 && out.2 == -1 && out.3 == 'S'
                && out.0@ == "null"@ && out.4@ == "textsend"@ && out.5@ == "textrecv"@,
        PgType::Int8 => out.1 == 20 && out.2 == 8 && out.3 == 'N'
                && out.0@ == "int8"@ && out.4@ == "int8send"@ && out.5@ == "int8recv"@,
        PgType::Int4 => out.1 == 23 && out.2 == 4 && out.3 == 'N'
                && out.0@ == "int4"@ && out.4@ == "int4send"@ && out.5@ == "int4recv"@,
        PgType::Int2 => out.1 == 21 && out.2 == 2 && out.3 == 'N'
                && out.0@ == "int2"@ && out.4@ == "int2send"@ && out.5@ == "int2recv"@,
        PgType::Float4 => out.1 == 700 && out.2 == 4 && out.3 == 'N'
                && out.0@ == "float4"@ && out.4@ == "float4send"@ && out.5@ == "float4recv"@,
        PgType::Float8 => out.1 == 701 && out.2 == 8 && out.3 == 'N'
                && out.0@ == "float8"@ && out.4@ == "float8send"@ && out.5@ == "float8recv"@,
        PgType::Bool => out.1 == 16 && out.2 == 1 && out.3 == 'B'
                && out.0@ == "bool"@ && out.4@ == "boolsend"@ && out.5@ == "boolrecv"@,
        PgType::Text => out.1 == 25 && out.2 == -1 && out.3 == 'S'
                && out.0@ == "text"@ && out.4@ == "textsend"@ && out.5@ == "textrecv"@,
        PgType::VarChar => out.1 == 1043 && out.2 == -1 && out.3 == 'S'
                && out.0@ == "varchar"@ && out.4@ == "varcharsend"@ && out.5@ == "varcharrecv"@,
        PgType::Numeric => out.1 == 1700 && out.2 == -1 && out.3 == 'N'
                && out.0@ == "numeric"@ && out.4@ == "numeric_send"@ && out.5@ == "numeric_recv"@,
        PgType::Timestamp => out.1 == 1114 && out.2 == 8 && out.3 == 'D'
                && out.0@ == "timestamp"@ && out.4@ == "timestamp_send"@ && out.5@ == "timestamp_recv"@,
        PgType::TimestampTz => out.1 == 1184 && out.2 == 8 && out.3 == 'D'
                && out.0@ == "timestamptz"@ && out.4@ == "timestamptz_send"@ && out.5@ == "timestamptz_recv"@,
        PgType::Date => out.1 == 1082 && out.2 == 4 && out.3 == 'D'
                && out.0@ == "date"@ && out.4@ == "date_send"@ && out.5@ == "date_recv"@,
        PgType::Time => out.1 == 1083 && out.2 == 8 && out.3 == 'D'
                && out.0@ == "time"@ && out.4@ == "time_send"@ && out.5@ == "time_recv"@,
        PgType::Interval => out.1 == 1186 && out.2 == 16 && out.3 == 'T'
                && out.0@ == "interval"@ && out.4@ == "interval_send"@ && out.5@ == "interval_recv"@,
        PgType::Duration => out.1 == 11112 && out.2 == 8 && out.3 == 'T'
                && out.0@ == "duration"@ && out.4@ == "duration_send"@ && out.5@ == "duration_recv"@,
        PgType::TsTzRange => out.1 == 3910 && out.2 == -1 && out.3 == 'R'
                && out.0@ == "tstz-range"@ && out.4@ == "range_send"@ && out.5@ == "range_recv"@,
        PgType::Bytes => out.1 == 17 && out.2 == -1 && out.3 == 'U'
                && out.0@ == "bytea"@ && out.4@ == "byteasend"@ && out.5@ == "bytearecv"@,
        PgType::Int4s => out.1 == 1007 && out.2 == -1 && out.3 == 'A'
                && out.0@ == "_int4"@ && out.4@ == "array_send"@ && out.5@ == "array_recv"@,
        PgType::Int8s => out.1 == 1016 && out.2 == -1 && out.3 == 'A'
                && out.0@ == "_int8"@ && out.4@ == "array_send"@ && out.5@ == "array_recv"@,
        PgType::Float4s => out.1 == 1021 && out.2 == -1 && out.3 == 'A'
                && out.0@ == "_float4"@ && out.4@ == "array_send"@ && out.5@ == "array_recv"@,
        PgType::Float8s => out.1 == 1022 && out.2 == -1 && out.3 == 'A'
                && out.0@ == "_float8"@ && out.4@ == "array_send"@ && out.5@ == "array_recv"@,
        PgType::Texts => out.1 == 1009 && out.2 == -1 && out.3 == 'A'
                && out.0@ == "_text"@ && out.4@ == "array_send"@ && out.5@ == "array_recv"@,
        PgType::Uuid => out.1 == 2950 && out.2 == 16 && out.3 == 'U'
                && out.0@ == "uuid"@ && out.4@ == "uuid_send"@ && out.5@ == "uuid_recv"@,
        PgType::Keyword => out.1 == 11111 && out.2 == -1 && out.3 == 'S'
                && out.0@ == "keyword"@ && out.4@ == "keywordsend"@ && out.5@ == "keywordrecv"@,
        PgType::Oid => out.1 == 26 && out.2 == -1 && out.3 == 'N'
                && out.0@ == "oid"@ && out.4@ == "oidsend"@ && out.5@ == "oidrecv"@,
        PgType::RegClass => out.1 == 2205 && out.2 == -1 && out.3 == 'N'
                && out.0@ == "regclass"@ && out.4@ == "regclasssend"@ && out.5@ == "regclassrecv"@,
        PgType::RegProc => out.1 == 24 && out.2 == -1 && out.3 == 'N'
                && out.0@ == "regproc"@ && out.4@ == "regprocsend"@ && out.5@ == "regprocrecv"@,
        PgType::Json | PgType::JsonLd => out.1 == 114 && out.2 == -1 && out.3 == 'U'
                && out.0@ == "json"@ && out.4@ == "json_send"@ && out.5@ == "json_recv"@,
        PgType::Jsonb => out.1 == 3802 && out.2 == -1 && out.3 == 'U'
                && out.0@ == "jsonb"@ && out.4@ == "jsonb_send"@ && out.5@ == "jsonb_recv"@,
        PgType::Transit => out.1 == 16384 && out.2 == -1 && out.3 == 'U'
                && out.0@ == "transit"@ && out.4@ == "transit_send"@ && out.5@ == "transit_recv"@,
    },
))]
pub(crate) fn catalog_fields(ty: PgType) -> (&'static str, i32, i16, char, &'static str, &'static str) {
    match ty {
        PgType::Default => ("default", 0, -1, 'S', "", ""),
        PgType::Null => ("null", 25, -1, 'S', "textsend", "textrecv"),
        PgType::Int8 => ("int8", 20, 8, 'N', "int8send", "int8recv"),
        PgType::Int4 => ("int4", 23, 4, 'N', "int4send", "int4recv"),
        PgType::Int2 => ("int2", 21, 2, 'N', "int2send", "int2recv"),
        PgType::Float4 => ("float4", 700, 4, 'N', "float4send", "float4recv"),
        PgType::Float8 => ("float8", 701, 8, 'N', "float8send", "float8recv"),
        PgType::Bool => ("bool", 16, 1, 'B', "boolsend", "boolrecv"),
        PgType::Text => ("text", 25, -1, 'S', "textsend", "textrecv"),
        PgType::VarChar => ("varchar", 1043, -1, 'S', "varcharsend", "varcharrecv"),
        PgType::Numeric => ("numeric", 1700, -1, 'N', "numeric_send", "numeric_recv"),
        PgType::Timestamp => ("timestamp", 1114, 8, 'D', "timestamp_send", "timestamp_recv"),
        PgType::TimestampTz => ("timestamptz", 1184, 8, 'D', "timestamptz_send", "timestamptz_recv"),
        PgType::Date => ("date", 1082, 4, 'D', "date_send", "date_recv"),
        PgType::Time => ("time", 1083, 8, 'D', "time_send", "time_recv"),
        PgType::Interval => ("interval", 1186, 16, 'T', "interval_send", "interval_recv"),
        PgType::Duration => ("duration", 11112, 8, 'T', "duration_send", "duration_recv"),
        PgType::TsTzRange => ("tstz-range", 3910, -1, 'R', "range_send", "range_recv"),
        PgType::Bytes => ("bytea", 17, -1, 'U', "byteasend", "bytearecv"),
        PgType::Int4s => ("_int4", 1007, -1, 'A', "array_send", "array_recv"),
        PgType::Int8s => ("_int8", 1016, -1, 'A', "array_send", "array_recv"),
        PgType::Float4s => ("_float4", 1021, -1, 'A', "array_send", "array_recv"),
        PgType::Float8s => ("_float8", 1022, -1, 'A', "array_send", "array_recv"),
        PgType::Texts => ("_text", 1009, -1, 'A', "array_send", "array_recv"),
        PgType::Uuid => ("uuid", 2950, 16, 'U', "uuid_send", "uuid_recv"),
        PgType::Keyword => ("keyword", 11111, -1, 'S', "keywordsend", "keywordrecv"),
        PgType::Oid => ("oid", 26, -1, 'N', "oidsend", "oidrecv"),
        PgType::RegClass => ("regclass", 2205, -1, 'N', "regclasssend", "regclassrecv"),
        PgType::RegProc => ("regproc", 24, -1, 'N', "regprocsend", "regprocrecv"),
        PgType::Json | PgType::JsonLd => ("json", 114, -1, 'U', "json_send", "json_recv"),
        PgType::Jsonb => ("jsonb", 3802, -1, 'U', "jsonb_send", "jsonb_recv"),
        PgType::Transit => ("transit", 16384, -1, 'U', "transit_send", "transit_recv"),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if null { None } else { array_for(oid) },
))]
pub(crate) fn array_oid(oid: i32, null: bool) -> Option<i32> {
    if null { return None; }
    match oid {
        20 => Some(1016), 23 => Some(1007), 25 => Some(1009),
        700 => Some(1021), 701 => Some(1022), _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == element_of(oid),
))]
pub(crate) fn element_oid(oid: i32) -> Option<i32> {
    match oid {
        1007 => Some(23), 1016 => Some(20), 1009 => Some(25),
        1021 => Some(700), 1022 => Some(701), _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == match ty {
        PgType::Null | PgType::Text => "text"@, PgType::Int8 => "bigint"@, PgType::Int4 => "integer"@, PgType::Int2 => "smallint"@,
        PgType::Float4 => "real"@, PgType::Float8 => "double precision"@, PgType::Bool => "boolean"@, PgType::VarChar => "character varying"@,
        PgType::Timestamp => "timestamp without time zone"@, PgType::TimestampTz => "timestamp with time zone"@, PgType::Time => "time without time zone"@,
        PgType::TsTzRange => "tstzrange"@, PgType::Int4s => "integer[]"@, PgType::Int8s => "bigint[]"@, PgType::Texts => "text[]"@, PgType::Float4s => "real[]"@, PgType::Float8s => "double precision[]"@,
        _ => name@,
    },
))]
pub(crate) fn display_name(ty: PgType, name: &'static str) -> &'static str {
    match ty {
        PgType::Null | PgType::Text => "text", PgType::Int8 => "bigint", PgType::Int4 => "integer", PgType::Int2 => "smallint",
        PgType::Float4 => "real", PgType::Float8 => "double precision", PgType::Bool => "boolean", PgType::VarChar => "character varying",
        PgType::Timestamp => "timestamp without time zone", PgType::TimestampTz => "timestamp with time zone", PgType::Time => "time without time zone",
        PgType::TsTzRange => "tstzrange", PgType::Int4s => "integer[]", PgType::Int8s => "bigint[]", PgType::Texts => "text[]", PgType::Float4s => "real[]", PgType::Float8s => "double precision[]",
        _ => name,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match ty {
        PgType::Int2 | PgType::Int4 | PgType::Int8 => PgType::Int8,
        PgType::Float4 | PgType::Float8 => PgType::Float8,
        PgType::Int4s | PgType::Int8s => PgType::Int8s,
        PgType::Float4s | PgType::Float8s => PgType::Float8s,
        _ => PgType::Default,
    },
))]
pub(crate) fn widening(ty: PgType) -> PgType {
    match ty {
        PgType::Int8 | PgType::Int4 | PgType::Int2 => PgType::Int8,
        PgType::Float8 | PgType::Float4 => PgType::Float8,
        PgType::Int8s | PgType::Int4s => PgType::Int8s,
        PgType::Float8s | PgType::Float4s => PgType::Float8s,
        _ => PgType::Default,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepts(untyped, null, same, array, empty),
))]
pub(crate) fn accepts_bind(untyped: bool, null: bool, same: bool, array: bool, empty: bool) -> bool {
    same || null || untyped || (array && empty)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> oid == 0,
))]
pub(crate) fn untyped_oid(oid: i32) -> bool {
    oid == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) == (modifier >= 4),
        out matches Some(n) ==> n == modifier - 4,
))]
pub(crate) fn varchar_length(modifier: i32) -> Option<i32> {
    if modifier < 4 { None } else { Some(modifier - 4) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if modifier < 0 || (modifier & 0xffffi32) == 0xffff { None }
        else { Some(modifier & 0xffffi32) },
))]
pub(crate) fn interval_precision(modifier: i32) -> Option<i32> {
    let precision = modifier & 0xffff;
    if modifier < 0 || precision == 0xffff { None } else { Some(precision) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if array { (Some("array_in"), Some("array_out")) }
        else if uuid { (Some("uuid_in"), Some("uuid_out")) } else { (None, None) },
))]
pub(crate) fn array_io(array: bool, uuid: bool) -> (Option<&'static str>, Option<&'static str>) {
    if array {
        (Some("array_in"), Some("array_out"))
    } else if uuid {
        (Some("uuid_in"), Some("uuid_out"))
    } else {
        (None, None)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match ty {
        PgType::Int4s => Some(PgType::Int4), PgType::Int8s => Some(PgType::Int8),
        PgType::Float4s => Some(PgType::Float4), PgType::Float8s => Some(PgType::Float8),
        PgType::Texts => Some(PgType::Text), _ => None,
    },
))]
pub(crate) fn array_member(ty: PgType) -> Option<PgType> {
    match ty {
        PgType::Int4s => Some(PgType::Int4),
        PgType::Int8s => Some(PgType::Int8),
        PgType::Float4s => Some(PgType::Float4),
        PgType::Float8s => Some(PgType::Float8),
        PgType::Texts => Some(PgType::Text),
        _ => None,
    }
}

/// Unpacks `(precision, scale)` from a PostgreSQL `numeric` type modifier `modifier >= 4`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((precision, scale)) ==> (modifier >= 4
        && 0 <= precision && precision <= 0xffff
        && 0 <= scale && scale <= 0xffff
        && precision == ((modifier - 4) / 65536) % 65536
        && scale == (modifier - 4) % 65536),
    out is None <==> modifier < 4,
))]
pub(crate) fn pg_numeric_modifier_parts(modifier: i32) -> Option<(i32, i32)> {
    if modifier < 4 {
        return None;
    }
    let adjusted = modifier - 4;
    let precision = (adjusted / 65536) % 65536;
    let scale = adjusted % 65536;
    Some((precision, scale))
}
