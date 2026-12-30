//! Which PostgreSQL types read text, and which JSON-LD tags carry their text.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::PgType;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Input {
    Number(Number),
    Temporal(Temporal),
    Plain(Plain),
    ArrayInput(ArrayInput),
    Unsupported(Unsupported),
    Utf8,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Number {
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Numeric,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Temporal {
    Date,
    Time,
    Timestamp,
    TimestampTz,
    Interval,
    Duration,
    TsTzRange,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Plain {
    Bool,
    Bytes,
    Uuid,
    Json,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ArrayInput {
    Int4s,
    Int8s,
    Texts,
    Float4s,
    Float8s,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unsupported {
    Oid,
    RegClass,
    RegProc,
    Transit,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn reads(input: Input, ty: PgType) -> bool {
    match input {
        Input::Number(kind) => match kind {
            Number::Int2 => ty is Int2,
            Number::Int4 => ty is Int4,
            Number::Int8 => ty is Int8,
            Number::Float4 => ty is Float4,
            Number::Float8 => ty is Float8,
            Number::Numeric => ty is Numeric,
        },
        Input::Temporal(kind) => match kind {
            Temporal::Date => ty is Date,
            Temporal::Time => ty is Time,
            Temporal::Timestamp => ty is Timestamp,
            Temporal::TimestampTz => ty is TimestampTz,
            Temporal::Interval => ty is Interval,
            Temporal::Duration => ty is Duration,
            Temporal::TsTzRange => ty is TsTzRange,
        },
        Input::Plain(kind) => match kind {
            Plain::Bool => ty is Bool,
            Plain::Bytes => ty is Bytes,
            Plain::Uuid => ty is Uuid,
            Plain::Json => ty is Json || ty is JsonLd || ty is Jsonb,
        },
        Input::ArrayInput(kind) => match kind {
            ArrayInput::Int4s => ty is Int4s,
            ArrayInput::Int8s => ty is Int8s,
            ArrayInput::Texts => ty is Texts,
            ArrayInput::Float4s => ty is Float4s,
            ArrayInput::Float8s => ty is Float8s,
        },
        Input::Unsupported(kind) => match kind {
            Unsupported::Oid => ty is Oid,
            Unsupported::RegClass => ty is RegClass,
            Unsupported::RegProc => ty is RegProc,
            Unsupported::Transit => ty is Transit,
        },
        Input::Utf8 => ty is Default || ty is Null || ty is Text || ty is VarChar || ty is Keyword,
    }
}

pub(super) open spec fn tagged(kind: Seq<char>) -> Option<PgType> {
    if kind == "xt:timestamptz"@ { Some(PgType::TimestampTz) }
    else if kind == "xt:timestamp"@ { Some(PgType::Timestamp) }
    else if kind == "xt:date"@ { Some(PgType::Date) }
    else if kind == "xt:time"@ { Some(PgType::Time) }
    else if kind == "xt:duration"@ { Some(PgType::Duration) }
    else if kind == "xt:interval"@ { Some(PgType::Interval) }
    else if kind == "xt:uuid"@ { Some(PgType::Uuid) }
    else { None }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures reads(out, ty)))]
pub(super) fn reader_for(ty: PgType) -> Input {
    match ty {
        PgType::Int2 => Input::Number(Number::Int2),
        PgType::Int4 => Input::Number(Number::Int4),
        PgType::Int8 => Input::Number(Number::Int8),
        PgType::Float4 => Input::Number(Number::Float4),
        PgType::Float8 => Input::Number(Number::Float8),
        PgType::Numeric => Input::Number(Number::Numeric),
        PgType::Date => Input::Temporal(Temporal::Date),
        PgType::Time => Input::Temporal(Temporal::Time),
        PgType::Timestamp => Input::Temporal(Temporal::Timestamp),
        PgType::TimestampTz => Input::Temporal(Temporal::TimestampTz),
        PgType::Interval => Input::Temporal(Temporal::Interval),
        PgType::Duration => Input::Temporal(Temporal::Duration),
        PgType::TsTzRange => Input::Temporal(Temporal::TsTzRange),
        PgType::Bool => Input::Plain(Plain::Bool),
        PgType::Bytes => Input::Plain(Plain::Bytes),
        PgType::Uuid => Input::Plain(Plain::Uuid),
        PgType::Json | PgType::JsonLd | PgType::Jsonb => Input::Plain(Plain::Json),
        PgType::Int4s => Input::ArrayInput(ArrayInput::Int4s),
        PgType::Int8s => Input::ArrayInput(ArrayInput::Int8s),
        PgType::Texts => Input::ArrayInput(ArrayInput::Texts),
        PgType::Float4s => Input::ArrayInput(ArrayInput::Float4s),
        PgType::Float8s => Input::ArrayInput(ArrayInput::Float8s),
        PgType::Oid => Input::Unsupported(Unsupported::Oid),
        PgType::RegClass => Input::Unsupported(Unsupported::RegClass),
        PgType::RegProc => Input::Unsupported(Unsupported::RegProc),
        PgType::Transit => Input::Unsupported(Unsupported::Transit),
        PgType::Default | PgType::Null | PgType::Text | PgType::VarChar | PgType::Keyword => Input::Utf8,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tagged(kind@)))]
pub(super) fn json_tag_type(kind: &str) -> Option<PgType> {
    if kind == "xt:timestamptz" { Some(PgType::TimestampTz) }
    else if kind == "xt:timestamp" { Some(PgType::Timestamp) }
    else if kind == "xt:date" { Some(PgType::Date) }
    else if kind == "xt:time" { Some(PgType::Time) }
    else if kind == "xt:duration" { Some(PgType::Duration) }
    else if kind == "xt:interval" { Some(PgType::Interval) }
    else if kind == "xt:uuid" { Some(PgType::Uuid) }
    else { None }
}
