//! PostgreSQL types with a dedicated Arrow builder and those copied as plain text.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::PgType;
use super::column_step::{ArrayKind, Layout, Scalar};

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn layout_for(ty: Option<PgType>) -> Layout {
    match ty {
        None => Layout::Other,
        Some(known) => match known {
            PgType::Bool => Layout::Boolean,
            PgType::Int2 => Layout::Scalar(Scalar::Small),
            PgType::Int4 => Layout::Scalar(Scalar::Integer),
            PgType::Int8 => Layout::Scalar(Scalar::Big),
            PgType::Float4 => Layout::Scalar(Scalar::Real),
            PgType::Float8 => Layout::Scalar(Scalar::Double),
            PgType::Time => Layout::Scalar(Scalar::Time),
            PgType::Duration => Layout::Scalar(Scalar::Duration),
            PgType::Int4s => Layout::Array(ArrayKind::Integer),
            PgType::Int8s => Layout::Array(ArrayKind::Big),
            PgType::Texts => Layout::Array(ArrayKind::Text),
            PgType::Float4s => Layout::Array(ArrayKind::Real),
            PgType::Float8s => Layout::Array(ArrayKind::Double),
            _ => Layout::Other,
        },
    }
}

pub(super) open spec fn plain_text(ty: Option<PgType>) -> bool {
    ty == None || ty == Some(PgType::Text) || ty == Some(PgType::VarChar)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == layout_for(ty),
))]
pub(super) fn layout(ty: Option<PgType>) -> Layout {
    match ty {
        Some(PgType::Bool) => Layout::Boolean,
        Some(PgType::Int2) => Layout::Scalar(Scalar::Small),
        Some(PgType::Int4) => Layout::Scalar(Scalar::Integer),
        Some(PgType::Int8) => Layout::Scalar(Scalar::Big),
        Some(PgType::Float4) => Layout::Scalar(Scalar::Real),
        Some(PgType::Float8) => Layout::Scalar(Scalar::Double),
        Some(PgType::Time) => Layout::Scalar(Scalar::Time),
        Some(PgType::Duration) => Layout::Scalar(Scalar::Duration),
        Some(PgType::Int4s) => Layout::Array(ArrayKind::Integer),
        Some(PgType::Int8s) => Layout::Array(ArrayKind::Big),
        Some(PgType::Texts) => Layout::Array(ArrayKind::Text),
        Some(PgType::Float4s) => Layout::Array(ArrayKind::Real),
        Some(PgType::Float8s) => Layout::Array(ArrayKind::Double),
        None | Some(
            PgType::Default | PgType::Null | PgType::Text | PgType::VarChar | PgType::Numeric
            | PgType::Timestamp | PgType::TimestampTz | PgType::Date | PgType::Interval
            | PgType::TsTzRange | PgType::Bytes | PgType::Uuid | PgType::Keyword | PgType::Oid
            | PgType::RegClass | PgType::RegProc | PgType::Json | PgType::JsonLd | PgType::Jsonb
            | PgType::Transit,
        ) => Layout::Other,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> plain_text(ty),
))]
pub(super) fn can_copy_text(ty: Option<PgType>) -> bool {
    matches!(ty, None | Some(PgType::Text | PgType::VarChar))
}
