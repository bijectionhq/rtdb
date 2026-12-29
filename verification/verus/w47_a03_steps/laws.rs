//! A plain string never displaces a typed builder, including the list builder for text arrays.

use crate::PgType;
use crate::column_step::{ArrayKind, Layout, Scalar, erase_type};
use crate::column_w47_step::{layout_for, plain_text};
use vstd::prelude::*;

verus! {

proof fn plain_text_needs_no_typed_builder(ty: Option<PgType>)
    requires plain_text(ty),
    ensures layout_for(ty) == Layout::Other,
{
}

proof fn plain_strings_use_the_string_fallback(ty: Option<PgType>)
    requires ty == None || ty == Some(PgType::Text) || ty == Some(PgType::VarChar),
    ensures plain_text(ty) && layout_for(ty) == Layout::Other,
{
}

proof fn float_arrays_keep_the_child_type_even_when_all_null(ty: PgType, len: usize)
    requires ty == PgType::Float4s || ty == PgType::Float8s,
    ensures
        layout_for(Some(ty)) == Layout::Array(if ty == PgType::Float4s { ArrayKind::Real } else { ArrayKind::Double }),
        !erase_type(true, len, len),
{
}

proof fn array_and_element_layouts_agree(ty: PgType, kind: ArrayKind)
    requires layout_for(Some(ty)) == Layout::Array(kind),
    ensures
        !plain_text(Some(ty)),
        match kind {
            ArrayKind::Integer => ty == PgType::Int4s && layout_for(Some(PgType::Int4)) == Layout::Scalar(Scalar::Integer),
            ArrayKind::Big => ty == PgType::Int8s && layout_for(Some(PgType::Int8)) == Layout::Scalar(Scalar::Big),
            ArrayKind::Real => ty == PgType::Float4s && layout_for(Some(PgType::Float4)) == Layout::Scalar(Scalar::Real),
            ArrayKind::Double => ty == PgType::Float8s && layout_for(Some(PgType::Float8)) == Layout::Scalar(Scalar::Double),
            ArrayKind::Text => ty == PgType::Texts && plain_text(Some(PgType::Text)),
        },
{
    if plain_text(Some(ty)) {
        plain_text_needs_no_typed_builder(Some(ty));
    }
}

}
