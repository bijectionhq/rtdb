//! A plain string never displaces a typed builder, including the list builder for text arrays.

use crate::PgType;
use crate::column_step::{ArrayKind, Layout, Scalar};
use crate::column_w47_step::{layout_for, plain_text};
use vstd::prelude::*;

verus! {

proof fn plain_text_needs_no_typed_builder(ty: Option<PgType>)
    requires plain_text(ty),
    ensures layout_for(ty) == Layout::Other,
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
