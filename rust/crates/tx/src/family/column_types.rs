//! The type of a declared column, as a stored submission carries it.
//!
//! One table, [`says`], tells what a stored type means, down to the types within it. The writer is held to it, and the reader
//! answers by it. What the reader refuses means no type at all.
//!
//! `verification/verus/stored_column_types` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_typed::model::{decimal_digits, ColumnType, FieldType};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_typed::model::MAX_DECIMAL_PRECISION;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use rtdb_tx_contract::proto::{typed_column_type::{Decimal, Fields, Kind}, Empty, TypedColumnType, TypedFieldType};

const NO_TYPE: &str = "A tx outcome record leaves out a column type";
const NO_KIND: &str = "A tx outcome record leaves out a column type's kind";
const NO_NAME: &str = "A tx outcome record leaves out a struct field type's name";
const NO_NULLABILITY: &str = "A tx outcome record leaves out a struct field type's nullability";
const NO_SCALE: &str = "A tx outcome record leaves out the scale of a decimal column";
const NO_DECIMAL: &str = "A decimal column requires 1 to 38 digits and scale at most precision";
const NO_WIDTH: &str = "A tx outcome record's vector width is out of its type's range";

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// Whether a stored type means `ty`.
pub open spec fn says(message: TypedColumnType, ty: ColumnType) -> bool
    decreases message,
{
    match (message.kind, ty) {
        (Some(Kind::Bool(_)), ColumnType::Bool) => true,
        (Some(Kind::Int64(_)), ColumnType::Int64) => true,
        (Some(Kind::Float64(_)), ColumnType::Float64) => true,
        (Some(Kind::Utf8(_)), ColumnType::Utf8) => true,
        (Some(Kind::Binary(_)), ColumnType::Binary) => true,
        (Some(Kind::Timestamp(_)), ColumnType::Timestamp) => true,
        (Some(Kind::Id(_)), ColumnType::Id) => true,
        (Some(Kind::Point(_)), ColumnType::Point) => true,
        (Some(Kind::Geometry(_)), ColumnType::Geometry) => true,
        (Some(Kind::VectorDims(width)), ColumnType::Vector { dims }) => width == dims as u32,
        (Some(Kind::Decimal(digits)), ColumnType::Decimal { precision, scale }) =>
            digits.precision == precision as u32 && digits.scale == Some(scale as u32),
        (Some(Kind::List(item)), ColumnType::List(of)) => says(*item, *of),
        (Some(Kind::Struct(fields)), ColumnType::Struct(of)) => {
            &&& fields.fields.len() == of.len()
            &&& forall|i: int| 0 <= i < fields.fields.len() ==> {
                &&& (#[trigger] fields.fields[i]).name == Some(of[i].name)
                &&& fields.fields[i].nullable == Some(of[i].nullable)
                &&& fields.fields[i].column_type is Some
                &&& says(fields.fields[i].column_type->0, of[i].ty)
            }
        },
        _ => false,
    }
}

/// Whether a stored field of a struct means `field`.
pub open spec fn field_says(message: TypedFieldType, field: FieldType) -> bool {
    &&& message.name == Some(field.name)
    &&& message.nullable == Some(field.nullable)
    &&& message.column_type is Some
    &&& says(message.column_type->0, field.ty)
}

/// Whether each decimal within `ty` has digits that a column may have.
pub open spec fn counted(ty: ColumnType) -> bool
    decreases ty,
{
    match ty {
        ColumnType::Decimal { precision, scale } => 1 <= precision <= MAX_DECIMAL_PRECISION && scale <= precision,
        ColumnType::List(of) => counted(*of),
        ColumnType::Struct(of) => forall|i: int| 0 <= i < of.len() ==> counted((#[trigger] of[i]).ty),
        _ => true,
    }
}

/// Whether a stored field of a struct means no field that a column may have.
pub open spec fn field_says_nothing(message: TypedFieldType) -> bool {
    forall|field: FieldType| counted(field.ty) ==> !#[trigger] field_says(message, field)
}

}

/// `ty` as a submission stores it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures says(out, *ty) decreases *ty))]
pub(super) fn column_type(ty: &ColumnType) -> TypedColumnType {
    let kind = match ty {
        ColumnType::Bool => Kind::Bool(Empty {}),
        ColumnType::Int64 => Kind::Int64(Empty {}),
        ColumnType::Float64 => Kind::Float64(Empty {}),
        ColumnType::Decimal { precision, scale } => Kind::Decimal(Decimal { precision: *precision as u32, scale: Some(*scale as u32) }),
        ColumnType::Utf8 => Kind::Utf8(Empty {}),
        ColumnType::Binary => Kind::Binary(Empty {}),
        ColumnType::Timestamp => Kind::Timestamp(Empty {}),
        ColumnType::Id => Kind::Id(Empty {}),
        ColumnType::Vector { dims } => Kind::VectorDims(*dims as u32),
        ColumnType::Point => Kind::Point(Empty {}),
        ColumnType::Geometry => Kind::Geometry(Empty {}),
        ColumnType::List(of) => Kind::List(Box::new(column_type(&**of))),
        ColumnType::Struct(of) => {
            let fields = field_types(of);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|i: int| 0 <= i < fields.len() implies field_says(#[trigger] fields[i], of[i]) by {}
            }
            Kind::Struct(Fields { fields })
        }
    };
    TypedColumnType { kind: Some(kind) }
}

/// The fields of a struct, each in its place.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out.len() == of.len(),
        forall|i: int| 0 <= i < out.len() ==> field_says(#[trigger] out[i], of[i]),
    decreases *of,
))]
fn field_types(of: &Vec<FieldType>) -> Vec<TypedFieldType> {
    let mut fields: Vec<TypedFieldType> = Vec::with_capacity(of.len());
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= of.len(),
            fields.len() == at,
            forall|i: int| 0 <= i < at ==> field_says(#[trigger] fields[i], of[i]),
        decreases of.len() - at,
    ))]
    while at < of.len() {
        let field = &of[at];
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(decreases_to!(*of => of[at as int])); }
        fields.push(TypedFieldType {
            name: Some(field.name.clone()), column_type: Some(column_type(&field.ty)), nullable: Some(field.nullable),
        });
        at += 1;
    }
    fields
}

/// The type that a stored one means. The text says what a refused one lacks.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out matches Ok(ty) ==> says(*message, ty) && counted(ty),
        out is Err ==> forall|ty: ColumnType| counted(ty) ==> !#[trigger] says(*message, ty),
    decreases *message,
))]
pub(super) fn column_type_said(message: &TypedColumnType) -> Result<ColumnType, &'static str> {
    let kind = match &message.kind {
        Some(kind) => kind,
        None => return Err(NO_KIND),
    };
    match kind {
        Kind::Bool(_) => Ok(ColumnType::Bool),
        Kind::Int64(_) => Ok(ColumnType::Int64),
        Kind::Float64(_) => Ok(ColumnType::Float64),
        Kind::Utf8(_) => Ok(ColumnType::Utf8),
        Kind::Binary(_) => Ok(ColumnType::Binary),
        Kind::Timestamp(_) => Ok(ColumnType::Timestamp),
        Kind::Id(_) => Ok(ColumnType::Id),
        Kind::Point(_) => Ok(ColumnType::Point),
        Kind::Geometry(_) => Ok(ColumnType::Geometry),
        Kind::Decimal(digits) => match digits.scale {
            None => Err(NO_SCALE),
            Some(scale) => match decimal_digits(digits.precision, scale) {
                Some((precision, scale)) => Ok(ColumnType::Decimal { precision, scale }),
                None => Err(NO_DECIMAL),
            },
        },
        Kind::VectorDims(width) => {
            if *width > u16::MAX as u32 { return Err(NO_WIDTH); }
            Ok(ColumnType::Vector { dims: *width as u16 })
        }
        Kind::List(item) => match column_type_said(&**item) {
            Ok(of) => Ok(ColumnType::List(Box::new(of))),
            Err(lack) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|ty: ColumnType| counted(ty) implies !#[trigger] says(*message, ty) by {
                        if let ColumnType::List(of) = ty {
                            assert(counted(*of));
                            assert(!says(**item, *of));
                        }
                    }
                }
                Err(lack)
            }
        },
        Kind::Struct(fields) => match field_types_said(&fields.fields) {
            Ok(of) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert forall|i: int| 0 <= i < fields.fields.len() implies field_says(#[trigger] fields.fields[i], of[i]) by {}
                }
                Ok(ColumnType::Struct(of))
            }
            Err(lack) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    let i = choose|i: int| 0 <= i < fields.fields.len() && field_says_nothing(#[trigger] fields.fields[i]);
                    assert forall|ty: ColumnType| counted(ty) implies !#[trigger] says(*message, ty) by {
                        if let ColumnType::Struct(of) = ty {
                            if says(*message, ty) {
                                assert(counted(of[i].ty));
                                assert(field_says(fields.fields[i], of[i]));
                            }
                        }
                    }
                }
                Err(lack)
            }
        },
    }
}

/// The fields that stored ones mean, each in its place. It refuses where one of them means nothing.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out matches Ok(of) ==> of.len() == fields.len()
            && forall|i: int| 0 <= i < of.len() ==> field_says(fields[i], #[trigger] of[i]) && counted(of[i].ty),
        out is Err ==> exists|i: int| 0 <= i < fields.len() && field_says_nothing(#[trigger] fields[i]),
    decreases *fields,
))]
fn field_types_said(fields: &Vec<TypedFieldType>) -> Result<Vec<FieldType>, &'static str> {
    let mut of: Vec<FieldType> = Vec::with_capacity(fields.len());
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= fields.len(),
            of.len() == at,
            forall|i: int| 0 <= i < at ==> field_says(fields[i], #[trigger] of[i]) && counted(of[i].ty),
        decreases fields.len() - at,
    ))]
    while at < fields.len() {
        let field = &fields[at];
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(decreases_to!(*fields => fields[at as int])); }
        match field_type_said(field) {
            Ok(field) => of.push(field),
            Err(lack) => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { assert(field_says_nothing(fields[at as int])); }
                return Err(lack);
            }
        }
        at += 1;
    }
    Ok(of)
}

/// The field that a stored one means. It lacks its name first, then its type, then whether it may be null.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out matches Ok(field) ==> field_says(*message, field) && counted(field.ty),
        out is Err ==> field_says_nothing(*message),
    decreases *message,
))]
fn field_type_said(message: &TypedFieldType) -> Result<FieldType, &'static str> {
    let name = match &message.name { Some(name) => name.clone(), None => return Err(NO_NAME) };
    let ty = match &message.column_type {
        Some(ty) => match column_type_said(ty) { Ok(ty) => ty, Err(lack) => return Err(lack) },
        None => return Err(NO_TYPE),
    };
    match message.nullable {
        Some(nullable) => Ok(FieldType { name, ty, nullable }),
        None => Err(NO_NULLABILITY),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(name: &str, ty: ColumnType) -> FieldType { FieldType { name: name.into(), ty, nullable: true } }

    #[test]
    fn a_type_within_a_type_comes_back_and_a_refused_one_says_what_it_lacks() {
        let within = ColumnType::Struct(vec![
            field("amount", ColumnType::Decimal { precision: 12, scale: 2 }),
            field("near", ColumnType::List(Box::new(ColumnType::Vector { dims: 3 }))),
        ]);
        let stored = column_type(&within);
        assert_eq!(column_type_said(&stored), Ok(within));

        let refused = |spoil: fn(&mut TypedFieldType)| {
            let mut stored = stored.clone();
            let Some(Kind::Struct(fields)) = &mut stored.kind else { panic!("a struct is stored as one") };
            spoil(&mut fields.fields[1]);
            column_type_said(&stored).unwrap_err()
        };
        assert_eq!(refused(|field| field.name = None), NO_NAME);
        assert_eq!(refused(|field| field.column_type = None), NO_TYPE);
        assert_eq!(refused(|field| field.nullable = None), NO_NULLABILITY);
        assert_eq!(refused(|field| field.column_type = Some(TypedColumnType { kind: None })), NO_KIND);
        assert_eq!(refused(|field| field.column_type = Some(TypedColumnType { kind: Some(Kind::VectorDims(1 << 16)) })), NO_WIDTH);
        assert_eq!(refused(|field| {
            field.column_type = Some(TypedColumnType { kind: Some(Kind::Decimal(Decimal { precision: 39, scale: Some(0) })) });
        }), NO_DECIMAL);
        assert_eq!(refused(|field| {
            field.column_type = Some(TypedColumnType { kind: Some(Kind::Decimal(Decimal { precision: 12, scale: None })) });
        }), NO_SCALE);
    }
}
