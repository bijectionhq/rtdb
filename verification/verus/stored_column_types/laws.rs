// What a reader of a stored column type learns of the type that was written.
//
// Left open: `typed.rs` refuses a column whose type is left out, and turns a lack into the refusal of a record.

use crate::column_types::*;
use rtdb_tx_contract::proto::{typed_column_type::Kind, TypedColumnType};
use rtdb_schema::model::ColumnType;
use vstd::prelude::*;

verus! {

/// Two types that a program cannot tell apart: the same down to the fields within them, each under its name.
#[verifier::opaque]
pub open spec fn alike(a: ColumnType, b: ColumnType) -> bool
    decreases a,
{
    match (a, b) {
        (ColumnType::List(x), ColumnType::List(y)) => alike(*x, *y),
        (ColumnType::Struct(x), ColumnType::Struct(y)) => {
            &&& x.len() == y.len()
            &&& forall|i: int| 0 <= i < x.len() ==> {
                &&& (#[trigger] x[i]).name == y[i].name
                &&& x[i].nullable == y[i].nullable
                &&& alike(x[i].ty, y[i].ty)
            }
        },
        _ => a == b,
    }
}

/// A stored type means one type.
pub(crate) proof fn a_stored_type_means_one(message: TypedColumnType, a: ColumnType, b: ColumnType)
    requires says(message, a), says(message, b),
    ensures alike(a, b),
    decreases message,
{
    reveal(says);
    reveal_with_fuel(alike, 1);
    match (message.kind, a, b) {
        (Some(Kind::List(item)), ColumnType::List(x), ColumnType::List(y)) => {
            a_stored_type_means_one(*item, *x, *y);
        },
        (Some(Kind::Struct(fields)), ColumnType::Struct(x), ColumnType::Struct(y)) => {
            assert forall|i: int| 0 <= i < x.len() implies {
                &&& (#[trigger] x[i]).name == y[i].name
                &&& x[i].nullable == y[i].nullable
                &&& alike(x[i].ty, y[i].ty)
            } by {
                let field = fields.fields[i];
                assert(says(field.column_type->0, x[i].ty) && says(field.column_type->0, y[i].ty));
                a_stored_type_means_one(field.column_type->0, x[i].ty, y[i].ty);
            }
        },
        _ => {},
    }
}

/// A type whose decimals have digits that a column may have is read as it was written, and never refused.
pub(crate) fn a_column_type_comes_back(ty: &ColumnType) -> (out: Option<ColumnType>)
    requires counted(*ty),
    ensures out matches Some(read) && alike(*ty, read),
{
    let stored = column_type(ty);
    match column_type_said(&stored) {
        Ok(read) => {
            proof { a_stored_type_means_one(stored, *ty, read); }
            Some(read)
        },
        Err(_) => None,
    }
}

}
