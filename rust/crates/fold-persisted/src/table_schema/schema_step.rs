//! Which key types, columns and written types the schema of a table takes.
//!
//! `verification/verus/w22_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::logical::ScalarType;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a schema declaration does with one of its fields.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Field {
    /// The key, which stands beside the columns.
    Key,
    /// A name that RTDB maintains itself.
    Reserved,
    /// A column that keeps its type.
    Kept,
    /// A column that would change its type.
    Changed,
    Added,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn key_type(ty: ScalarType) -> bool {
    ty is Utf8 || ty is Keyword || ty is I64 || ty is Uuid
}

/// Every value of `observed` is one of the key type `key`, though the two differ in width.
pub open spec fn widens(observed: ScalarType, key: ScalarType) -> bool {
    key is I64 && (observed is I8 || observed is I16 || observed is I32 || observed is I64)
}

pub open spec fn field_of(key: bool, temporal: bool, prior: Option<bool>) -> Field {
    if key { Field::Key }
    else if temporal { Field::Reserved }
    else {
        match prior {
            None => Field::Added,
            Some(true) => Field::Kept,
            Some(false) => Field::Changed,
        }
    }
}

}

/// Whether a table may declare its `_id` with this type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> key_type(*ty)))]
pub(crate) fn is_key_type(ty: &ScalarType) -> bool {
    matches!(ty, ScalarType::Utf8 | ScalarType::Keyword | ScalarType::I64 | ScalarType::Uuid)
}

/// Whether an integer that was written stands for an `Int64` key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> widens(*observed, *key)))]
pub(crate) fn widens_to_key(observed: &ScalarType, key: &ScalarType) -> bool {
    matches!(key, ScalarType::I64)
        && matches!(observed, ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64)
}

/// Whether a written `_id` of type `observed` conforms to the declared key. `same` says that the two types are equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same || widens(*observed, *key)))]
pub(crate) fn admits_key(observed: &ScalarType, key: &ScalarType, same: bool) -> bool {
    same || widens_to_key(observed, key)
}

/// What a declaration does with a field. `prior` says whether the column stands already, and then whether its type is the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == field_of(key, temporal, prior)))]
pub(crate) fn declared_field(key: bool, temporal: bool, prior: Option<bool>) -> Field {
    if key {
        Field::Key
    } else if temporal {
        Field::Reserved
    } else {
        match prior {
            None => Field::Added,
            Some(true) => Field::Kept,
            Some(false) => Field::Changed,
        }
    }
}

/// Whether what was written conforms. `None` is an open table or a null, which nothing is compared with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> compared != Some(false)))]
pub(crate) fn conforms(compared: Option<bool>) -> bool {
    match compared {
        Some(equal) => equal,
        None => true,
    }
}

/// Whether RTDB wrote the column itself, so that no declaration speaks of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> temporal || row_identity))]
pub(crate) fn is_maintained(temporal: bool, row_identity: bool) -> bool { temporal || row_identity }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_key { Some(prior) } else { None },
))]
pub(super) fn redeclaration<T>(prior: T, same_key: bool) -> Option<T> {
    if same_key { Some(prior) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> null || scalar == Some(true),
))]
pub(super) fn key_leg(null: bool, scalar: Option<bool>) -> bool {
    null || matches!(scalar, Some(true))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn key_changes_and_non_scalar_legs_are_refused() {
    assert_eq!(redeclaration(7, true), Some(7));
    assert_eq!(redeclaration(7, false), None);
    assert!(key_leg(true, None));
    assert!(key_leg(false, Some(true)));
    assert!(!key_leg(false, None));
    assert!(!key_leg(false, Some(false)));
}
