//! The type of `uuid` that a checked definition holds: that it exists, and nothing else. It says nothing of its bytes, of
//! equality or of order.

use vstd::prelude::*;

verus! {

// TRUST: the type `uuid::Uuid` exists. Nothing is said of its bytes, of equality, of order or of a function.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ForeignUuid(::uuid::Uuid);

}
