//! The type of `uuid` that a checked definition holds: that it exists, and nothing else. It says nothing of its bytes, of
//! equality or of order.

use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ForeignUuid(::uuid::Uuid);

}
