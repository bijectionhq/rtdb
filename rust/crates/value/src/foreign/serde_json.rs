//! The types of `serde_json` that a checked definition holds: that they exist, and nothing else.

use vstd::prelude::*;

verus! {

// TRUST: the type `serde_json::Value` exists. Nothing is said of a field, of equality, of order or of a function.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ForeignValue(::serde_json::Value);

}
