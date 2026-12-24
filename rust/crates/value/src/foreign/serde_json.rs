//! The types of `serde_json` that a checked definition holds: that they exist, and nothing else.

use vstd::prelude::*;

verus! {

#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ForeignValue(::serde_json::Value);

}
