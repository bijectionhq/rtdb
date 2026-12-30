// Context entries cross this boundary without any inspection of JSON.
#[vstd::prelude::verus_verify]
#[derive(Debug, PartialEq, Eq)]
pub struct Value(Vec<u8>);
