// What a table that passes for a typed one has.
//
// Left open: `TableName::new` builds a name only where `typed_table` says so.

use crate::table_names::typed_table;
use vstd::{prelude::*, utf8::encode_utf8};

verus! {

/// The name of a typed table is never empty, so `schema.name` always has both of its parts.
pub(crate) fn a_typed_table_has_a_name(schema: &str, name: &str) -> (out: bool)
    ensures out ==> encode_utf8(name@).len() > 0,
{
    typed_table(schema, name)
}

}
