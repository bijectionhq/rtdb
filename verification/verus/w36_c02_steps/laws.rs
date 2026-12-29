//! Composition law for joining SQL statements under the same binding.

use crate::{scheduled_operation_step};
use vstd::prelude::*;

verus! {

/// An equal text under another binding never joins.
proof fn no_statement_joins_across_bindings(same_text: bool)
    ensures !scheduled_operation_step::one_statement(same_text, false),
{
}

}
