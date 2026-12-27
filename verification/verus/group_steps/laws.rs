//! What a grouped constraint may take from the count that it reads.

use crate::{group_steps::{count_at, merge, total, Step}, timestamp::Timestamp};
use crate::name_parts;
use vstd::prelude::*;

verus! {

/// M59. Looking up the table of a key always gives its original names, whatever the remaining fields.
fn count_table_round_trip(schema: &[u8], table: &[u8], rule: &[u8], group: &[u8; 32], epoch: u64) {
    let _ = (schema.len(), table.len());
    let id = name_parts::count_id(schema, table, rule, group, epoch);
    let read = name_parts::schema_and_table(id.as_slice());
    let ghost tail = name_parts::suffix(rule@, group@, epoch);
    assert(id@ == name_parts::named(schema@, table@, tail));
    assert(read matches Some((left, right)) && left@ == schema@ && right@ == table@);
}

/// GROUP-STEPS-1: the count a merge returns answers at every instant from its floor on with the sum of the two that went in.
/// So a constraint judged at the head or later sees each row once, whichever commits were merged before.
fn a_merged_count_answers_for_both(left: &[Step], right: &[Step], floor: Timestamp, at: Timestamp)
    requires floor.0 <= at.0,
{
    if let Some(merged) = merge(left, right, floor) {
        let count = count_at(merged.as_slice(), at);
        assert(count == total(left@, at.0 as int) + total(right@, at.0 as int));
    }
}

}
