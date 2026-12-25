// What a reader of an event page relies on once its schema has passed.

use crate::column_type::ColumnKind;
use crate::event_columns::{fits, is_place, is_there, places, settled, EventColumn, Head, Widths};
use vstd::prelude::*;

verus! {

/// EVENT-COLUMNS-2: a page that passes has its times in microseconds, and entity keys only beside commit positions that are
/// never null.
fn a_page_that_passes_can_be_read(heads: &[Head], widths: Widths) -> (out: bool)
    ensures
        out ==> exists|at: usize| #[trigger] is_place(heads@, EventColumn::SystemFrom, Some(at))
            && (heads@[at as int].kind matches Some(ColumnKind::Timestamp { unit, .. }) && unit is Microsecond),
        out && is_there(heads@, EventColumn::EntityKey) ==> exists|at: usize|
            #[trigger] is_place(heads@, EventColumn::CommitPosition, Some(at)) && !heads@[at as int].nullable,
{
    match places(heads, widths) {
        Ok(found) => {
            proof {
                assert(is_place(heads@, EventColumn::SystemFrom, found.at(EventColumn::SystemFrom)));
                assert(settled(heads@, widths, EventColumn::SystemFrom));
                assert(fits(heads@[found.system_from as int], widths));
                if is_there(heads@, EventColumn::EntityKey) {
                    assert(is_place(heads@, EventColumn::CommitPosition, found.at(EventColumn::CommitPosition)));
                    assert(settled(heads@, widths, EventColumn::CommitPosition));
                    if let Some(at) = found.commit_positions { assert(fits(heads@[at as int], widths)); }
                }
            }
            true
        }
        Err(_) => false,
    }
}

}
