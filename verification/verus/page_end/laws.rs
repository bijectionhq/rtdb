// What a caller of the log may conclude from a page that ends early (`rtdb_log::segment_log::SegmentLog::page`).
use crate::page_step::{after, release, After, Row, Step};
use vstd::prelude::*;

verus! {

/// How a page ends after its rows: with how many of them, and whether it says that the first row is gone.
pub enum Page {
    Rows(usize),
    Trimmed,
    Refused,
}

/// A page is a prefix of its rows, all of them open. It is shorter than its rows only before one that did not open, and it
/// is empty only when there was no row. A first row that is gone is told as gone.
pub fn a_short_page_hides_no_row(rows: &[Row]) -> (out: Page)
    ensures
        out matches Page::Rows(taken) ==> {
            &&& taken <= rows@.len()
            &&& forall|i: int| 0 <= i < taken ==> #[trigger] rows@[i] is Open
            &&& taken < rows@.len() ==> !(rows@[taken as int] is Open)
            &&& taken == 0 ==> rows@.len() == 0
        },
        out is Trimmed <==> rows@.len() > 0 && rows@[0] is Gone,
{
    let mut taken = 0usize;
    while taken < rows.len()
        invariant
            taken <= rows@.len(),
            forall|i: int| 0 <= i < taken ==> #[trigger] rows@[i] is Open,
        decreases rows@.len() - taken,
    {
        match release(taken == 0, rows[taken]) {
            Step::Take => {}
            Step::Stop => {
                assert(rows@[0] is Open);
                return Page::Rows(taken);
            }
            Step::Trimmed => return Page::Trimmed,
            Step::Refuse => {
                assert(taken > 0 ==> rows@[0] is Open);
                return Page::Refused;
            }
        }
        taken = taken + 1;
    }
    assert(rows@.len() > 0 ==> rows@[0] is Open);
    Page::Rows(taken)
}

/// Where the quorum shows a commit past the cursor, a caller never reads "nothing more".
pub fn a_committed_record_is_never_quiet(applied: u64, head: u64, empty: bool) -> (quiet: bool)
    requires applied < head,
    ensures !quiet,
{
    match after(applied, head, empty) {
        After::Quiet(_) => true,
        After::News(_) | After::Unread => false,
    }
}

}
