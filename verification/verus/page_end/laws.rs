// What a caller of the log may conclude from a page that ends early (`rtdb_log::segment_log::SegmentLog::page`).
use crate::page_step::{after, release, After, Row, Step};
use vstd::prelude::*;

verus! {

/// How a page ends after its rows: with how many of them released, or past how many of them that are gone.
pub enum Page {
    Rows(usize),
    Trimmed(usize),
    Refused,
}

/// A page is a prefix of its rows, all of them open. It is shorter than its rows only before one that did not open, and it
/// is empty only when there was no row. A first row that is gone is told, with every gone row right after it and no other.
pub fn a_short_page_hides_no_row(rows: &[Row]) -> (out: Page)
    ensures
        out matches Page::Rows(taken) ==> {
            &&& taken <= rows@.len()
            &&& forall|i: int| 0 <= i < taken ==> #[trigger] rows@[i] is Open
            &&& taken < rows@.len() ==> !(rows@[taken as int] is Open)
            &&& taken == 0 ==> rows@.len() == 0
        },
        out matches Page::Trimmed(passed) ==> {
            &&& 0 < passed <= rows@.len()
            &&& forall|i: int| 0 <= i < passed ==> #[trigger] rows@[i] is Gone
            &&& passed < rows@.len() ==> !(rows@[passed as int] is Gone)
        },
        rows@.len() > 0 && rows@[0] is Gone ==> out is Trimmed,
{
    let mut at = 0usize;
    let mut passed = false;
    while at < rows.len()
        invariant
            at <= rows@.len(),
            passed ==> at > 0,
            passed ==> forall|i: int| 0 <= i < at ==> #[trigger] rows@[i] is Gone,
            !passed ==> forall|i: int| 0 <= i < at ==> #[trigger] rows@[i] is Open,
        decreases rows@.len() - at,
    {
        match release(passed || at == 0, passed, rows[at]) {
            Step::Take => {}
            Step::Pass => { passed = true; }
            Step::Stop => {
                assert(at > 0 && !passed ==> rows@[0] is Open);
                return if passed { Page::Trimmed(at) } else { Page::Rows(at) };
            }
            Step::Refuse => {
                assert(at > 0 && !passed ==> rows@[0] is Open);
                return Page::Refused;
            }
        }
        at = at + 1;
    }
    assert(at > 0 && !passed ==> rows@[0] is Open);
    if passed { Page::Trimmed(at) } else { Page::Rows(at) }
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
