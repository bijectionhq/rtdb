// Pages of a native query join without a gap or a repeated row, however the answer is cut into batches.
use crate::page_cut::{PageCut, page_cut};
use vstd::prelude::*;

verus! {

/// The rows that a page starting at `offset` still passes over once `seen` rows of the answer went by.
spec fn to_skip(offset: int, seen: int) -> int {
    if seen < offset { offset - seen } else { 0 }
}

/// The rows that it sent by then.
spec fn sent(offset: int, limit: int, seen: int) -> int {
    if seen <= offset { 0 } else if seen - offset <= limit { seen - offset } else { limit }
}

/// A run whose first rows are the ones already sent goes on with them: the pages together are the answer of that run, so no row
/// of it is repeated or lost, whatever the runs before it answered.
proof fn pages_are_one_answer<Row>(sent: Seq<Row>, answer: Seq<Row>, end: int)
    requires sent.len() <= end <= answer.len(), answer.take(sent.len() as int) == sent,
    ensures sent + answer.subrange(sent.len() as int, end) == answer.take(end),
{
    assert forall|i: int| 0 <= i < sent.len() implies sent[i] == answer[i] by {
        assert(answer.take(sent.len() as int)[i] == answer[i]);
    }
    assert(sent + answer.subrange(sent.len() as int, end) =~= answer.take(end));
}

/// After `seen` rows of the answer, the next batch gives the page the row that follows the last one it sent, and leaves the
/// page as if both batches were one. The page ends with a continuation exactly when a row lies past its end, and that
/// continuation, `offset` plus the rows sent, names that row. Before a later page sends a row, all rows sent earlier went by.
fn a_batch_continues_the_page(offset: u64, limit: u64, seen: Ghost<int>, rows: u64, skip: u64, remaining: u64)
    requires
        0 <= seen@ <= offset + limit,
        skip == to_skip(offset as int, seen@),
        remaining == limit - sent(offset as int, limit as int, seen@),
{
    let out = page_cut(rows, skip, remaining);
    assert(out.take > 0 ==> seen@ + out.discard == offset + sent(offset as int, limit as int, seen@));
    assert(skip - out.discard == to_skip(offset as int, seen@ + rows));
    assert(remaining - out.take == limit - sent(offset as int, limit as int, seen@ + rows));
    assert(out.arrives <==> seen@ < offset <= seen@ + rows);
    assert(out.take > 0 && offset > 0 ==> out.arrives || offset <= seen@);
    assert(out.more <==> seen@ + rows > offset + limit);
    assert(out.more ==> sent(offset as int, limit as int, seen@ + rows) == limit);
}

}
