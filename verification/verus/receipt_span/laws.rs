// A receipt read at an older position, moved over the writes since.
use crate::receipt_span::Examined;
use vstd::prelude::*;

verus! {

/// One write, as the reader of one receipt sees it.
struct Written {
    pub at: u64,
    /// It may have changed any receipt.
    pub any: bool,
    /// It names the receipt.
    pub names: bool,
}

spec fn touches(write: Written) -> bool { write.any || write.names }

/// `examined` and `newest` tell of every write in `writes`.
spec fn tells(examined: Examined, newest: Option<u64>, writes: Seq<Written>) -> bool {
    forall|i: int| 0 <= i < writes.len() ==> {
        &&& (#[trigger] writes[i]).any ==> writes[i].at <= examined.any
        &&& writes[i].names ==> (newest matches Some(at) && writes[i].at <= at)
    }
}

/// A read that moves forward passes no write that touched the receipt, so a retry whose first copy was applied is never
/// told that there is no receipt.
fn a_read_that_moves_passes_no_write_of_its_receipt(
    examined: Examined, read_at: u64, newest: Option<u64>, writes: Ghost<Seq<Written>>,
) -> (moves: bool)
    requires tells(examined, newest, writes@),
    ensures moves ==> forall|i: int| 0 <= i < writes@.len() && read_at < (#[trigger] writes@[i]).at ==> !touches(writes@[i]),
{
    examined.untouched(read_at, newest)
}

/// A read below the first write that was looked at stays where it is.
fn a_read_below_the_examined_writes_stays(examined: Examined, read_at: u64, newest: Option<u64>) -> (moves: bool)
    requires read_at < examined.from,
    ensures !moves,
{
    examined.untouched(read_at, newest)
}

}
