// The evidence of a recorded receipt (RTDB `System.Multi.SuccessionTokens`).
// `log/src/seat/owed.rs` counts what a seat still owes its reader. `World` is what the counts are about: the rows the
// history holds from the seat's segments and their predecessor, and the appends whose reply is not judged. `tracks` ties
// the two, and each law below keeps it over one thing that can happen to a seat. A withdrawal and a failed replay change
// neither side, so they keep it as it is. `covered_prefix` is what the seat's lent word (`OwedRows::lend`) says of the rows.
//
// Premises, each a named contract where the reply crosses the network (`log/src/seat.rs`): a verified acknowledgement ends
// at the last row of its append; a definite refusal other than an equivocation stored nothing (`reply_of`); after a roll or
// a resumption the history of the seat's segments ends at the settled end (Logkeeper `InstalledCut`, `LiveSettlement`).
use crate::owed::{NoneOwedNow, Owed, OwedRows, Reply, replied, sent, settled};
use crate::confirm_step::ReadThrough;
use crate::ends::FreshEnd;
use crate::owned::HeadOwnedNow;
use crate::receipt_evidence::{ReceiptsNow, Prefix, Recorded};
use crate::coord::DatabaseId;
use crate::mode::{ServesNow, WriterMode};
use crate::line::Lsn;
use vstd::prelude::*;

verus! {

/// `rows` holds each row with the append that sent it. `open` holds the last position of each append in flight.
pub(crate) ghost struct World {
    pub rows: Set<(int, nat)>,
    pub open: Map<int, nat>,
}

/// Every row is at or below the known end, or belongs to an append in flight, unless the seat says it does not know.
pub(crate) open spec fn tracks(owed: Owed, w: World) -> bool {
    &&& owed.2 || owed.1 as nat == w.open.dom().len()
    &&& owed.2 || forall|r: (int, nat)| #[trigger] w.rows.contains(r) ==>
        r.1 <= owed.0 || (w.open.dom().contains(r.0) && r.1 <= w.open[r.0])
}

pub(crate) open spec fn claimed(w: World, id: int, last: nat) -> World {
    World { rows: w.rows, open: w.open.insert(id, last) }
}

pub(crate) open spec fn landed(w: World, id: int, at: nat) -> World {
    World { rows: w.rows.insert((id, at)), open: w.open }
}

pub(crate) open spec fn closed_append(w: World, id: int) -> World {
    World { rows: w.rows, open: w.open.remove(id) }
}

/// A settled history: nothing in flight, and no row past its end.
pub(crate) open spec fn ends(w: World, end: nat) -> bool {
    &&& w.open == Map::<int, nat>::empty()
    &&& forall|r: (int, nat)| #[trigger] w.rows.contains(r) ==> r.1 <= end
}

/// A new seat, over a predecessor that ends at `end`.
pub(crate) proof fn opening_tracks(end: u64, w: World)
    requires ends(w, end as nat),
    ensures tracks((end, 0u64, false), w),
{
    assert(w.open.dom() =~= Set::<int>::empty());
}

/// A seat without a capability tracks whatever its segment's writer does.
pub(crate) proof fn foreign_tracks(w: World)
    ensures tracks((0u64, 0u64, true), w),
{
}

pub(crate) proof fn send_tracks(owed: Owed, w: World, id: int, last: nat)
    requires tracks(owed, w), !w.open.dom().contains(id),
        forall|at: nat| !w.rows.contains((id, at)),
    ensures tracks(sent(owed), claimed(w, id, last)),
{
    let next = claimed(w, id, last);
    assert(next.open.dom() =~= w.open.dom().insert(id));
    assert forall|r: (int, nat)| #[trigger] next.rows.contains(r) implies
        sent(owed).2 || r.1 <= sent(owed).0 || (next.open.dom().contains(r.0) && r.1 <= next.open[r.0])
    by {
        assert(w.rows.contains(r));
        assert(w.rows.contains((r.0, r.1)));
        assert(r.0 != id);
    }
}

/// A row can land at any moment while its append is in flight, before the seat learns of it.
pub(crate) proof fn landing_tracks(owed: Owed, w: World, id: int, at: nat)
    requires tracks(owed, w), w.open.dom().contains(id), at <= w.open[id],
    ensures tracks(owed, landed(w, id, at)),
{
}

pub(crate) proof fn stored_tracks(owed: Owed, w: World, id: int, last: u64)
    requires tracks(owed, w), w.open.dom().contains(id), w.open[id] == last,
    ensures tracks(replied(owed, Reply::Stored(last)), closed_append(w, id)),
{
    closing(owed, w, id);
}

/// The premise is `reply_of`: a refused append stored no row.
pub(crate) proof fn refused_tracks(owed: Owed, w: World, id: int)
    requires tracks(owed, w), w.open.dom().contains(id),
        forall|at: nat| !w.rows.contains((id, at)),
    ensures tracks(replied(owed, Reply::Refused), closed_append(w, id)),
{
    closing(owed, w, id);
    let next = closed_append(w, id);
    assert forall|r: (int, nat)| #[trigger] next.rows.contains(r) implies
        owed.2 || r.1 <= owed.0 || (next.open.dom().contains(r.0) && r.1 <= next.open[r.0])
    by {
        assert(w.rows.contains((r.0, r.1)));
        assert(r.0 != id);
    }
}

/// A lost append needs no premise: its rows may be there, and the seat stops answering.
pub(crate) proof fn lost_tracks(owed: Owed, w: World, id: int)
    requires tracks(owed, w), w.open.dom().contains(id),
    ensures tracks(replied(owed, Reply::Lost), closed_append(w, id)),
{
    closing(owed, w, id);
}

proof fn closing(owed: Owed, w: World, id: int)
    requires tracks(owed, w), w.open.dom().contains(id),
    ensures
        closed_append(w, id).open.dom() == w.open.dom().remove(id),
        w.open.dom().remove(id).len() + 1 == w.open.dom().len(),
        owed.2 || owed.1 > 0,
{
    assert(closed_append(w, id).open.dom() =~= w.open.dom().remove(id));
}

/// A roll and a resumption alike, under the exclusive capability. `after` is the history they leave.
pub(crate) proof fn settle_tracks(owed: Owed, after: World, end: u64)
    requires ends(after, end as nat),
    ensures tracks(settled(owed, end), after),
{
    assert(after.open.dom() =~= Set::<int>::empty());
}

/// **A seat that owes nothing above a prefix has no row there.**
pub(crate) fn covered_prefix(seat: &OwedRows, head: u64, Ghost(w): Ghost<World>) -> (covered: bool)
    requires tracks(seat.owed(), w),
    ensures covered ==> forall|r: (int, nat)| #[trigger] w.rows.contains(r) ==> r.1 <= head,
{
    let covered = seat.none_above(head);
    proof {
        if covered {
            assert(w.open.dom().len() == 0);
            assert forall|id: int| !w.open.dom().contains(id) by {
                if w.open.dom().contains(id) {
                    assert(w.open.dom().remove(id).len() + 1 == w.open.dom().len());
                }
            }
        }
    }
    covered
}

/// **The unfinished replay.** A new seat whose prefix is behind the predecessor's end forms no evidence.
pub(crate) fn unfinished_replay_has_no_evidence(database: DatabaseId, end: u64, applied: u64)
    requires applied < end,
{
    let seat = OwedRows::opened(database, end);
    let owed = seat.lend(applied);
    if let Some(head) = HeadOwnedNow::judged(database, true) {
        let token = ReceiptsNow::of_owner(&head, None, owed.as_ref(), Prefix::of(database, Lsn(applied)));
        assert(token is None);
    }
}

/// **The reader's seat** never gives evidence by itself, whatever it applied.
pub(crate) fn foreign_seat_has_no_evidence(database: DatabaseId, applied: u64) {
    let seat = OwedRows::foreign(database);
    let owed = seat.lend(applied);
    if let Some(head) = HeadOwnedNow::judged(database, true) {
        let token = ReceiptsNow::of_owner(&head, None, owed.as_ref(), Prefix::of(database, Lsn(applied)));
        assert(token is None);
    }
}

/// **The lost append.** It ends the evidence at every position until a settled end, and then below that end.
pub(crate) fn lost_append_has_no_evidence_until_it_is_applied(database: DatabaseId, start: u64, end: u64, applied: u64)
    requires applied < end,
{
    let mut seat = OwedRows::opened(database, start);
    seat.send();
    seat.reply(Reply::Lost);
    let lost = seat.none_above(u64::MAX);
    assert(!lost);
    seat.settle(end);
    let settled = seat.none_above(applied);
    assert(!settled);
}

/// A receipt opens only for the owner of the head, only when a writer serves that database or its prefix is covered, and
/// only with the evidence of the prefix it was read from: the same database at the same position. What opens is the receipt
/// that was read.
pub(crate) fn opened_receipt<T>(
    head: &HeadOwnedNow, serves: Option<&ServesNow<'_>>, owed: Option<&NoneOwedNow>, applied: Prefix, read: Prefix, receipt: T,
) -> (out: Option<T>)
    ensures
        out is Some ==> head.owner_of() == applied.database && read == applied
            && ((serves matches Some(now) && now.owner() == applied.database)
                || (owed matches Some(word) && word.owner() == applied.database && word.above() <= applied.applied.0)),
        out matches Some(found) ==> found == receipt,
{
    let recorded = Recorded::at(read, receipt);
    match ReceiptsNow::of_owner(head, serves, owed, applied) {
        Some(current) => recorded.open(&current),
        None => None,
    }
}

/// A round or a read that found the log past the prefix, or a register that settles another position, opens nothing.
pub(crate) fn stale_prefix_opens_nothing(database: DatabaseId, end: &FreshEnd, read: &ReadThrough, through: u64, applied: u64)
    requires applied < end.at(), applied < read.at(), applied < through,
{
    let behind = ReceiptsNow::of_log(end, Prefix::of(database, Lsn(applied)));
    let unread = ReceiptsNow::of_read(read, Prefix::of(database, Lsn(applied)));
    let moved = ReceiptsNow::of_settled(Lsn(through), Prefix::of(database, Lsn(applied)));
    assert(behind is None && unread is None && moved is None);
}

/// **Another database.** The owner of one database's head opens nothing read from another, at the same position too, and
/// forms no evidence for the other.
pub(crate) fn foreign_database_opens_nothing<T>(
    mine: DatabaseId, other: DatabaseId, serves: &ServesNow<'_>, applied: u64, receipt: T,
)
    requires mine != other,
{
    let read = Prefix::of(other, Lsn(applied));
    let taken = Prefix::of(mine, Lsn(applied));
    assert(read != taken);
    if let Some(head) = HeadOwnedNow::judged(mine, true) {
        if let Some(current) = ReceiptsNow::of_owner(&head, Some(serves), None, taken) {
            let opened = Recorded::at(read, receipt).open(&current);
            assert(opened is None);
        }
        let borrowed = ReceiptsNow::of_owner(&head, Some(serves), None, read);
        assert(borrowed is None);
    }
}

/// **Another database's writer.** Neither the word that a writer serves one database nor the word of its seat is a
/// ground for another database, though the head is owned.
pub(crate) fn another_databases_writer_gives_no_ground(
    head: &HeadOwnedNow, serves: &ServesNow<'_>, word: &NoneOwedNow, applied: Prefix,
)
    requires
        serves.owner() != applied.database,
        word.owner() != applied.database,
{
    let taken = ReceiptsNow::of_owner(head, Some(serves), Some(word), applied);
    assert(taken is None);
}

/// **The recovering writer.** Its mode lends no word, so the owned head alone gives no evidence, whatever token the writer
/// served by before.
pub(crate) fn a_recovering_writer_gives_no_ground(head: &HeadOwnedNow, mode: &WriterMode, applied: Prefix)
    requires mode is Recovering,
{
    let serves = mode.serves_now();
    let taken = ReceiptsNow::of_owner(head, serves.as_ref(), None, applied);
    assert(taken is None);
}

}
