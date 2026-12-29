// One basis for all that a client saw of a transaction, and for its commit (`rtdb_session::txn::basis`).
//
// `Txn` is a session's transaction as its shell keeps it. `read` and `write` do with it what the shell does on each answer
// of the production functions. A basis is a number, and the environment gives every fresh one.
use crate::basis::*;
use crate::join::*;
use crate::outcome::Fate;
use crate::settle_step::{Key, Lookup, Original, history_read, settled};
use crate::undecided::{Cause, follows};
use vstd::prelude::*;

verus! {

pub(crate) struct Txn {
    pub stands: Stands,
    /// The basis that the transaction holds, where it holds one.
    pub at: int,
    /// Whether a client saw rows of it.
    pub shown: bool,
}

/// A client saw rows only of a basis that is pinned or confirmed.
pub(crate) open spec fn holds(txn: Txn) -> bool {
    txn.shown ==> txn.stands is Pinned || txn.stands == (Stands::Staged { confirmed: true })
}

pub(crate) open spec fn confirmed(txn: Txn, fresh: int) -> Txn {
    match confirms(txn.stands) {
        Confirm::Open | Confirm::Reopen => Txn { stands: Stands::Staged { confirmed: true }, at: fresh, ..txn },
        Confirm::Stands => txn,
    }
}

/// A read, and the basis it answers at.
pub(crate) open spec fn read(txn: Txn, auto_commit: bool, fresh: int) -> (Txn, Option<int>) {
    match reads_at(txn.stands, auto_commit) {
        ReadAt::Refused => (txn, None),
        ReadAt::Kept => (Txn { shown: true, ..txn }, Some(txn.at)),
        ReadAt::Fixed => (Txn { stands: Stands::Pinned, at: fresh, shown: true }, Some(fresh)),
        ReadAt::Once => (txn, Some(fresh)),
        ReadAt::Staged => {
            let next = confirmed(txn, fresh);
            (Txn { shown: true, ..next }, Some(next.at))
        }
    }
}

pub(crate) struct Write {
    /// The client asks for the written rows.
    pub returning: bool,
    /// The write may draw a value, such as a random number.
    pub draws: bool,
    /// The optimistic basis, and whether it was found confirmed.
    pub optimistic: int,
    pub found_confirmed: bool,
    /// The confirmed basis, if one is taken.
    pub fresh: int,
    /// Whether the write fails at the first basis, and again at a confirmed one.
    pub fails: bool,
    pub fails_again: bool,
}

pub(crate) open spec fn write(txn: Txn, w: Write) -> Txn {
    let begun = match stages(txn.stands) {
        Stage::Begins => Txn { stands: Stands::Unopened { keyed: false }, at: 0, shown: false },
        _ => txn,
    };
    if stages(txn.stands) is ReadOnly {
        txn
    } else if confirmed_first(w.returning, w.draws) {
        let next = confirmed(begun, w.fresh);
        if w.fails { Txn { stands: Stands::Failed, ..next } } else { Txn { shown: next.shown || w.returning, ..next } }
    } else {
        let open = if begun.stands is Unopened {
            Txn { stands: Stands::Staged { confirmed: w.found_confirmed }, at: w.optimistic, ..begun }
        } else {
            begun
        };
        if !w.fails {
            open
        } else if confirms(open.stands) is Reopen && !w.fails_again {
            confirmed(open, w.fresh)
        } else {
            Txn { stands: Stands::Failed, ..open }
        }
    }
}

pub(crate) enum Statement {
    Read { fresh: int },
    Write { write: Write },
}

pub(crate) open spec fn after(txn: Txn, auto_commit: bool, statement: Statement) -> Txn {
    match statement {
        Statement::Read { fresh } => read(txn, auto_commit, fresh).0,
        Statement::Write { write: w } => write(txn, w),
    }
}

#[verifier::opaque]
pub(crate) open spec fn run(txn: Txn, auto_commit: bool, statements: Seq<Statement>) -> Txn
    decreases statements.len(),
{
    if statements.len() == 0 {
        txn
    } else {
        after(run(txn, auto_commit, statements.drop_last()), auto_commit, statements.last())
    }
}

/// One statement keeps the basis that a client saw, unless the transaction fails and is lost.
proof fn a_statement_keeps_the_basis_that_was_shown(txn: Txn, auto_commit: bool, statement: Statement)
    requires holds(txn),
    ensures
        ({
            let next = after(txn, auto_commit, statement);
            next.stands is Failed || holds(next) && (txn.shown ==> next.shown && next.at == txn.at)
        }),
{
}

/// A failed transaction answers no read and takes no write.
proof fn a_failed_transaction_stays_failed(txn: Txn, auto_commit: bool, statement: Statement)
    requires txn.stands is Failed,
    ensures after(txn, auto_commit, statement) == txn,
{
}

/// After a client saw rows, whatever statements follow, the next read answers at the basis of those rows or is refused.
proof fn every_read_answers_at_the_basis_that_was_shown(txn: Txn, auto_commit: bool, statements: Seq<Statement>, fresh: int)
    requires holds(txn), txn.shown,
    ensures
        ({
            let last = run(txn, auto_commit, statements);
            last.stands is Failed || holds(last) && last.shown && last.at == txn.at
        }),
        read(run(txn, auto_commit, statements), auto_commit, fresh).1 matches Some(at) ==> at == txn.at,
    decreases statements.len(),
{
    reveal(run);
    if statements.len() > 0 {
        let before = run(txn, auto_commit, statements.drop_last());
        every_read_answers_at_the_basis_that_was_shown(txn, auto_commit, statements.drop_last(), fresh);
        if before.stands is Failed {
            a_failed_transaction_stays_failed(before, auto_commit, statements.last());
        } else {
            a_statement_keeps_the_basis_that_was_shown(before, auto_commit, statements.last());
        }
    }
}

/// The first read of an open transaction shows it, so the law above holds from there on.
proof fn an_answered_read_in_a_transaction_shows_its_basis(txn: Txn, auto_commit: bool, fresh: int)
    requires !(txn.stands is Idle),
    ensures
        ({
            let (next, answer) = read(txn, auto_commit, fresh);
            answer matches Some(at) ==> next.shown && holds(next) && next.at == at
        }),
{
}

/// A transaction takes new characteristics only while no client saw a row of it, so they never replace a basis that was shown.
proof fn new_characteristics_replace_no_shown_basis(txn: Txn, auto_commit: bool, to: Declares)
    requires holds(txn), shapes(txn.stands, auto_commit, to) is Takes,
    ensures !txn.shown,
{
}

/// The retry key after a change that the transaction takes: a new one, or the one it had. Read-only has none.
pub(crate) open spec fn key_after(key: Option<int>, to: Declares, named: int) -> Option<int> {
    match to {
        Declares::Zone => key,
        Declares::ReadOnly => None,
        Declares::ReadWrite { keyed } => if keyed { Some(named) } else { key },
    }
}

/// A transaction that was declared with a retry key has one until it ends. Only a read-write transaction has a key.
proof fn a_declared_key_is_not_lost(stands: Stands, key: Option<int>, auto_commit: bool, to: Declares, named: int)
    requires
        key is Some,
        stands == (Stands::Unopened { keyed: true }) || stands is Staged || stands is Failed,
        shapes(stands, auto_commit, to) is Takes,
    ensures key_after(key, to, named) is Some,
{
}

/// The commit of a transaction that a client read is judged at the basis that was shown, whatever its resolution came to,
/// and a conflict does not resolve it again.
fn a_shown_basis_judges_the_commit(basis_confirmed: bool, found: Found) {
    let at = judged_at(crate::basis::settled(basis_confirmed, true), found);
    assert(at is Kept);
    let again = resolves_again(true);
    assert(!again);
}

/// RETURNING fixes the basis exactly on success or an earlier read.
/// The answer still carries the original rows or refusal.
fn returning_fixes_the_basis<T, E>(before: bool, answer: Result<T, E>, found: Found)
    -> (out: (Result<T, E>, JudgedAt, bool))
    ensures
        out.0 == answer,
        out.2 <==> !before && answer is Err,
        before || answer is Ok ==> out.1 is Kept,
{
    let mut shown = before;
    let result = record_returning(&mut shown, answer);
    let at = judged_at(crate::basis::settled(false, shown), found);
    (result, at, resolves_again(shown))
}

/// No answer rests on an unconfirmed basis alone: a commit that appends nothing or fails there is resolved again.
fn an_unconfirmed_answer_is_not_given() {
    let nothing = judged_at(crate::basis::settled(false, false), Found::Nothing);
    assert(nothing is Fresh);
    let failed = judged_at(crate::basis::settled(false, false), Found::Failed);
    assert(failed is Fresh);
}

/// LAW: a write that draws is resolved once at the basis it has. A failure of it fails the transaction, and a commit after it
/// is judged at that basis, whatever its resolution came to. So no draw is let go for a better one. A conflict with another
/// writer resolves the whole commit again, and that has no other cause than the other writer.
proof fn a_write_that_draws_is_not_tried_twice(txn: Txn, w: Write, found: Found)
    requires w.draws, !(stages(txn.stands) is ReadOnly),
    ensures
        ({
            let next = write(txn, w);
            &&& w.fails ==> next.stands is Failed
            &&& !w.fails ==> next.stands == (Stands::Staged { confirmed: true }) && judged(true, found) is Kept
        }),
{
}

/// The same for a commit whose operations come together. The shell takes no unconfirmed basis for them.
fn a_commit_that_draws_opens_confirmed(returning: bool, found: Found) {
    let first = opens_confirmed(returning, true);
    assert(first);
    let at = judged_at(crate::basis::settled(first, false), found);
    assert(at is Kept);
}

/// The mark of one database in a session's read floor, after each of its submissions in turn. A submission that failed or
/// whose outcome is unknown gives no position.
pub(crate) open spec fn floor_after(held: Option<u64>, told: Seq<Option<u64>>) -> Option<u64> { raised_by(marks(), held, told) }

/// A read admitted at or past the floor sees the start of the session and every commit that it was told of. That holds for
/// any submissions between them, so also where a later one settles what an earlier one left unknown.
proof fn a_read_past_the_floor_sees_every_told_commit(held: Option<u64>, told: Seq<Option<u64>>, at: Option<u64>)
    requires mark_covers(at, floor_after(held, told)),
    ensures
        mark_covers(at, held),
        forall|i: int| 0 <= i < told.len() ==> mark_covers(at, #[trigger] told[i]),
{
    let floor = floor_after(held, told);
    marks_are_lawful();
    raises_cover(marks(), held, told);
    assert(covers(marks(), at, floor));
    covers_through(marks(), at, floor, held);
    assert forall|i: int| 0 <= i < told.len() implies mark_covers(at, #[trigger] told[i]) by {
        covers_through(marks(), at, floor, told[i]);
    }
}

/// One more submission leaves the floor or raises it, and an unknown outcome leaves it.
fn a_submission_never_lowers_the_floor(held: Option<u64>, position: u64) {
    let unknown = raised(held, None);
    assert(unknown == held);
    let settled = raised(unknown, Some(position));
    assert(mark_covers(settled, held) && mark_covers(settled, Some(position)));
}

/// A failed transaction accepts no work, so what it refuses as a read, a write and a change is never asked of it. The end
/// of a transaction is always accepted.
proof fn a_failed_transaction_accepts_no_work(auto_commit: bool, to: Declares)
    ensures
        forall |by: FailedBy| !(heard(Some(by), Asks::Work) is Accepted) && !(heard(Some(by), Asks::Commit) is Accepted),
        forall |failed: Option<FailedBy>| heard(failed, Asks::End) is Accepted,
        reads_at(Stands::Failed, auto_commit) is Refused,
        stages(Stands::Failed) is ReadOnly,
        !(shapes(Stands::Failed, auto_commit, to) is Takes),
{
}

/// The zone that staged writes were resolved in stays until the transaction ends.
proof fn staged_writes_keep_their_zone(stands: Stands)
    requires stages(stands) is Continues,
    ensures (zone_moved(stands) is Fixed) == (stands is Staged),
{
}

/// The newest rows are read only where the client gave neither a clock, a time nor a token.
proof fn the_newest_rows_need_a_fresh_clock(token: bool, time: bool, clock: bool)
    ensures
        rows_of(token, time, clock) is Newest <==> !token && !time && !clock,
        token ==> rows_of(token, time, clock) is Token,
{
}

/// A key counts as taken only by a definite refusal that names it. A send of unknown fate is never told as a taken key,
/// and is sent again only with the key in doubt. A definite refusal is never sent again.
proof fn an_unknown_send_attests_no_taken_key(fate: Fate, cause: Cause)
    ensures
        follows(fate, cause) is TakenKey <==> fate is Refused && cause is KeyTaken,
        fate is Unknown ==> follows(fate, cause) is Stop || follows(fate, cause) is InDoubt,
        follows(fate, cause) is InDoubt ==> fate is Unknown,
        follows(fate, cause) is Again ==> fate is Transient,
{
}

/// A key that was first used at another birth of its name is free only after a lookup that read the whole history of that
/// birth, from a directory at or above the first use, and found no receipt. While that birth can still take a write, no
/// history is whole, because the first send can still be decided.
fn a_key_is_released_only_by_a_miss_in_its_whole_history(original: Original, position: u64, first_claim: u64, read: bool) {
    let lookup = match history_read(original, position, first_claim) {
        Some(history) if read => Lookup::Missed(history),
        _ => Lookup::Unread,
    };
    let key = settled(lookup);
    assert((key is Released) == (read && original is Ended && first_claim <= position));
}

/// What a request does to what its transaction failed by. A refusal is an answer, so a front end may take the client as told.
/// A commit that is refused ends the transaction. A ROLLBACK is no request here: the client gives the work up itself.
pub(crate) open spec fn follows_request(before: Option<FailedBy>, asks: Asks, after: Option<FailedBy>) -> bool {
    match heard(before, asks) {
        Heard::Overtaken => after == before || after == Some(FailedBy::Statement) || (asks is Commit && after is None),
        _ => before == Some(FailedBy::Snapshot) ==> after == before,
    }
}

/// `failed[i]` is what the transaction had failed by when request `i` came.
pub(crate) open spec fn requests(failed: Seq<Option<FailedBy>>, asks: Seq<Asks>) -> bool {
    &&& failed.len() == asks.len() + 1
    &&& forall |i: int| 0 <= i < asks.len() ==> follows_request(failed[i], #[trigger] asks[i], failed[i + 1])
}

proof fn an_untold_failure_waits(failed: Seq<Option<FailedBy>>, asks: Seq<Asks>, at: int)
    requires
        requests(failed, asks),
        failed[0] == Some(FailedBy::Snapshot),
        0 <= at < failed.len(),
        forall |i: int| 0 <= i < at ==> !(heard(failed[i], #[trigger] asks[i]) is Overtaken),
    ensures failed[at] == Some(FailedBy::Snapshot),
    decreases at,
{
    if at > 0 {
        an_untold_failure_waits(failed, asks, at - 1);
        assert(follows_request(failed[at - 1], asks[at - 1], failed[at - 1 + 1]));
    }
}

/// LAW: work that was given up is told before anything else succeeds. Whatever a client asks after its transaction lost its
/// work in silence, nothing but the end itself is accepted before a request was answered with that loss.
proof fn lost_work_is_told_before_anything_succeeds(failed: Seq<Option<FailedBy>>, asks: Seq<Asks>, at: int)
    requires
        requests(failed, asks),
        failed[0] == Some(FailedBy::Snapshot),
        0 <= at < asks.len(),
        heard(failed[at], asks[at]) is Accepted,
        !(asks[at] is End),
    ensures exists |i: int| 0 <= i < at && heard(failed[i], #[trigger] asks[i]) is Overtaken,
{
    if forall |i: int| 0 <= i < at ==> !(heard(failed[i], #[trigger] asks[i]) is Overtaken) {
        an_untold_failure_waits(failed, asks, at);
    }
}

}
