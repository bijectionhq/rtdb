//! The basis that each statement of a session's transaction reads at, and the basis that its commit is judged at.
//!
//! Once a client saw rows inside a transaction, every later read answers at the basis of those rows and the commit is
//! judged at that basis. `verification/verus/transaction_basis` mounts this file, and the link area of
//! the same name binds its decisions to Lean `RTDB.Query.ExplicitSession`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How far a session's transaction has fixed its basis.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(crate) enum Stands {
    Idle,
    /// Open, and its first statement fixes its access.
    Undeclared,
    /// Declared read-only, before its first read.
    Declared,
    /// Reading at the basis of its first read.
    Pinned,
    /// Read-write, before its first statement. A retry key is named here, or never.
    Unopened { keyed: bool },
    /// Read-write, with its writes staged over a basis. An unconfirmed basis may miss a commit of another writer.
    Staged { confirmed: bool },
    Failed,
}

/// Where a read answers from.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(crate) enum ReadAt {
    Refused,
    /// The basis that the transaction keeps.
    Kept,
    /// A fresh basis, which the transaction keeps from here on.
    Fixed,
    /// A fresh basis for this statement alone.
    Once,
    /// The staged write, once [`confirm`] is done.
    Staged,
}

/// What a write transaction does before a client sees a row of it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(crate) enum Confirm {
    /// Opens at a confirmed basis.
    Open,
    /// Stages its writes again at a confirmed basis.
    Reopen,
    /// Goes on at the basis it has.
    Stands,
}

/// Whether a transaction takes a write.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(crate) enum Stage {
    /// The write makes it a read-write transaction.
    Begins,
    Continues,
    ReadOnly,
}

/// A change of a transaction's characteristics.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(crate) enum Declares {
    /// Its time zone alone.
    Zone,
    ReadOnly,
    /// Whether it names a retry key.
    ReadWrite { keyed: bool },
}

/// Whether a transaction takes a change of its characteristics.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(crate) enum Shape {
    /// No transaction is open, and none begins by itself.
    Outside,
    /// Its first statement fixed them.
    Fixed,
    /// The same, for a retry key.
    LateKey,
    /// It would lose the retry key that it was declared with.
    DropsKey,
    Takes,
}

/// What a statement asks of the transaction it runs in.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(crate) enum Asks {
    /// COMMIT or ROLLBACK, before it is known what became of the work. No end is refused, so no connection stays failed.
    End,
    /// That the work stays, which only a commit asks for.
    Commit,
    /// A SHOW that reads no row, from a front end that answers it in a failed transaction.
    Inspection,
    Work,
}

/// What a transaction failed by, and so whether its client knows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub enum FailedBy {
    /// A statement, whose client was told.
    Statement,
    /// The snapshot it kept between statements, which an erase overtook. The client is told at its next request.
    Snapshot,
}

/// What a request in a transaction is answered with.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(crate) enum Heard {
    Accepted,
    /// That the transaction lost its snapshot, and its work with it.
    Overtaken,
    /// That the transaction had failed, as the client knows.
    Failed,
}

/// The time zone that `SET TIME ZONE` moves.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(crate) enum Zone {
    Session,
    /// The transaction's, which its commit gives to the session.
    Transaction,
    /// None: staged writes were resolved in the zone that stands.
    Fixed,
}

/// The rows that a fresh read answers from.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(crate) enum Rows {
    /// Those of the cut that a snapshot token names.
    Token,
    /// Those of a time that the client gave.
    AsOf,
    /// The newest, captured under a fresh clock.
    Newest,
}

/// What a transaction's own resolution of its writes came to.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(crate) enum Found {
    Writes,
    /// No write, so the writer appends nothing that would confirm the basis.
    Nothing,
    Failed,
    /// It ended for a reason that another basis does not cure.
    Stopped,
}

/// The basis at which writes are judged.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: transaction_basis
pub(crate) enum JudgedAt {
    /// The basis that the writes were resolved at.
    Kept,
    /// A fresh one, at which the writes are resolved again.
    Fresh,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.readsAt
pub(crate) open spec fn reads_at(stands: Stands, auto_commit: bool) -> ReadAt {
    match stands {
        Stands::Failed => ReadAt::Refused,
        Stands::Pinned => ReadAt::Kept,
        Stands::Unopened { .. } | Stands::Staged { .. } => ReadAt::Staged,
        Stands::Undeclared | Stands::Declared => ReadAt::Fixed,
        Stands::Idle => if auto_commit { ReadAt::Once } else { ReadAt::Fixed },
    }
}

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.confirms
pub(crate) open spec fn confirms(stands: Stands) -> Confirm {
    match stands {
        Stands::Unopened { .. } => Confirm::Open,
        Stands::Staged { confirmed: false } => Confirm::Reopen,
        _ => Confirm::Stands,
    }
}

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.opensConfirmed
pub(crate) open spec fn confirmed_first(returning: bool, draws: bool) -> bool { returning || draws }

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.stages
pub(crate) open spec fn stages(stands: Stands) -> Stage {
    match stands {
        Stands::Idle | Stands::Undeclared => Stage::Begins,
        Stands::Unopened { .. } | Stands::Staged { .. } => Stage::Continues,
        Stands::Declared | Stands::Pinned | Stands::Failed => Stage::ReadOnly,
    }
}

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.shapes
pub(crate) open spec fn shapes(stands: Stands, auto_commit: bool, to: Declares) -> Shape {
    match stands {
        Stands::Pinned | Stands::Staged { .. } | Stands::Failed => match to {
            Declares::ReadWrite { keyed: true } => Shape::LateKey,
            _ => Shape::Fixed,
        },
        Stands::Unopened { keyed: true } => match to {
            Declares::ReadOnly => Shape::DropsKey,
            _ => Shape::Takes,
        },
        Stands::Unopened { keyed: false } => Shape::Takes,
        Stands::Undeclared | Stands::Declared => Shape::Takes,
        Stands::Idle => if auto_commit { Shape::Outside } else { Shape::Takes },
    }
}

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.replyTo
pub(crate) open spec fn heard(failed: Option<FailedBy>, asks: Asks) -> Heard {
    if failed is None || asks is End || (failed == Some(FailedBy::Statement) && asks is Inspection) {
        Heard::Accepted
    } else if failed == Some(FailedBy::Snapshot) {
        Heard::Overtaken
    } else {
        Heard::Failed
    }
}

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.zoneTarget
pub(crate) open spec fn zone_moved(stands: Stands) -> Zone {
    match stands {
        Stands::Idle => Zone::Session,
        Stands::Staged { .. } => Zone::Fixed,
        _ => Zone::Transaction,
    }
}

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.readSource
pub(crate) open spec fn rows_of(token: bool, time: bool, clock: bool) -> Rows {
    if token { Rows::Token } else if time || clock { Rows::AsOf } else { Rows::Newest }
}

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.shownAfterReturning
pub(crate) open spec fn shown_after_returning(shown: bool, succeeded: bool) -> bool {
    shown || succeeded
}

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.basisSettled
pub(crate) open spec fn settled_spec(confirmed: bool, shown: bool) -> bool {
    confirmed || shown
}

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.judgedAt
pub(crate) open spec fn judged(settled: bool, found: Found) -> JudgedAt {
    if !settled && (found is Nothing || found is Failed) { JudgedAt::Fresh } else { JudgedAt::Kept }
}

// lean-link: transaction_basis = RTDB.Query.ExplicitSession.mayResolveAgain
pub(crate) open spec fn resolves_again_spec(shown: bool) -> bool {
    !shown
}

} // verus!

/// Where a read answers from. Outside a transaction only a session without auto-commit keeps the basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reads_at(stands, auto_commit)))]
pub(crate) fn read_at(stands: Stands, auto_commit: bool) -> ReadAt {
    match stands {
        Stands::Failed => ReadAt::Refused,
        Stands::Pinned => ReadAt::Kept,
        Stands::Unopened { .. } | Stands::Staged { .. } => ReadAt::Staged,
        Stands::Undeclared | Stands::Declared => ReadAt::Fixed,
        Stands::Idle => if auto_commit { ReadAt::Once } else { ReadAt::Fixed },
    }
}

/// What a write transaction does before a client sees a row of it, or an error that its basis caused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == confirms(stands)))]
pub(crate) fn confirm(stands: Stands) -> Confirm {
    match stands {
        Stands::Unopened { .. } => Confirm::Open,
        Stands::Staged { confirmed: false } => Confirm::Reopen,
        _ => Confirm::Stands,
    }
}

/// Whether a transaction takes a write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stages(stands)))]
pub(crate) fn stage(stands: Stands) -> Stage {
    match stands {
        Stands::Idle | Stands::Undeclared => Stage::Begins,
        Stands::Unopened { .. } | Stands::Staged { .. } => Stage::Continues,
        Stands::Declared | Stands::Pinned | Stands::Failed => Stage::ReadOnly,
    }
}

/// A successful RETURNING exposes the basis even for an empty answer.
/// A failure preserves any earlier observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == answer,
    *final(shown) == shown_after_returning(*old(shown), answer is Ok),
))]
pub(crate) fn record_returning<T, E>(shown: &mut bool, answer: Result<T, E>) -> Result<T, E> {
    match answer {
        Ok(rows) => {
            *shown = true;
            Ok(rows)
        }
        Err(error) => Err(error),
    }
}

/// Whether a basis is final for its transaction: it is confirmed, or a client saw rows of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == settled_spec(confirmed, shown)))]
pub(crate) fn settled(confirmed: bool, shown: bool) -> bool { confirmed || shown }

/// Whether a write is resolved at a confirmed basis from the start. Its rows go to the client, or it draws values: a write
/// that fails or changes nothing at an unconfirmed basis is resolved again, and a second draw could let the first one go.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == confirmed_first(returning, draws)))]
pub(crate) fn opens_confirmed(returning: bool, draws: bool) -> bool { returning || draws }

/// The basis at which the first attempt of a commit is judged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == judged(settled, found)))]
pub(crate) fn judged_at(settled: bool, found: Found) -> JudgedAt {
    match (settled, found) {
        (false, Found::Nothing | Found::Failed) => JudgedAt::Fresh,
        _ => JudgedAt::Kept,
    }
}

/// Whether the writes of a commit that met a conflict may be resolved again. After a client saw rows only the client can
/// tell whether its writes still hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == resolves_again_spec(shown)))]
pub(crate) fn resolves_again(shown: bool) -> bool { !shown }

/// Whether a transaction takes a change of its characteristics: only before its first statement, and never one that drops
/// its retry key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shapes(stands, auto_commit, to)))]
pub(crate) fn shape(stands: Stands, auto_commit: bool, to: Declares) -> Shape {
    match stands {
        Stands::Idle => if auto_commit { Shape::Outside } else { Shape::Takes },
        Stands::Undeclared | Stands::Declared => Shape::Takes,
        Stands::Unopened { keyed } => match (to, keyed) {
            (Declares::ReadOnly, true) => Shape::DropsKey,
            _ => Shape::Takes,
        },
        Stands::Pinned | Stands::Staged { .. } | Stands::Failed => match to {
            Declares::ReadWrite { keyed: true } => Shape::LateKey,
            _ => Shape::Fixed,
        },
    }
}

/// What a request in a transaction is answered with, by what the transaction `failed` by, if it did. An untold failure is
/// told before anything else is answered: only a ROLLBACK, by which the client gives the work up itself, passes it by.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == heard(failed, asks)))]
pub(crate) fn hears(failed: Option<FailedBy>, asks: Asks) -> Heard {
    match (failed, asks) {
        (None, _) | (Some(_), Asks::End) | (Some(FailedBy::Statement), Asks::Inspection) => Heard::Accepted,
        (Some(FailedBy::Snapshot), _) => Heard::Overtaken,
        (Some(FailedBy::Statement), _) => Heard::Failed,
    }
}

/// The time zone that `SET TIME ZONE` moves.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == zone_moved(stands)))]
pub(crate) fn moves_zone(stands: Stands) -> Zone {
    match stands {
        Stands::Idle => Zone::Session,
        Stands::Staged { .. } => Zone::Fixed,
        _ => Zone::Transaction,
    }
}

/// The rows that a fresh read answers from, by whether the client gave a snapshot token, a snapshot time or a clock. A
/// token names its rows alone, and a read of the newest rows never runs under a clock that the client gave.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == rows_of(token, time, clock)))]
pub(crate) fn rows(token: bool, time: bool, clock: bool) -> Rows {
    if token {
        Rows::Token
    } else if time || clock {
        Rows::AsOf
    } else {
        Rows::Newest
    }
}

#[cfg(test)]
#[test]
fn a_failed_transaction_accepts_no_work() {
    for asks in [Asks::End, Asks::Commit, Asks::Inspection, Asks::Work] { assert_eq!(hears(None, asks), Heard::Accepted); }
    let told = |asks| hears(Some(FailedBy::Statement), asks);
    assert_eq!([told(Asks::End), told(Asks::Inspection), told(Asks::Work), told(Asks::Commit)], [Heard::Accepted, Heard::Accepted, Heard::Failed, Heard::Failed]);
    let untold = |asks| hears(Some(FailedBy::Snapshot), asks);
    assert_eq!([untold(Asks::End), untold(Asks::Inspection), untold(Asks::Work), untold(Asks::Commit)], [Heard::Accepted, Heard::Overtaken, Heard::Overtaken, Heard::Overtaken]);
}

#[cfg(test)]
#[test]
fn an_empty_returning_answer_blocks_retry_even_after_a_later_failure() {
    let mut shown = false;
    assert_eq!(record_returning::<Vec<u8>, _>(&mut shown, Err(7)), Err(7));
    assert!(resolves_again(shown));
    assert_eq!(record_returning::<Vec<u8>, u8>(&mut shown, Ok(vec![])), Ok(vec![]));
    assert!(settled(false, shown));
    assert_eq!(record_returning::<Vec<u8>, _>(&mut shown, Err(9)), Err(9));
    assert!(!resolves_again(shown));
}

#[cfg(test)]
#[test]
fn a_basis_that_a_client_saw_is_never_replaced() {
    assert_eq!(read_at(Stands::Pinned, true), ReadAt::Kept);
    assert_eq!(confirm(Stands::Staged { confirmed: true }), Confirm::Stands);
    assert_eq!(confirm(Stands::Staged { confirmed: false }), Confirm::Reopen);
    for found in [Found::Writes, Found::Nothing, Found::Failed, Found::Stopped] {
        assert_eq!(judged_at(settled(false, true), found), JudgedAt::Kept);
        assert_eq!(judged_at(settled(opens_confirmed(false, true), false), found), JudgedAt::Kept);
    }
    let optimistic = settled(opens_confirmed(false, false), false);
    assert_eq!(judged_at(optimistic, Found::Writes), JudgedAt::Kept);
    assert_eq!(judged_at(optimistic, Found::Stopped), JudgedAt::Kept);
    assert_eq!(judged_at(optimistic, Found::Nothing), JudgedAt::Fresh);
    assert_eq!(judged_at(optimistic, Found::Failed), JudgedAt::Fresh);
    assert!(resolves_again(false));
    assert!(!resolves_again(true));
    assert!(opens_confirmed(false, true) && opens_confirmed(true, false) && !opens_confirmed(false, false));
}

#[cfg(test)]
#[test]
fn the_first_statement_fixes_the_characteristics() {
    let key = Declares::ReadWrite { keyed: true };
    for stands in [Stands::Pinned, Stands::Staged { confirmed: false }, Stands::Staged { confirmed: true }, Stands::Failed] {
        assert_eq!(shape(stands, false, key), Shape::LateKey);
        assert_eq!(shape(stands, false, Declares::ReadOnly), Shape::Fixed);
        assert_eq!(shape(stands, false, Declares::Zone), Shape::Fixed);
    }
    assert_eq!(shape(Stands::Unopened { keyed: true }, false, Declares::ReadOnly), Shape::DropsKey);
    assert_eq!(shape(Stands::Unopened { keyed: false }, false, Declares::ReadOnly), Shape::Takes);
    assert_eq!(shape(Stands::Unopened { keyed: true }, false, key), Shape::Takes);
    assert_eq!(shape(Stands::Idle, true, key), Shape::Outside);
    assert_eq!(shape(Stands::Idle, false, key), Shape::Takes);
}
