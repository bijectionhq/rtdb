//! Which end of a database its readers are told, from the records that were read. Verus area `told_end`.
//!
//! A reader takes `DROPPED` for the proof that the data goes, and deletes what it keeps. So only a recorded drop is told as
//! one: an End that is a drop, or the record that disposal keeps of it. What the name of the database says is no such
//! proof. A name is free before a birth binds it, after it passed on, and after a birth whose database ended in any way.
//!
//! [`hears_end`] decides who is told the end that disposal kept.
//!
//! [`state_end`] decides what a pool signs of an end. It signs only what the head itself says, and nothing where a record
//! says otherwise. What it signs is no permission to delete: whoever deletes on it also looks at the head by a way of its own.
//!
//! [`own_look`] decides what such a look says, and [`exit_code`] how a program says it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The cause that a head states for its End.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EndKind {
    /// A terminal seal. `named` says that its order named what carries the data on.
    Terminal { named: bool },
    Split,
    /// A declared loss. `succeeded` says that it names a successor.
    Lost { succeeded: bool },
}

/// What was read of the head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EndRead {
    /// No End was read: the head lives, is absent or was not read.
    Silent,
    Dropped,
    /// A terminal seal or a split ended the database, and other databases carry its data on.
    Ended,
    Lost,
    /// A loss that names no successor.
    Unexplained,
}

/// The kind of an end as the head alone tells it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "snake_case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize)))]
pub enum ReportedKind {
    /// Dropped, discarded or expired. The head does not say when. An ordered drop shows which order it was.
    Dropped,
    /// Other databases carry the data on.
    Ended,
    Lost,
    /// The End names no kind.
    NotStated,
}

/// The record of a declared loss.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LossRead {
    Unrecorded,
    /// Declared, and not known to be sealed.
    Pending,
    Decided,
}

/// What the kept record of an ended database says of the caller.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AudienceRead {
    /// It keeps no audience.
    Unrecorded,
    /// The birth admitted the caller.
    Admits,
    Refuses,
}

/// What the name of the database says now.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum NameRead {
    /// It has no record, or one of a move or a retirement under way.
    Idle,
    /// It is marked free: the database that it bound ended.
    Freed,
    /// It binds the database.
    Own,
    /// It binds the successor that the record of the loss names.
    Successor,
    /// It binds another database.
    Other,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ToldEnd {
    /// The database ended, and nothing tells how.
    Unknown,
    /// No end was read, and the caller asks again.
    UnderWay,
    Dropped,
    Ended,
    Lost,
    /// The name serves another database, which says nothing of how this one ended.
    Rebound,
}

/// What a look at the head found, for a statement about the end.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HeadLook {
    /// The head, or the order that its End selected, could not be read.
    Unread,
    Absent,
    /// The id was retired before any birth.
    Unborn,
    Read(EndRead),
}

/// What a record beside the head says of the end.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum KeptEnd {
    Unrecorded,
    /// `same_facts` says that everything else that both the record and the head tell is equal.
    Recorded { kind: EndRead, same_facts: bool },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SignedCause {
    Dropped,
    Ended,
    Lost,
}

/// What a pool answers to the question how a database ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EndStatement {
    /// The caller may not hear of the database, or no database was ever born under the id. Both have one answer.
    Unknown,
    AskAgain,
    NotEnded,
    /// The head has an End that names no kind.
    Unexplained,
    /// The head and a record contradict each other. Nothing is signed, and somebody has to look.
    Disagreement,
    Sign(SignedCause),
}

/// The version and the position of an End on a head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct EndPlace {
    pub head_version: u64,
    pub position: u64,
}

/// The place of the End that a statement names. `None` is not compared.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct NamedPlace {
    pub head_version: Option<u64>,
    pub position: Option<u64>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for NamedPlace {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.head_version is None, out.position is None,))]
    fn default() -> Self { Self { head_version: None, position: None } }
}

/// One register observation, with coordinates only on a settled head.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RootRead<S, O, E> {
    Unread(E),
    Unborn,
    Settled { at: EndPlace, end: EndRead, successor: Option<S>, order: Option<O> },
}

/// The evidence in a report travels with the answer that determines its exit code.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OwnLook<S, O, E> {
    Unreadable(E),
    NeverBorn,
    Living,
    Ended { kind: ReportedKind, at: EndPlace, as_named: bool, successor: Option<S>, order: Option<O> },
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a named place says nothing else than `at`.
pub open spec fn names(named: NamedPlace, at: EndPlace) -> bool {
    (named.head_version matches Some(version) ==> version == at.head_version)
        && (named.position matches Some(position) ==> position == at.position)
}

/// The End of a head that a cause names.
pub open spec fn cause_of(end: EndRead, cause: SignedCause) -> bool {
    match cause {
        SignedCause::Dropped => end is Dropped,
        SignedCause::Ended => end is Ended,
        SignedCause::Lost => end is Lost,
    }
}

/// A record that says what the head says, or no record.
pub open spec fn kept_agrees(look: HeadLook, kept: KeptEnd) -> bool {
    match kept {
        KeptEnd::Unrecorded => true,
        KeptEnd::Recorded { kind, same_facts } => same_facts && look == HeadLook::Read(kind),
    }
}

/// What proves a drop. `kept` says that a drop of the database is recorded beside its head.
pub open spec fn drop_proved(end: EndRead, kept: bool) -> bool { end is Dropped || kept }

/// What proves a declared loss: its End, its decided record, or a pending one whose seal the name shows. Only the seal
/// moves the name on to the successor, and only the seal takes the route from a database that its name still binds.
pub open spec fn loss_proved(end: EndRead, loss: LossRead, name: NameRead) -> bool {
    end is Lost || loss is Decided || (loss is Pending && (name is Own || name is Successor))
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Dropped <==> kind == (EndKind::Terminal { named: false }),
    out is Lost <==> kind == (EndKind::Lost { succeeded: true }),
    out is Unexplained <==> kind == (EndKind::Lost { succeeded: false }),
    !(out is Silent),
))]
pub fn read_end(kind: EndKind) -> EndRead {
    match kind {
        EndKind::Terminal { named: false } => EndRead::Dropped,
        EndKind::Terminal { named: true } | EndKind::Split => EndRead::Ended,
        EndKind::Lost { succeeded: true } => EndRead::Lost,
        EndKind::Lost { succeeded: false } => EndRead::Unexplained,
    }
}

/// Only a recorded drop can be reported as dropped.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Dropped <==> end is Dropped,
    out is Ended <==> end is Ended,
    out is Lost <==> end is Lost,
    out is NotStated <==> (end is Unexplained || end is Silent),
))]
pub(crate) fn reported_kind(end: EndRead) -> ReportedKind {
    match end {
        EndRead::Dropped => ReportedKind::Dropped,
        EndRead::Ended => ReportedKind::Ended,
        EndRead::Lost => ReportedKind::Lost,
        EndRead::Unexplained | EndRead::Silent => ReportedKind::NotStated,
    }
}

/// Whether a caller hears the end that disposal kept. `same_birth` says that the caller named the key the database was born
/// with, `covered` that its grant reads that database in its pool. The key tells one incarnation from another and is no
/// secret, since it is the id itself wherever the creator named none. So it admits nobody.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_birth && audience is Admits && covered,
))]
pub fn hears_end(same_birth: bool, audience: AudienceRead, covered: bool) -> bool {
    same_birth && matches!(audience, AudienceRead::Admits) && covered
}

/// The End of the head decides where it was read. `loss` and `name` count only without it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Dropped ==> drop_proved(end, kept),
    end is Dropped ==> out is Dropped,
    out is Ended <==> end is Ended,
    out is Unknown <==> end is Unexplained,
    out is Lost ==> loss_proved(end, loss, name),
    end is Lost ==> out is Lost,
    out is Rebound ==> end is Silent && !kept && name is Other,
    out is UnderWay ==> end is Silent && !kept && !loss_proved(end, loss, name),
))]
pub fn told_end(end: EndRead, kept: bool, loss: LossRead, name: NameRead) -> ToldEnd {
    match end {
        EndRead::Dropped => return ToldEnd::Dropped,
        EndRead::Ended => return ToldEnd::Ended,
        EndRead::Lost => return ToldEnd::Lost,
        EndRead::Unexplained => return ToldEnd::Unknown,
        EndRead::Silent => {}
    }
    match (loss, name) {
        (LossRead::Decided, _) | (LossRead::Pending, NameRead::Own | NameRead::Successor) => ToldEnd::Lost,
        _ if kept => ToldEnd::Dropped,
        (_, NameRead::Other) => ToldEnd::Rebound,
        (_, NameRead::Idle) => ToldEnd::UnderWay,
        (_, NameRead::Freed) => ToldEnd::UnderWay,
        (_, NameRead::Own | NameRead::Successor) => ToldEnd::UnderWay,
    }
}

/// Only an observed End can report coordinates, a successor or an order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    root matches RootRead::Unread(reason) ==> out == OwnLook::Unreadable(reason),
    out is Unreadable <==> root is Unread,
    out is NeverBorn <==> root is Unborn,
    out is Living <==> (root matches RootRead::Settled { end: EndRead::Silent, .. }),
    root matches RootRead::Settled { at, end, successor, order } ==> (!(end is Silent) ==>
        (out matches OwnLook::Ended { kind, at: place, as_named, successor: next, order: shown }
            && place == at && as_named == names(named, at) && shown == order
            && next == (if end is Lost { successor } else { None })
            && (kind is Dropped <==> end is Dropped)
            && (kind is Ended <==> end is Ended)
            && (kind is Lost <==> end is Lost)
            && (kind is NotStated <==> end is Unexplained))),
))]
pub fn own_look<S, O, E>(root: RootRead<S, O, E>, named: NamedPlace) -> OwnLook<S, O, E> {
    let (at, end, successor, order) = match root {
        RootRead::Unread(reason) => return OwnLook::Unreadable(reason),
        RootRead::Unborn => return OwnLook::NeverBorn,
        RootRead::Settled { end: EndRead::Silent, .. } => return OwnLook::Living,
        RootRead::Settled { at, end, successor, order } => (at, end, successor, order),
    };
    let same_version = match named.head_version { Some(version) => version == at.head_version, None => true };
    let same_position = match named.position { Some(position) => position == at.position, None => true };
    OwnLook::Ended {
        kind: reported_kind(end),
        at,
        as_named: same_version && same_position,
        successor: if matches!(end, EndRead::Lost) { successor } else { None },
        order,
    }
}

/// Zero says the report names an End at the requested place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == 0 <==> (*look matches OwnLook::Ended { as_named: true, .. }),
    out != 1,
    *look is Living <==> out == 10,
    *look is NeverBorn <==> out == 11,
    out == 12 <==> (*look matches OwnLook::Ended { as_named: false, .. }),
    *look is Unreadable <==> out == 13,
))]
pub fn exit_code<S, O, E>(look: &OwnLook<S, O, E>) -> u8 {
    match look {
        OwnLook::Ended { as_named: true, .. } => 0,
        OwnLook::Living => 10,
        OwnLook::NeverBorn => 11,
        OwnLook::Ended { as_named: false, .. } => 12,
        OwnLook::Unreadable(_) => 13,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> left == right))]
fn same_end(left: EndRead, right: EndRead) -> bool {
    match (left, right) {
        (EndRead::Silent, EndRead::Silent) | (EndRead::Dropped, EndRead::Dropped) | (EndRead::Ended, EndRead::Ended)
        | (EndRead::Lost, EndRead::Lost) | (EndRead::Unexplained, EndRead::Unexplained) => true,
        _ => false,
    }
}

/// What a pool states of an end. `heard` says that the caller may hear of it ([`hears_end`]).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !heard ==> out is Unknown,
    out matches EndStatement::Sign(cause) ==> heard && kept_agrees(look, kept)
        && (look matches HeadLook::Read(end) && cause_of(end, cause)),
    heard && look is Unread ==> out is AskAgain,
    heard && !(look is Unread) && !kept_agrees(look, kept) ==> out is Disagreement,
    out is Disagreement ==> !kept_agrees(look, kept),
    heard && kept_agrees(look, kept) && (look matches HeadLook::Read(end) && (end is Dropped || end is Ended || end is Lost))
        ==> out is Sign,
    out is NotEnded ==> look == HeadLook::Read(EndRead::Silent),
))]
pub fn state_end(heard: bool, look: HeadLook, kept: KeptEnd) -> EndStatement {
    if !heard { return EndStatement::Unknown; }
    let end = match (look, kept) {
        (HeadLook::Unread, _) => return EndStatement::AskAgain,
        (HeadLook::Absent | HeadLook::Unborn, KeptEnd::Recorded { .. }) => return EndStatement::Disagreement,
        (HeadLook::Absent, KeptEnd::Unrecorded) => return EndStatement::AskAgain,
        (HeadLook::Unborn, KeptEnd::Unrecorded) => return EndStatement::Unknown,
        (HeadLook::Read(end), KeptEnd::Recorded { kind, same_facts }) => {
            if !same_facts || !same_end(end, kind) { return EndStatement::Disagreement; }
            end
        }
        (HeadLook::Read(end), KeptEnd::Unrecorded) => end,
    };
    match told_end(end, false, LossRead::Unrecorded, NameRead::Idle) {
        ToldEnd::Dropped => EndStatement::Sign(SignedCause::Dropped),
        ToldEnd::Ended => EndStatement::Sign(SignedCause::Ended),
        ToldEnd::Lost => EndStatement::Sign(SignedCause::Lost),
        ToldEnd::Unknown => EndStatement::Unexplained,
        ToldEnd::UnderWay | ToldEnd::Rebound => EndStatement::NotEnded,
    }
}

/// Once a terminal standing has been read, the absence of a stated end means the id was retired unborn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match stated {
        Some(end) => out == HeadLook::Read(end),
        None => out == HeadLook::Unborn,
    },
))]
pub fn terminal_look_step(stated: Option<EndRead>) -> HeadLook {
    match stated {
        Some(end) => HeadLook::Read(end),
        None => HeadLook::Unborn,
    }
}

#[cfg(test)]
mod terminal_tests {
    use super::*;

    #[test]
    fn only_a_terminal_standing_without_an_end_reads_as_unborn() {
        assert_eq!(terminal_look_step(None), HeadLook::Unborn);
        assert_eq!(terminal_look_step(Some(EndRead::Lost)), HeadLook::Read(EndRead::Lost));
    }
}
