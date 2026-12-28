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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct NamedPlace {
    pub head_version: Option<u64>,
    pub position: Option<u64>,
}

/// What a look at the head alone says of a database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OwnLook {
    /// Nothing is known. A missing object is here as well, because without the right to list S3 refuses it like a forbidden one.
    Unreadable,
    /// The id was retired before any birth.
    NeverBorn,
    Living,
    /// The head has an End, and not at the place that the caller named.
    EndedElsewhere(EndRead),
    /// The head has an End, at the place that the caller named if it named one.
    Ended(EndRead),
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

/// What `look` says to somebody who deletes on it. `at` is the place of the End, and counts only where one was read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches OwnLook::Ended(end) ==> look == HeadLook::Read(end) && !(end is Silent) && names(named, at),
    look matches HeadLook::Read(end) ==> (!(end is Silent) ==>
        out == (if names(named, at) { OwnLook::Ended(end) } else { OwnLook::EndedElsewhere(end) })),
    out is Living <==> look == HeadLook::Read(EndRead::Silent),
    out is NeverBorn <==> look is Unborn,
    out is Unreadable <==> look is Unread || look is Absent,
))]
pub fn own_look(look: HeadLook, at: EndPlace, named: NamedPlace) -> OwnLook {
    let end = match look {
        HeadLook::Unread | HeadLook::Absent => return OwnLook::Unreadable,
        HeadLook::Unborn => return OwnLook::NeverBorn,
        HeadLook::Read(EndRead::Silent) => return OwnLook::Living,
        HeadLook::Read(end) => end,
    };
    let same_version = match named.head_version { Some(version) => version == at.head_version, None => true };
    let same_position = match named.position { Some(position) => position == at.position, None => true };
    if same_version && same_position { OwnLook::Ended(end) } else { OwnLook::EndedElsewhere(end) }
}

/// The exit code of a program that looks. Zero says that the database ended, at the named place. One is for a program that
/// could not look at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == 0 <==> look is Ended,
    out != 1,
    look is Living <==> out == 10,
    look is NeverBorn <==> out == 11,
    look is EndedElsewhere <==> out == 12,
    look is Unreadable <==> out == 13,
))]
pub fn exit_code(look: OwnLook) -> u8 {
    match look {
        OwnLook::Ended(_) => 0,
        OwnLook::Living => 10,
        OwnLook::NeverBorn => 11,
        OwnLook::EndedElsewhere(_) => 12,
        OwnLook::Unreadable => 13,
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
