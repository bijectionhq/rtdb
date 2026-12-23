//! Which end of a database its readers are told, from the records that were read. Verus area `told_end`.
//!
//! A reader takes `DROPPED` for the proof that the data goes, and deletes what it keeps. So only a recorded drop is told as
//! one: an End that is a drop, or the record that disposal keeps of it. What the name of the database says is no such
//! proof. A name is free before a birth binds it, after it passed on, and after a birth whose database ended in any way.
//!
//! [`hears_end`] decides who is told the end that disposal kept.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The cause that a head states for its End.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum EndKind {
    /// A terminal seal. `named` says that its order named what carries the data on.
    Terminal { named: bool },
    Split,
    /// A declared loss. `succeeded` says that it names a successor.
    Lost { succeeded: bool },
}

/// What was read of the head.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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

/// The record of a declared loss.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum LossRead {
    Unrecorded,
    /// Declared, and not known to be sealed.
    Pending,
    Decided,
}

/// What the kept record of an ended database says of the caller.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum AudienceRead {
    /// It keeps no audience.
    Unrecorded,
    /// The birth admitted the caller.
    Admits,
    Refuses,
}

/// What the name of the database says now.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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

#[cfg(verus_keep_ghost)]
verus! {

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
