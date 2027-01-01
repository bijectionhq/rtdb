//! The fields of a scoped hold's edit and of an inherited mask, where a slip ends a hold early or leaves an erased row
//! readable, taken under their own names.
//!
//! Each function takes the whole struct apart, without `..`, and builds the other one in the same expression.
//! `verification/verus/told` proves each against the declarations of these records.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, told_messages))]
use vstd::prelude::*;

use crate::proto::{
    scoped_hold_edit::Command, BasisEntry, HoldPublicationRow, MaskedGroupEntry, MaskedRowEntry, MaskedSubjectEntry, MaskedVersionMark,
    PublicationAddressEntry, ScopedHoldEdit, ScopedHoldRelease, ScopedHoldRetain,
};

/// A hold that was taken, every field as it was stored.
pub(super) struct RetainFields {
    pub(super) id: Option<Vec<u8>>,
    pub(super) owner: Option<Vec<u8>>,
    /// What the hold keeps.
    pub(super) basis: Option<BasisEntry>,
    pub(super) valid_at: Option<i64>,
    pub(super) expires_at: Option<i64>,
    pub(super) row: Option<HoldPublicationRow>,
    pub(super) address: Option<PublicationAddressEntry>,
    /// The version that wrote the publication row.
    pub(super) publication_written: Option<BasisEntry>,
}

/// The same as its writer has it.
pub(super) struct RetainRow {
    pub(super) id: Vec<u8>,
    pub(super) owner: Vec<u8>,
    pub(super) basis: BasisEntry,
    pub(super) valid_at: i64,
    pub(super) expires_at: i64,
    pub(super) row: HoldPublicationRow,
    pub(super) address: PublicationAddressEntry,
    pub(super) publication_written: BasisEntry,
}

pub(super) struct ReleaseFields {
    pub(super) id: Option<Vec<u8>>,
    pub(super) owner: Option<Vec<u8>>,
}

pub(super) struct ReleaseRow {
    pub(super) id: Vec<u8>,
    pub(super) owner: Vec<u8>,
}

/// The one hold that a transaction takes or releases.
pub(super) struct EditFields {
    pub(super) observed_at: Option<i64>,
    /// The floor of the history when it was observed.
    pub(super) floor: Option<i64>,
    pub(super) command: Option<Command>,
}

pub(super) struct EditRow {
    pub(super) observed_at: i64,
    pub(super) floor: i64,
    pub(super) command: Command,
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.id == wire.id, out.owner == wire.owner, out.basis == wire.basis, out.valid_at == wire.valid_at,
    out.expires_at == wire.expires_at, out.row == wire.row, out.address == wire.address,
    out.publication_written == wire.publication_written,
))]
pub(super) fn retain(wire: ScopedHoldRetain) -> RetainFields {
    let ScopedHoldRetain { id, owner, basis, valid_at, expires_at, row, address, publication_written } = wire;
    RetainFields { id, owner, basis, valid_at, expires_at, row, address, publication_written }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.id == Some(hold.id), out.owner == Some(hold.owner), out.basis == Some(hold.basis), out.valid_at == Some(hold.valid_at),
    out.expires_at == Some(hold.expires_at), out.row == Some(hold.row), out.address == Some(hold.address),
    out.publication_written == Some(hold.publication_written),
))]
pub(super) fn retain_message(hold: RetainRow) -> ScopedHoldRetain {
    let RetainRow { id, owner, basis, valid_at, expires_at, row, address, publication_written } = hold;
    ScopedHoldRetain {
        id: Some(id), owner: Some(owner), basis: Some(basis), valid_at: Some(valid_at), expires_at: Some(expires_at),
        row: Some(row), address: Some(address), publication_written: Some(publication_written),
    }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures out.id == wire.id, out.owner == wire.owner))]
pub(super) fn release(wire: ScopedHoldRelease) -> ReleaseFields {
    let ScopedHoldRelease { id, owner } = wire;
    ReleaseFields { id, owner }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures out.id == Some(hold.id), out.owner == Some(hold.owner)))]
pub(super) fn release_message(hold: ReleaseRow) -> ScopedHoldRelease {
    let ReleaseRow { id, owner } = hold;
    ScopedHoldRelease { id: Some(id), owner: Some(owner) }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.observed_at == wire.observed_at, out.floor == wire.floor, out.command == wire.command,
))]
pub(super) fn edit(wire: ScopedHoldEdit) -> EditFields {
    let ScopedHoldEdit { observed_at, floor, command } = wire;
    EditFields { observed_at, floor, command }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.observed_at == Some(row.observed_at), out.floor == Some(row.floor), out.command == Some(row.command),
))]
pub(super) fn edit_message(row: EditRow) -> ScopedHoldEdit {
    let EditRow { observed_at, floor, command } = row;
    ScopedHoldEdit { observed_at: Some(observed_at), floor: Some(floor), command: Some(command) }
}

/// The version of a row: its time, the position of its commit and its place among the events of that commit.
#[derive(Clone, Copy)]
pub(super) struct Mark {
    pub(super) time: i64,
    pub(super) version: u64,
    pub(super) ordinal: u64,
}

/// A row that an inherited erase ends, every field as it was stored. `version` is `None` where one of its three numbers
/// was lost.
pub(super) struct MaskedFields {
    pub(super) schema: Option<String>,
    pub(super) table: Option<String>,
    pub(super) generation: Option<u64>,
    pub(super) place: Option<Vec<u8>>,
    /// `None` is the home of the database.
    pub(super) cell: Option<u64>,
    pub(super) row: Option<Vec<u8>>,
    pub(super) version: Option<Mark>,
    /// `None` is a row that does not expire.
    pub(super) deadline: Option<i64>,
    pub(super) projections: Vec<Vec<u8>>,
    pub(super) groups: Vec<MaskedGroupEntry>,
}

/// The same as its writer has it.
pub(super) struct MaskedFacts {
    pub(super) schema: String,
    pub(super) table: String,
    pub(super) generation: u64,
    pub(super) place: Vec<u8>,
    pub(super) cell: Option<u64>,
    pub(super) row: Vec<u8>,
    pub(super) version: Mark,
    pub(super) deadline: Option<i64>,
    pub(super) projections: Vec<Vec<u8>>,
    pub(super) groups: Vec<MaskedGroupEntry>,
}

/// A mark as far as it was stored.
#[derive(Clone, Copy)]
pub(super) enum Told {
    Nothing,
    Whole(Mark),
    /// A part of it was lost.
    Torn,
}

/// The erase marks of one row, every field as it was stored.
pub(super) struct SubjectFields {
    pub(super) issuer_slot: Option<u32>,
    pub(super) schema: Option<String>,
    pub(super) table: Option<String>,
    pub(super) row: Option<Vec<u8>>,
    /// The newest erase of the whole row, if there is one.
    pub(super) through: Told,
    pub(super) exact: Vec<MaskedVersionMark>,
    /// How many marks the writer put into `exact`.
    pub(super) exact_count: Option<u64>,
}

pub(super) struct SubjectRow {
    pub(super) issuer_slot: u32,
    pub(super) schema: String,
    pub(super) table: String,
    pub(super) row: Vec<u8>,
    pub(super) through: Option<Mark>,
    pub(super) exact: Vec<MaskedVersionMark>,
}

#[cfg(all(verus_keep_ghost, told_messages))]
verus! {

// lean-link: fold_presence = RTDB.Repr.FoldPresence.markComplete
pub(super) closed spec fn mark_complete(time: bool, version: bool, ordinal: bool) -> bool {
    time && version && ordinal
}

// lean-link: fold_presence = RTDB.Repr.FoldPresence.markAbsent
pub(super) closed spec fn mark_absent(time: bool, version: bool, ordinal: bool) -> bool {
    !time && !version && !ordinal
}

/// The three numbers of a version, if all of them are there.
pub(super) open spec fn whole(time: Option<i64>, version: Option<u64>, ordinal: Option<u64>) -> Option<Mark> {
    match (time, version, ordinal) {
        (Some(time), Some(version), Some(ordinal)) => Some(Mark { time, version, ordinal }),
        _ => None,
    }
}

/// What the three numbers tell of an erase that need not be there.
pub(super) open spec fn told(time: Option<i64>, version: Option<u64>, ordinal: Option<u64>) -> Told {
    match whole(time, version, ordinal) {
        Some(mark) => Told::Whole(mark),
        None => if time is None && version is None && ordinal is None { Told::Nothing } else { Told::Torn },
    }
}

}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.schema == wire.schema, out.table == wire.table, out.generation == wire.generation, out.place == wire.place,
    out.cell == wire.cell, out.row == wire.row,
    (out.version is Some) == mark_complete(wire.version_time is Some, wire.version_position is Some, wire.version_ordinal is Some),
    out.version == whole(wire.version_time, wire.version_position, wire.version_ordinal),
    out.deadline == wire.deadline, out.projections == wire.projections, out.groups == wire.groups,
))]
pub(super) fn masked_row(wire: MaskedRowEntry) -> MaskedFields {
    let MaskedRowEntry {
        schema, table, generation, place, cell, row, version_time, version_ordinal, deadline, projections, groups, version_position,
    } = wire;
    let version = match (version_time, version_position, version_ordinal) {
        (Some(time), Some(version), Some(ordinal)) => Some(Mark { time, version, ordinal }),
        _ => None,
    };
    MaskedFields { schema, table, generation, place, cell, row, version, deadline, projections, groups }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.schema == Some(facts.schema), out.table == Some(facts.table), out.generation == Some(facts.generation),
    out.place == Some(facts.place), out.cell == facts.cell, out.row == Some(facts.row),
    whole(out.version_time, out.version_position, out.version_ordinal) == Some(facts.version),
    out.deadline == facts.deadline, out.projections == facts.projections, out.groups == facts.groups,
))]
pub(super) fn masked_row_message(facts: MaskedFacts) -> MaskedRowEntry {
    let MaskedFacts { schema, table, generation, place, cell, row, version: mark, deadline, projections, groups } = facts;
    let Mark { time, version, ordinal } = mark;
    MaskedRowEntry {
        schema: Some(schema), table: Some(table), generation: Some(generation), place: Some(place), cell, row: Some(row),
        version_time: Some(time), version_position: Some(version), version_ordinal: Some(ordinal), deadline, projections, groups,
    }
}

/// An erase of one version of a row.
#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out == whole(wire.time, wire.version, wire.ordinal),
    (out is Some) == mark_complete(wire.time is Some, wire.version is Some, wire.ordinal is Some),
))]
pub(super) fn exact_mark(wire: MaskedVersionMark) -> Option<Mark> {
    let MaskedVersionMark { time, ordinal, version } = wire;
    match (time, version, ordinal) {
        (Some(time), Some(version), Some(ordinal)) => Some(Mark { time, version, ordinal }),
        _ => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures whole(out.time, out.version, out.ordinal) == Some(mark)))]
pub(super) fn exact_mark_message(mark: Mark) -> MaskedVersionMark {
    let Mark { time, version, ordinal } = mark;
    MaskedVersionMark { time: Some(time), version: Some(version), ordinal: Some(ordinal) }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.issuer_slot == wire.issuer_slot, out.schema == wire.schema, out.table == wire.table, out.row == wire.row,
    (out.through is Whole) == mark_complete(wire.through_time is Some, wire.through_version is Some, wire.through_ordinal is Some),
    (out.through is Nothing) == mark_absent(wire.through_time is Some, wire.through_version is Some, wire.through_ordinal is Some),
    out.through == told(wire.through_time, wire.through_version, wire.through_ordinal), out.exact == wire.exact,
    out.exact_count == wire.exact_count,
))]
pub(super) fn masked_subject(wire: MaskedSubjectEntry) -> SubjectFields {
    let MaskedSubjectEntry { schema, table, row, through_time, through_ordinal, exact, through_version, issuer_slot, exact_count } = wire;
    let through = match (through_time, through_version, through_ordinal) {
        (Some(time), Some(version), Some(ordinal)) => Told::Whole(Mark { time, version, ordinal }),
        (None, None, None) => Told::Nothing,
        _ => Told::Torn,
    };
    SubjectFields { issuer_slot, schema, table, row, through, exact, exact_count }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.issuer_slot == Some(subject.issuer_slot), out.schema == Some(subject.schema), out.table == Some(subject.table),
    out.row == Some(subject.row), out.exact == subject.exact,
    out.exact_count matches Some(c) && c == subject.exact@.len(),
    told(out.through_time, out.through_version, out.through_ordinal)
        == (match subject.through { Some(mark) => Told::Whole(mark), None => Told::Nothing }),
))]
pub(super) fn masked_subject_message(subject: SubjectRow) -> MaskedSubjectEntry {
    let SubjectRow { issuer_slot, schema, table, row, through, exact } = subject;
    let (through_time, through_version, through_ordinal) = match through {
        Some(Mark { time, version, ordinal }) => (Some(time), Some(version), Some(ordinal)),
        None => (None, None, None),
    };
    MaskedSubjectEntry {
        issuer_slot: Some(issuer_slot), schema: Some(schema), table: Some(table), row: Some(row),
        through_time, through_version, through_ordinal, exact_count: Some(rtdb_storage_encoding::needed::counted(exact.as_slice())), exact,
    }
}
