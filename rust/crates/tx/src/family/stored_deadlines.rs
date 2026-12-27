//! The deadlines of rows, as a stored submission asks for them and a stored outcome tells them.
//!
//! One table for each message tells what it says of its address, its schedule and its edit. The writer is held to it, and the
//! reader answers by it, so an instant is never read as an offset, nor one event as another. What the reader refuses says
//! nothing.
//!
//! `verification/verus/stored_words` mounts this file.

#![allow(unexpected_cfgs)]

use bytes::Bytes;
use rtdb_history::row_deadline::{Armed, Edit};
use rtdb_typed_model::submit::{
    CancelledDeadline, Key, RowDeadlineAddress, RowDeadlineCancelled, RowDeadlineEdit, RowDeadlineEdited,
};
use rtdb_value::{id::TableRef, record_field::fixed};
use uuid::Uuid;
#[cfg(all(verus_keep_ghost, stored_words_model))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, stored_words_model))]
use super::words::minimum_arm_says;
use super::words::{minimum_arm, minimum_arm_said, table_ref};
use rtdb_tx_contract::proto::{self, deadline_edit::{Kind, Move, MoveAtCommit, SetMinimum}};

const NO_ADDRESS: &str = "A tx outcome record leaves out a row deadline's address";
const NO_TABLE: &str = "A tx outcome record leaves out a table";
const NO_SCHEMA: &str = "A tx outcome record leaves out a table's schema";
const NO_TABLE_NAME: &str = "A tx outcome record leaves out a table's name";
const NO_KEY: &str = "A tx outcome record leaves out a row deadline's row key";
const NO_ROLE: &str = "A tx outcome record leaves out a row deadline's role";
const NO_EDIT: &str = "A tx outcome record leaves out a row deadline's edit";
const NO_KIND: &str = "A tx outcome record leaves out a deadline edit's kind";
const NO_MOVED_EVENT: &str = "A tx outcome record leaves out a moved deadline's event";
const NO_MOVED_INSTANT: &str = "A tx outcome record leaves out a moved deadline's instant";
const NO_MOVED_OFFSET: &str = "A tx outcome record leaves out a moved deadline's commit-time offset";
const NO_MINIMUM_INSTANT: &str = "A tx outcome record leaves out a minimum deadline's absolute instant";
const NO_MINIMUM_OFFSET: &str = "A tx outcome record leaves out a minimum deadline's commit-time offset";
const NO_EDITED_EVENT: &str = "A tx outcome record's deadline event id is not 16 bytes";
const NO_ORDINAL: &str = "A tx outcome record leaves out a row deadline's mutation ordinal";
const NO_ARM: &str = "A minimum row deadline requires a recognized selected arm";
const NO_SCHEDULE_FOR_ARM: &str = "A minimum row deadline's selected arm requires an armed deadline";
const NO_CANCELLED_ORDINAL: &str = "A tx outcome record leaves out a cancelled deadline's mutation ordinal";
const NO_CANCELLED_SCHEDULE: &str = "A tx outcome record leaves out a cancelled deadline's schedule";
const NO_EVENT_ID: &str = "A tx outcome record's event id is not 16 bytes";

/// How the refusal of a schedule names it.
#[derive(Clone, Copy)]
pub(super) struct Names { instant: &'static str, event: &'static str }

const ARMED: Names = Names {
    instant: "A tx outcome record leaves out an armed deadline's instant",
    event: "A tx outcome record leaves out an armed deadline's event id",
};
const CANCELLED: Names = Names {
    instant: "A tx outcome record leaves out a cancelled deadline's instant",
    event: "A tx outcome record leaves out a cancelled deadline's event id",
};

#[cfg(all(verus_keep_ghost, stored_words_model))]
verus! {

// lean-link: stored_words = RTDB.Transaction.StoredWords.minimumTerms
pub open spec fn minimum_terms(at: i64, offset: i64, absolute: Option<i64>, relative: Option<i64>) -> bool {
    absolute == Some(at) && relative == Some(offset)
}

// lean-link: stored_words = RTDB.Transaction.StoredWords.deadlineOrdinal
pub open spec fn deadline_ordinal(ordinal: u32, recorded: Option<u32>) -> bool {
    recorded == Some(ordinal)
}

// lean-link: stored_words = RTDB.Transaction.StoredWords.selectedSchedule
pub open spec fn selected_schedule(selected: bool, armed: bool) -> bool {
    !selected || armed
}

pub open spec fn address_says(message: proto::RowDeadlineAddress, address: RowDeadlineAddress) -> bool {
    &&& message.table matches Some(table)
    &&& table.schema == Some(address.key.table.schema)
    &&& table.table == Some(address.key.table.table)
    &&& message.key matches Some(key)
    &&& key@ == address.key.bytes@
    &&& message.role == Some(address.role)
}

pub open spec fn event_says(message: Option<Vec<u8>>, event: Uuid) -> bool { message matches Some(stored) && stored@ == event.text() }

pub open spec fn armed_says(message: proto::ArmedDeadline, armed: Armed) -> bool {
    message.at_micros == Some(armed.at_micros) && event_says(message.event_id, armed.event_id)
}

/// Whether the kind of an edit says `edit`.
pub open spec fn edit_says(kind: Kind, edit: Edit<i64>) -> bool {
    match (kind, edit) {
        (Kind::SetAtMicros(at), Edit::Set { at_micros }) => at == at_micros,
        (Kind::Move(moved), Edit::Move { event_id, at_micros }) =>
            event_says(moved.event_id, event_id) && moved.at_micros == Some(at_micros),
        (Kind::Cancel(event), Edit::Cancel { event_id }) => event_says(Some(event), event_id),
        (Kind::SetAtCommitTimePlusMicros(plus), Edit::SetAtCommit { plus_micros }) => plus == plus_micros,
        (Kind::MoveAtCommit(moved), Edit::MoveAtCommit { event_id, plus_micros }) =>
            event_says(moved.event_id, event_id) && moved.commit_time_plus_micros == Some(plus_micros),
        (Kind::SetMinimum(terms), Edit::SetMinimum { at_micros, plus_micros }) =>
            minimum_terms(at_micros, plus_micros, terms.at_micros, terms.commit_time_plus_micros),
        _ => false,
    }
}

pub open spec fn asks(message: proto::RowDeadlineEdit, edit: RowDeadlineEdit) -> bool {
    &&& message.address matches Some(address)
    &&& address_says(address, edit.address)
    &&& message.edit matches Some(stored)
    &&& stored.kind matches Some(kind)
    &&& edit_says(kind, edit.edit)
}

/// An outcome names the arm of a minimum only beside the deadline that it armed.
pub open spec fn tells(message: proto::RowDeadlineEdited, edited: RowDeadlineEdited) -> bool {
    &&& deadline_ordinal(edited.mutation_ordinal, message.mutation_ordinal)
    &&& message.address matches Some(address)
    &&& address_says(address, edited.address)
    &&& match message.armed { Some(armed) => edited.armed matches Some(held) && armed_says(armed, held), None => edited.armed is None }
    &&& match message.minimum_arm { Some(code) => edited.minimum_arm is Some && minimum_arm_says(code) == edited.minimum_arm, None => edited.minimum_arm is None }
}

/// Whether an outcome that was decided may stand: a minimum was selected only for a deadline that is armed.
pub open spec fn stands(edited: RowDeadlineEdited) -> bool {
    selected_schedule(edited.minimum_arm is Some, edited.armed is Some)
}

pub open spec fn tells_cancelled(message: proto::RowDeadlineCancelled, cancelled: RowDeadlineCancelled) -> bool {
    &&& deadline_ordinal(cancelled.mutation_ordinal, message.mutation_ordinal)
    &&& message.address matches Some(address)
    &&& address_says(address, cancelled.address)
    &&& message.armed matches Some(armed)
    &&& armed_says(armed, cancelled.armed)
}

pub open spec fn ends(message: proto::CancelledDeadline, cancelled: CancelledDeadline) -> bool {
    &&& message.address matches Some(address)
    &&& address_says(address, cancelled.address)
    &&& message.armed matches Some(armed)
    &&& armed_says(armed, cancelled.armed)
}

}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures address_says(out, *held)))]
pub(super) fn row_deadline_address(held: &RowDeadlineAddress) -> proto::RowDeadlineAddress {
    proto::RowDeadlineAddress {
        table: Some(table_ref(&held.key.table)), key: Some(held.key.bytes.to_vec()), role: Some(held.role.clone()),
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures event_says(Some(out), *event)))]
fn event_bytes(event: &Uuid) -> Vec<u8> {
    let mut out: Vec<u8> = Vec::with_capacity(16);
    out.extend_from_slice(event.as_bytes());
    #[cfg(all(verus_keep_ghost, stored_words_model))]
    proof! { assert(out@ =~= event.text()); }
    out
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures armed_says(out, held)))]
fn armed(held: Armed) -> proto::ArmedDeadline {
    proto::ArmedDeadline { at_micros: Some(held.at_micros), event_id: Some(event_bytes(&held.event_id)) }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures asks(out, *asked)))]
pub(super) fn row_deadline_edit(asked: &RowDeadlineEdit) -> proto::RowDeadlineEdit {
    let kind = match &asked.edit {
        Edit::Set { at_micros } => Kind::SetAtMicros(*at_micros),
        Edit::Move { event_id, at_micros } => Kind::Move(Move { event_id: Some(event_bytes(event_id)), at_micros: Some(*at_micros) }),
        Edit::Cancel { event_id } => Kind::Cancel(event_bytes(event_id)),
        Edit::SetAtCommit { plus_micros } => Kind::SetAtCommitTimePlusMicros(*plus_micros),
        Edit::MoveAtCommit { event_id, plus_micros } => Kind::MoveAtCommit(MoveAtCommit {
            event_id: Some(event_bytes(event_id)), commit_time_plus_micros: Some(*plus_micros),
        }),
        Edit::SetMinimum { at_micros, plus_micros } => Kind::SetMinimum(SetMinimum {
            at_micros: Some(*at_micros), commit_time_plus_micros: Some(*plus_micros),
        }),
    };
    proto::RowDeadlineEdit {
        address: Some(row_deadline_address(&asked.address)), edit: Some(proto::DeadlineEdit { kind: Some(kind) }),
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures tells(out, *edited)))]
pub(crate) fn row_deadline(edited: &RowDeadlineEdited) -> proto::RowDeadlineEdited {
    proto::RowDeadlineEdited {
        mutation_ordinal: Some(edited.mutation_ordinal),
        address: Some(row_deadline_address(&edited.address)),
        armed: match edited.armed { Some(held) => Some(armed(held)), None => None },
        minimum_arm: match edited.minimum_arm { Some(arm) => Some(minimum_arm(arm)), None => None },
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures tells_cancelled(out, *cancelled)))]
pub(crate) fn row_deadline_cancelled(cancelled: &RowDeadlineCancelled) -> proto::RowDeadlineCancelled {
    proto::RowDeadlineCancelled {
        mutation_ordinal: Some(cancelled.mutation_ordinal),
        address: Some(row_deadline_address(&cancelled.address)),
        armed: Some(armed(cancelled.armed)),
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures ends(out, *cancelled)))]
pub(crate) fn cancelled_deadline(cancelled: &CancelledDeadline) -> proto::CancelledDeadline {
    proto::CancelledDeadline {
        address: Some(row_deadline_address(&cancelled.address)), armed: Some(armed(cancelled.armed)),
    }
}

/// The address that a stored one says. The text says what a refused one lacks, here and below.
#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures
    out matches Ok(address) ==> message is Some && address_says(message->0, address),
    out is Err && message is Some ==> forall|address: RowDeadlineAddress| !#[trigger] address_says(message->0, address),
))]
pub(super) fn address_said(message: Option<proto::RowDeadlineAddress>) -> Result<RowDeadlineAddress, &'static str> {
    let message = match message { Some(message) => message, None => return Err(NO_ADDRESS) };
    let table = match message.table { Some(table) => table, None => return Err(NO_TABLE) };
    let schema = match table.schema { Some(schema) => schema, None => return Err(NO_SCHEMA) };
    let name = match table.table { Some(name) => name, None => return Err(NO_TABLE_NAME) };
    let key = match message.key { Some(key) => key, None => return Err(NO_KEY) };
    let role = match message.role { Some(role) => role, None => return Err(NO_ROLE) };
    Ok(RowDeadlineAddress { key: Key { table: TableRef { schema, table: name }, bytes: Bytes::from(key) }, role })
}

/// The event that 16 bytes name.
#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures
    out matches Some(event) ==> event_says(Some(message), event),
    out is None ==> forall|event: Uuid| !#[trigger] event_says(Some(message), event),
))]
fn event_said(message: Vec<u8>) -> Option<Uuid> {
    match fixed::<16>(message.as_slice()) {
        Some(bytes) => Some(Uuid::from_bytes(bytes)),
        None => {
            #[cfg(all(verus_keep_ghost, stored_words_model))]
            proof! {
                assert forall|event: Uuid| !#[trigger] event_says(Some(message), event) by {
                    broadcast use vstd::array::array_len_matches_n;
                    assert(event.text().len() == 16);
                }
            }
            None
        }
    }
}

/// The schedule that a stored one says. It lacks its instant first, then its event.
#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures
    out matches Ok(armed) ==> armed_says(message, armed),
    out is Err ==> forall|armed: Armed| !#[trigger] armed_says(message, armed),
))]
fn armed_said(message: proto::ArmedDeadline, names: Names) -> Result<Armed, &'static str> {
    let at_micros = match message.at_micros { Some(at) => at, None => return Err(names.instant) };
    let event = match message.event_id { Some(event) => event, None => return Err(names.event) };
    match event_said(event) { Some(event_id) => Ok(Armed { at_micros, event_id }), None => Err(NO_EVENT_ID) }
}

/// The schedule of a cancelled deadline.
#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures
    out matches Ok(armed) ==> message is Some && armed_says(message->0, armed),
    out is Err && message is Some ==> forall|armed: Armed| !#[trigger] armed_says(message->0, armed),
))]
pub(super) fn cancelled_schedule_said(message: Option<proto::ArmedDeadline>) -> Result<Armed, &'static str> {
    match message { Some(message) => armed_said(message, CANCELLED), None => Err(NO_CANCELLED_SCHEDULE) }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures
    out matches Ok(edit) ==> edit_says(kind, edit),
    out is Err ==> forall|edit: Edit<i64>| !#[trigger] edit_says(kind, edit),
))]
fn edit_said(kind: Kind) -> Result<Edit<i64>, &'static str> {
    match kind {
        Kind::SetAtMicros(at_micros) => Ok(Edit::Set { at_micros }),
        Kind::Move(moved) => {
            let event = match moved.event_id { Some(event) => event, None => return Err(NO_MOVED_EVENT) };
            let event_id = match event_said(event) { Some(event_id) => event_id, None => return Err(NO_EDITED_EVENT) };
            match moved.at_micros { Some(at_micros) => Ok(Edit::Move { event_id, at_micros }), None => Err(NO_MOVED_INSTANT) }
        }
        Kind::Cancel(event) => match event_said(event) { Some(event_id) => Ok(Edit::Cancel { event_id }), None => Err(NO_EDITED_EVENT) },
        Kind::SetAtCommitTimePlusMicros(plus_micros) => Ok(Edit::SetAtCommit { plus_micros }),
        Kind::MoveAtCommit(moved) => {
            let event = match moved.event_id { Some(event) => event, None => return Err(NO_MOVED_EVENT) };
            let event_id = match event_said(event) { Some(event_id) => event_id, None => return Err(NO_EDITED_EVENT) };
            match moved.commit_time_plus_micros {
                Some(plus_micros) => Ok(Edit::MoveAtCommit { event_id, plus_micros }),
                None => Err(NO_MOVED_OFFSET),
            }
        }
        Kind::SetMinimum(terms) => {
            let at_micros = match terms.at_micros { Some(at) => at, None => return Err(NO_MINIMUM_INSTANT) };
            match terms.commit_time_plus_micros {
                Some(plus_micros) => Ok(Edit::SetMinimum { at_micros, plus_micros }),
                None => Err(NO_MINIMUM_OFFSET),
            }
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures
    out matches Ok(edit) ==> asks(message, edit),
    out is Err ==> forall|edit: RowDeadlineEdit| !#[trigger] asks(message, edit),
))]
pub(super) fn row_deadline_edit_said(message: proto::RowDeadlineEdit) -> Result<RowDeadlineEdit, &'static str> {
    let address = match address_said(message.address) { Ok(address) => address, Err(lack) => return Err(lack) };
    let edit = match message.edit { Some(edit) => edit, None => return Err(NO_EDIT) };
    let kind = match edit.kind { Some(kind) => kind, None => return Err(NO_KIND) };
    match edit_said(kind) { Ok(edit) => Ok(RowDeadlineEdit { address, edit }), Err(lack) => Err(lack) }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures
    out is Ok ==> selected_schedule(message.minimum_arm is Some, message.armed is Some),
    out matches Ok(edited) ==> tells(message, edited) && stands(edited),
    out is Err ==> forall|edited: RowDeadlineEdited| stands(edited) ==> !#[trigger] tells(message, edited),
))]
pub(super) fn row_deadline_said(message: proto::RowDeadlineEdited) -> Result<RowDeadlineEdited, &'static str> {
    let minimum_arm = match message.minimum_arm {
        Some(code) => match minimum_arm_said(code) { Some(arm) => Some(arm), None => return Err(NO_ARM) },
        None => None,
    };
    if minimum_arm.is_some() && message.armed.is_none() { return Err(NO_SCHEDULE_FOR_ARM); }
    let mutation_ordinal = match message.mutation_ordinal { Some(ordinal) => ordinal, None => return Err(NO_ORDINAL) };
    let address = match address_said(message.address) { Ok(address) => address, Err(lack) => return Err(lack) };
    let armed = match message.armed {
        Some(armed) => match armed_said(armed, ARMED) { Ok(armed) => Some(armed), Err(lack) => return Err(lack) },
        None => None,
    };
    Ok(RowDeadlineEdited { mutation_ordinal, address, armed, minimum_arm })
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures
    out matches Ok(cancelled) ==> tells_cancelled(message, cancelled),
    out is Err ==> forall|cancelled: RowDeadlineCancelled| !#[trigger] tells_cancelled(message, cancelled),
))]
pub(super) fn row_deadline_cancelled_said(message: proto::RowDeadlineCancelled) -> Result<RowDeadlineCancelled, &'static str> {
    let armed = match message.armed { Some(armed) => armed, None => return Err(NO_CANCELLED_SCHEDULE) };
    let mutation_ordinal = match message.mutation_ordinal { Some(ordinal) => ordinal, None => return Err(NO_CANCELLED_ORDINAL) };
    let address = match address_said(message.address) { Ok(address) => address, Err(lack) => return Err(lack) };
    match armed_said(armed, CANCELLED) {
        Ok(armed) => Ok(RowDeadlineCancelled { mutation_ordinal, address, armed }),
        Err(lack) => Err(lack),
    }
}

#[cfg(test)]
mod tests {
    use rtdb_typed_model::submit::DeadlineMinimumArm;

    use super::*;

    fn address() -> RowDeadlineAddress {
        RowDeadlineAddress { key: Key { table: TableRef::new("app", "orders"), bytes: Bytes::from(vec![1, 2]) }, role: "due".into() }
    }

    #[test]
    fn a_deadline_comes_back_and_a_refused_one_says_what_it_lacks() {
        let event_id = Uuid::from_u128(7);
        for edit in [
            Edit::Set { at_micros: 1 }, Edit::Move { event_id, at_micros: 2 }, Edit::Cancel { event_id }, Edit::SetAtCommit { plus_micros: 3 },
            Edit::MoveAtCommit { event_id, plus_micros: 4 }, Edit::SetMinimum { at_micros: 5, plus_micros: 6 },
        ] {
            let asked = RowDeadlineEdit { address: address(), edit };
            assert_eq!(row_deadline_edit_said(row_deadline_edit(&asked)), Ok(asked));
        }
        let edited = RowDeadlineEdited {
            mutation_ordinal: 9, address: address(), armed: Some(Armed { at_micros: 5, event_id }), minimum_arm: Some(DeadlineMinimumArm::Absolute),
        };
        let stored = row_deadline(&edited);
        assert_eq!(row_deadline_said(stored.clone()), Ok(edited));
        let refused = |spoil: fn(&mut proto::RowDeadlineEdited)| {
            let mut stored = stored.clone();
            spoil(&mut stored);
            row_deadline_said(stored).unwrap_err()
        };
        assert_eq!(refused(|stored| stored.minimum_arm = Some(0)), NO_ARM);
        assert_eq!(refused(|stored| stored.armed = None), NO_SCHEDULE_FOR_ARM);
        assert_eq!(refused(|stored| stored.address = None), NO_ADDRESS);
        assert_eq!(refused(|stored| stored.armed.as_mut().unwrap().at_micros = None), ARMED.instant);
        assert_eq!(refused(|stored| stored.armed.as_mut().unwrap().event_id = Some(vec![0; 15])), NO_EVENT_ID);
        assert_eq!(cancelled_schedule_said(None), Err(NO_CANCELLED_SCHEDULE));
    }
}
