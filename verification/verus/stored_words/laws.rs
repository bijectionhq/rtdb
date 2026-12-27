// What a reader of a stored word learns of the word that was written.
//
// Left open: `typed.rs` and `family.rs` refuse a word that is left out or says nothing, and hand the rest to these readers.

use crate::filter::Compare;
use crate::row_deadline::Edit;
use crate::stored_deadlines::{row_deadline, row_deadline_edit, row_deadline_edit_said, row_deadline_said, stands};
use crate::submit::{HistoryWindow, RowDeadlineEdit, RowDeadlineEdited};
use crate::words::*;
use rtdb_tx_contract::proto::{self, history_window::Between};
use vstd::prelude::*;

verus! {

/// Every comparison is read as it was written.
pub(crate) fn a_comparison_comes_back(op: Compare) -> (out: Option<Compare>)
    ensures out == Some(op),
{
    compare_said(compare(op))
}

/// A window is read as it was written, if the reader of its two sides takes the sides that it was given.
pub(crate) fn a_window_comes_back<F: FnOnce(Between) -> Result<HistoryWindow, ()>>(given: HistoryWindow, between: F)
    -> (out: Option<HistoryWindow>)
    requires
        forall|sides: Between| call_requires(between, (sides,)),
        forall|sides: Between, read: Result<HistoryWindow, ()>| #[trigger] call_ensures(between, (sides,), read)
            && sides.not_before is Some && sides.before is Some ==> read is Ok && window_says(proto::history_window::Kind::Between(sides), read->Ok_0),
    ensures out == Some(given),
{
    let wire = window(given);
    match wire.kind {
        Some(kind) => match window_said(kind, between) {
            Ok(read) => Some(read),
            Err(_) => None,
        },
        None => None,
    }
}

/// An outcome that may stand is read as it was written: the same instant, event and row, and the same selected arm.
pub(crate) fn a_deadline_comes_back(edited: &RowDeadlineEdited) -> (out: Option<RowDeadlineEdited>)
    requires stands(*edited),
    ensures out matches Some(read) && read.mutation_ordinal == edited.mutation_ordinal && read.address.role == edited.address.role
        && read.address.key.bytes@ == edited.address.key.bytes@ && read.address.key.table == edited.address.key.table
        && read.minimum_arm == edited.minimum_arm && (read.armed is Some <==> edited.armed is Some)
        && (edited.armed matches Some(armed) ==> read.armed->0.at_micros == armed.at_micros
            && read.armed->0.event_id.text() == armed.event_id.text()),
{
    match row_deadline_said(row_deadline(edited)) {
        Ok(read) => Some(read),
        Err(_) => None,
    }
}

/// An edit is read as an edit of the same kind, and one that names an event still names that one.
pub(crate) fn an_edit_comes_back(asked: &RowDeadlineEdit) -> (out: Option<RowDeadlineEdit>)
    ensures out matches Some(read) && match (asked.edit, read.edit) {
        (Edit::Set { at_micros: x }, Edit::Set { at_micros: y }) => x == y,
        (Edit::Move { event_id: e, at_micros: x }, Edit::Move { event_id: f, at_micros: y }) => e.text() == f.text() && x == y,
        (Edit::Cancel { event_id: e }, Edit::Cancel { event_id: f }) => e.text() == f.text(),
        (Edit::SetAtCommit { plus_micros: x }, Edit::SetAtCommit { plus_micros: y }) => x == y,
        (Edit::MoveAtCommit { event_id: e, plus_micros: x }, Edit::MoveAtCommit { event_id: f, plus_micros: y }) =>
            e.text() == f.text() && x == y,
        (Edit::SetMinimum { at_micros: x, plus_micros: p }, Edit::SetMinimum { at_micros: y, plus_micros: q }) => x == y && p == q,
        _ => false,
    },
{
    match row_deadline_edit_said(row_deadline_edit(asked)) {
        Ok(read) => Some(read),
        Err(_) => None,
    }
}

}
