//! One native mutation, before decoding any of its fields or consuming a row batch.
#![allow(unexpected_cfgs)]

use super::proto::{self, mutation::Op};
#[cfg(all(verus_keep_ghost, w13_c10_steps_model))]
use vstd::prelude::*;

pub(super) enum Action<'a> {
    Schema(Schema<'a>),
    Row(RowEdit<'a>),
    OrderedFloor,
    Statement,
    Missing,
}

pub(super) enum Schema<'a> {
    Define(&'a proto::TableDef),
    RequireUnique(&'a proto::UniqueCondition),
    DropTable(&'a proto::DropTable),
}

pub(super) enum Update<'a> {
    InstantSeries(&'a proto::InstantSeriesEdit),
    DeleteRow(&'a proto::Delete),
    Retract(&'a proto::Retract),
    AtomicAdd(&'a proto::AtomicAdd),
}

pub(super) enum RowEdit<'a> {
    Put(&'a proto::Put),
    Update(Update<'a>),
    Erase(&'a proto::EraseScope),
}

/// A floor belongs to ordered control. Statement operations cannot enter a native transaction.
/// Each accepted operation retains the original payload for its own decoder.
#[cfg_attr(all(verus_keep_ghost, w13_c10_steps_model), verus_spec(out => ensures
    match op {
        None => out is Missing,
        Some(operation) => match operation {
            Op::Define(value) => out == Action::Schema(Schema::Define(value)),
            Op::RequireUnique(value) => out == Action::Schema(Schema::RequireUnique(value)),
            Op::DropTable(value) => out == Action::Schema(Schema::DropTable(value)),
            Op::Put(value) => out == Action::Row(RowEdit::Put(value)),
            Op::InstantSeries(value) => out == Action::Row(RowEdit::Update(Update::InstantSeries(value))),
            Op::DeleteRow(value) => out == Action::Row(RowEdit::Update(Update::DeleteRow(value))),
            Op::Retract(value) => out == Action::Row(RowEdit::Update(Update::Retract(value))),
            Op::AtomicAdd(value) => out == Action::Row(RowEdit::Update(Update::AtomicAdd(value))),
            Op::Erase(value) => out == Action::Row(RowEdit::Erase(value)),
            Op::Floor(_) => out is OrderedFloor,
            Op::PutRows(_) | Op::DeleteRows(_) | Op::EraseRows(_) | Op::Declare(_) => out is Statement,
        },
    },
))]
pub(super) fn action(op: Option<&Op>) -> Action<'_> {
    match op {
        Some(Op::Define(value)) => Action::Schema(Schema::Define(value)),
        Some(Op::RequireUnique(value)) => Action::Schema(Schema::RequireUnique(value)),
        Some(Op::DropTable(value)) => Action::Schema(Schema::DropTable(value)),
        Some(Op::Put(value)) => Action::Row(RowEdit::Put(value)),
        Some(Op::InstantSeries(value)) => Action::Row(RowEdit::Update(Update::InstantSeries(value))),
        Some(Op::DeleteRow(value)) => Action::Row(RowEdit::Update(Update::DeleteRow(value))),
        Some(Op::Retract(value)) => Action::Row(RowEdit::Update(Update::Retract(value))),
        Some(Op::AtomicAdd(value)) => Action::Row(RowEdit::Update(Update::AtomicAdd(value))),
        Some(Op::Erase(value)) => Action::Row(RowEdit::Erase(value)),
        Some(Op::Floor(_)) => Action::OrderedFloor,
        Some(Op::PutRows(_) | Op::DeleteRows(_) | Op::EraseRows(_) | Op::Declare(_)) => Action::Statement,
        None => Action::Missing,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn schema_and_update_keep_their_payload_kind() {
    let drop = Op::DropTable(Default::default());
    assert!(matches!(action(Some(&drop)), Action::Schema(Schema::DropTable(_))));
    let delete = Op::DeleteRow(Default::default());
    assert!(matches!(action(Some(&delete)), Action::Row(RowEdit::Update(Update::DeleteRow(_)))));
}
