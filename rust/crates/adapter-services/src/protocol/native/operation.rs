//! One native mutation, before decoding any of its fields or consuming a row batch.
#![allow(unexpected_cfgs)]

use super::proto::{self, mutation::Op};
#[cfg(all(verus_keep_ghost, w13_c10_steps_model))]
use vstd::prelude::*;

pub(super) enum Action<'a> {
    Define(&'a proto::TableDef),
    RequireUnique(&'a proto::UniqueCondition),
    DropTable(&'a proto::DropTable),
    Row(RowEdit<'a>),
    OrderedFloor,
    Statement,
    Missing,
}

pub(super) enum RowEdit<'a> {
    Put(&'a proto::Put),
    InstantSeries(&'a proto::InstantSeriesEdit),
    DeleteRow(&'a proto::Delete),
    Retract(&'a proto::Retract),
    AtomicAdd(&'a proto::AtomicAdd),
    Erase(&'a proto::EraseScope),
}

/// A floor belongs to ordered control. Statement operations cannot enter a native transaction.
/// Each accepted operation retains the original payload for its own decoder.
#[cfg_attr(all(verus_keep_ghost, w13_c10_steps_model), verus_spec(out => ensures
    match op {
        None => out is Missing,
        Some(operation) => match operation {
            Op::Define(value) => out == Action::Define(value),
            Op::RequireUnique(value) => out == Action::RequireUnique(value),
            Op::DropTable(value) => out == Action::DropTable(value),
            Op::Put(value) => out == Action::Row(RowEdit::Put(value)),
            Op::InstantSeries(value) => out == Action::Row(RowEdit::InstantSeries(value)),
            Op::DeleteRow(value) => out == Action::Row(RowEdit::DeleteRow(value)),
            Op::Retract(value) => out == Action::Row(RowEdit::Retract(value)),
            Op::AtomicAdd(value) => out == Action::Row(RowEdit::AtomicAdd(value)),
            Op::Erase(value) => out == Action::Row(RowEdit::Erase(value)),
            Op::Floor(_) => out is OrderedFloor,
            Op::PutRows(_) | Op::DeleteRows(_) | Op::EraseRows(_) | Op::Declare(_) => out is Statement,
        },
    },
))]
pub(super) fn action(op: Option<&Op>) -> Action<'_> {
    match op {
        Some(Op::Define(value)) => Action::Define(value),
        Some(Op::RequireUnique(value)) => Action::RequireUnique(value),
        Some(Op::DropTable(value)) => Action::DropTable(value),
        Some(Op::Put(value)) => Action::Row(RowEdit::Put(value)),
        Some(Op::InstantSeries(value)) => Action::Row(RowEdit::InstantSeries(value)),
        Some(Op::DeleteRow(value)) => Action::Row(RowEdit::DeleteRow(value)),
        Some(Op::Retract(value)) => Action::Row(RowEdit::Retract(value)),
        Some(Op::AtomicAdd(value)) => Action::Row(RowEdit::AtomicAdd(value)),
        Some(Op::Erase(value)) => Action::Row(RowEdit::Erase(value)),
        Some(Op::Floor(_)) => Action::OrderedFloor,
        Some(Op::PutRows(_) | Op::DeleteRows(_) | Op::EraseRows(_) | Op::Declare(_)) => Action::Statement,
        None => Action::Missing,
    }
}
