//! Who wrote the effects that a decision stages.
//!
//! A decision reaches staging with its [`Author`]. A client's comes from [`rtdb_bounds::client_write`], which cleared every
//! table it names and every unit of a typed one. The database's own comes from the two writers in this directory, `resolve` and `router`.

#![allow(unexpected_cfgs)]

#[path = "author_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod author_step;
use author_step::UntypedPut;

use rtdb_query::client_write::{clear_untyped, Admitted, Cleared};
use rtdb_schema::model::UNITS;
use rtdb_storage_encoding::key_id::untyped_row_keeps_units;
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::id::EntityId};

use crate::{errors::invalid_record, record_effect::Effect};
use super::super::{Cell, Effects, Row, RowEffect};

pub(crate) type Author = author_step::Writer<Cleared, Engine>;

#[cfg(test)]
#[test]
fn the_default_author_can_stage_only_an_empty_batch() {
    let author = Author::default();
    assert!(matches!(author, Author::Nobody));
    assert!(author_step::stage(&author, &[()]).is_err());
    assert!(author.stages(&[]).is_ok());
}

impl Author {
    pub(in crate::transact) fn typed(admitted: &Admitted<'_>) -> Self { author_step::client(admitted.cleared()) }

    /// Admits `effects` to staging.
    pub(in crate::transact) fn stages(self, effects: &[Effect]) -> Result<()> {
        author_step::stage(&self, effects).map_err(|()| invalid_record())
    }
}

/// The database's own writes. Only the decisions of this directory make one.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Engine(());

impl Engine {
    pub(super) fn writes() -> Author { Author::Engine(Self(())) }
}

/// One arm of an untyped write, cleared whole before any of it runs.
pub(in crate::transact) struct ClearedArm<'a> {
    effects: &'a Effects,
    cleared: Cleared,
}

/// Whether `row` would store a unit. A SQL update copies the cells that it does not set, so it brings the unit of a row that an
/// earlier build stored, or a null. A cell of another form than a list of units is refused like a unit.
fn names_a_unit(row: &Row) -> bool {
    matches!(row.cells.get(UNITS), Some(Cell::Value(units)) if !crate::erased_units::names_no_unit(Some(units)))
}

fn untyped_rows(rows: &[Row]) -> UntypedPut {
    let unit = rows.iter().any(names_a_unit);
    let binary = !unit && rows.iter().any(|row| matches!(row.id, EntityId::Binary(_)));
    author_step::untyped_put(unit, binary)
}

fn require_untyped_rows(rows: &[Row]) -> Result<()> {
    match untyped_rows(rows) {
        UntypedPut::Clear => Ok(()),
        UntypedPut::Unit => Err(untyped_row_keeps_units()),
        UntypedPut::BinaryId => Err(Anomaly::invalid_entity_id("An ID must be a string, keyword, signed integer, or UUID")),
    }
}

impl<'a> ClearedArm<'a> {
    pub(in crate::transact) fn of(effects: &'a Effects) -> Result<Self> {
        let cleared = clear_untyped(effects.tables()).ok_or_else(|| Anomaly::from_code(crate::errors::SYSTEM_TABLE,
            "A system table takes no write of a transaction, and a typed table only a typed submission's"))?;
        for effect in &effects.rows {
            if let RowEffect::Put { rows, .. } = effect { require_untyped_rows(rows)?; }
        }
        Ok(Self { effects, cleared })
    }

    pub(in crate::transact) fn effects(&self) -> &'a Effects { self.effects }

    pub(in crate::transact) fn author(&self) -> Author { author_step::client(self.cleared) }
}
