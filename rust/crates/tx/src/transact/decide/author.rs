//! Who wrote the effects that a decision stages.
//!
//! A decision reaches staging with its [`Author`]. A client's comes from [`rtdb_typed::client_write`], which cleared every
//! table it names and every unit of a typed one. The database's own comes from the two writers in this directory, `resolve` and `router`.

use rtdb_typed::{client_write::{Admitted, Cleared, clear_untyped}, model::UNITS};
use rtdb_value::{error::{Anomaly, Result}, id::EntityId, unit_digest::untyped_row_keeps_units};

use crate::{errors::invalid_record, record_effect::Effect};
use super::super::{Cell, Effects, Row, RowEffect};

#[derive(Clone, Copy, Debug, Default)]
pub(crate) enum Author {
    Client(Cleared),
    Engine(Engine),
    /// A recorded refusal, which writes its receipt and no other row.
    #[default]
    Nobody,
}

impl Author {
    pub(in crate::transact) fn typed(admitted: &Admitted<'_>) -> Self { Self::Client(admitted.cleared()) }

    /// Admits `effects` to staging.
    pub(in crate::transact) fn stages(self, effects: &[Effect]) -> Result<()> {
        match self {
            Self::Client(_) | Self::Engine(_) => Ok(()),
            Self::Nobody if effects.is_empty() => Ok(()),
            Self::Nobody => Err(invalid_record()),
        }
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

impl<'a> ClearedArm<'a> {
    pub(in crate::transact) fn of(effects: &'a Effects) -> Result<Self> {
        let cleared = clear_untyped(effects.tables()).ok_or_else(|| Anomaly::from_code(crate::errors::SYSTEM_TABLE,
            "A system table takes no write of a transaction, and a typed table only a typed submission's"))?;
        for effect in &effects.rows {
            if let RowEffect::Put { rows, .. } = effect && rows.iter().any(names_a_unit) {
                return Err(untyped_row_keeps_units());
            }
            // A byte id is the key of a typed row, and staging stores a row by the kind of its id.
            if let RowEffect::Put { rows, .. } = effect && rows.iter().any(|row| matches!(row.id, EntityId::Binary(_))) {
                return Err(Anomaly::invalid_entity_id("An ID must be a string, keyword, signed integer, or UUID"));
            }
        }
        Ok(Self { effects, cleared })
    }

    pub(in crate::transact) fn effects(&self) -> &'a Effects { self.effects }

    pub(in crate::transact) fn author(&self) -> Author { Author::Client(self.cleared) }
}
