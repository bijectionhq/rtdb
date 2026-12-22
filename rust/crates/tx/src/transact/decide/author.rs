//! Who wrote the effects that a decision stages.
//!
//! A decision reaches staging with its [`Author`]. A client's comes from [`rtdb_typed::client_write`], which cleared every
//! table and unit it names. The database's own comes from the two writers in this directory, `resolve` and `router`.

use rtdb_typed::client_write::{Admitted, Cleared, Denied, clear_untyped};
use rtdb_value::error::{Anomaly, Result};

use crate::{errors::invalid_record, record_effect::Effect};
use super::super::{Cell, Effects, RowEffect};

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

impl<'a> ClearedArm<'a> {
    pub(in crate::transact) fn of(effects: &'a Effects) -> Result<Self> {
        let units = effects.rows.iter().filter_map(|effect| match effect {
            RowEffect::Put { rows, .. } => Some(rows),
            _ => None,
        }).flatten().filter_map(|row| match row.cells.get(rtdb_typed::model::UNITS) {
            Some(Cell::Value(units)) => Some(crate::erased_units::row_units(Some(units))),
            _ => None,
        }).flatten();
        let cleared = clear_untyped(effects.tables(), units).map_err(|denied| match denied {
            Denied::Table => Anomaly::from_code(crate::errors::SYSTEM_TABLE,
                "A system table takes no write of a transaction, and a typed table only a typed submission's"),
            Denied::Unit => Anomaly::from_code(crate::errors::WRITE_SCOPE, "The row operation is outside the write scope"),
        })?;
        Ok(Self { effects, cleared })
    }

    pub(in crate::transact) fn effects(&self) -> &'a Effects { self.effects }

    pub(in crate::transact) fn author(&self) -> Author { Author::Client(self.cleared) }
}
