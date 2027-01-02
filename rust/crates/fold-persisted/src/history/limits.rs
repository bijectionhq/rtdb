//! Resident register limits enforced when folding and installing a head.

use rtdb_value::error::{Anomaly, Result};

use crate::fold_meta_step::{self, MapLimit, PinLimit};
use super::{Definitions, Retention};

/// One cap per DbHead map (G20). Anything else that would grow with rows or batches is not held here at all.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeadLimits {
    pub tables: usize,
    pub definitions_per_table: usize,
    pub scoped_holds: usize,
    /// The pin register's budget per class (R45).
    pub pins: rtdb_history::history_pin::PinLimits,
    /// Resident series metadata reserved for a decision that puts samples. Replay never refuses by this limit.
    pub instant_series_bytes: usize,
}

impl Default for HeadLimits {
    fn default() -> Self {
        Self {
            tables: 16_384, definitions_per_table: 256, scoped_holds: 256,
            pins: rtdb_history::history_pin::DEFAULT_PIN_LIMITS,
            instant_series_bytes: rtdb_series::instant::MAX_INSTANT_SERIES_BYTES,
        }
    }
}

/// Refuses once a register holds more than its cap allows (G20): every fold of a control record checks it
/// after the record's effect, so a refusal leaves the previous head standing.
pub(crate) fn require_limits(limits: &HeadLimits, definitions: &Definitions, retention: &Retention) -> Result<()> {
    require_limits_with_tables(limits, definitions.tables.len(), retention)
}

pub(crate) fn require_limits_with_tables(limits: &HeadLimits, tables: usize, retention: &Retention) -> Result<()> {
    use rtdb_history::history_pin::{PinClass, PinOccupancy, class_refusal};
    use rtdb_storage_encoding::budget::count_admits;

    let map = match fold_meta_step::map_limit(
        tables, limits.tables, retention.scoped.len(), limits.scoped_holds,
    ) {
        MapLimit::Tables => "tables",
        MapLimit::ScopedHolds => "scoped-holds",
        MapLimit::CheckPins => {
            let held = PinOccupancy::after_settlement(retention.pins.values());
            let fits = |class| count_admits(0, held.of_class(class), limits.pins.of(class));
            let class = match fold_meta_step::pin_limit(
                fits(PinClass::Read), fits(PinClass::Durable), fits(PinClass::System),
            ) {
                PinLimit::Read => PinClass::Read,
                PinLimit::Durable => PinClass::Durable,
                PinLimit::System => PinClass::System,
                PinLimit::WithinBudget => return Ok(()),
            };
            return Err(class_refusal(class));
        }
    };
    Err(Anomaly::from_code(crate::errors::FOLD_META_FULL, format!("The database's {map} budget is full"))
        .with_context("map", map.into()))
}

/// A hold that names a row reached a fold with no catalog to key it by: no transaction's write carried it.
pub(crate) fn unaddressed() -> Anomaly {
    Anomaly::from_code(crate::errors::UNADDRESSED_EFFECT, "A hold names a row no write keyed")
}
