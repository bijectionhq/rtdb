//! Logical erasure decisions shared by durable and embedded writers.

use rtdb_value::error::{Anomaly, Result};

pub mod binding;
pub mod dated_work;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod open_units;
pub mod parts;
/// The port the erased-unit rule reads: whether an erase ordered at or before the decision closed `unit`. A port that
/// cannot answer for `unit` (a read beyond what it holds) fails, and the decision fails with it.
pub trait ErasedUnits {
    fn is_erased(&self, unit: &[u8]) -> Result<bool>;
}

/// Refuses `Erased{unit}` for the first of `units` that `ledger` names closed; a port failure passes through. The rule and its
/// contract are [`open_units::open_in_ledger`]'s.
pub fn check_units<'u, L: ErasedUnits + ?Sized>(ledger: &L, units: impl IntoIterator<Item = &'u [u8]>) -> Result<()> {
    let units: Vec<&[u8]> = units.into_iter().collect();
    open_units::open_in_ledger(&units, |unit| ledger.is_erased(unit)).map_err(|barred| match barred {
        open_units::Barred::Closed(unit) => Anomaly::erased(unit.to_vec()),
        open_units::Barred::Unread(error) => error,
    })
}
