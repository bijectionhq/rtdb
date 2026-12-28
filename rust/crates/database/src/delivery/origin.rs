use rtdb_domain::relay::relay_witness::RelayWitness;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A routed read gets thirty seconds from the keeper floor.
/// The round's uncertainty consumes part of that window (RTDB.System.Assumptions.relay_budget_after_uncertainty).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(w) => w.floor_us == floor && w.ceiling_us == ceiling
            && w.deadline_us as int == floor as int + 30_000_000,
        None => floor as int + 30_000_000 > i64::MAX as int,
    },
))]
pub fn origin_witness(floor: i64, ceiling: i64) -> Option<RelayWitness> {
    RelayWitness::capped(floor, ceiling, 30_000_000)
}
