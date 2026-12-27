//! Admission, work limits and visibility for typed page reads.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if component { None } else { cap }))]
pub(super) fn output_limit(component: bool, cap: Option<u64>) -> Option<u64> {
    if component { None } else { cap }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !scalar || membership || !visible))]
pub(super) fn considers_seek(scalar: bool, membership: bool, visible: bool) -> bool {
    scalar && !membership && visible
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> indexed || (unit && !spatial)))]
pub(super) fn needs_families(indexed: bool, unit: bool, spatial: bool) -> bool {
    !indexed && (!unit || spatial)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !every && families == 0))]
pub(super) fn opens_places(every: bool, families: usize) -> bool {
    every || families != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> indexed || seek || !every_place))]
pub(super) fn whole_table(indexed: bool, seek: bool, every_place: bool) -> bool {
    !indexed && !seek && every_place
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> staged || !seek))]
pub(super) fn indexed_input(staged: bool, seek: bool) -> bool {
    !staged && seek
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> entries == 0 || !ordered))]
pub(super) fn reports_section(entries: u64, ordered: bool) -> bool {
    entries > 0 && ordered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> complete || examined != limit))]
pub(super) fn aggregate_stops(complete: bool, examined: usize, limit: usize) -> bool {
    !complete && examined == limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> rows == 0 || !grouped))]
pub(super) fn takes_group(rows: u64, grouped: bool) -> bool {
    rows != 0 && grouped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> held >= limit))]
pub(super) fn batch_has_room(held: usize, limit: usize) -> bool {
    held < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !recorded || !hidden))]
pub(super) fn empty_replay(recorded: bool, hidden: bool) -> bool {
    recorded && hidden
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !all_rows || places == 0 || exact))]
pub(super) fn loads_routers(all_rows: bool, places: usize, exact: bool) -> bool {
    all_rows && places > 0 && !exact
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !all_rows || staged || temporal))]
pub(super) fn samples_text(all_rows: bool, staged: bool, temporal: bool) -> bool {
    all_rows && !staged && !temporal
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> same_id && same_place))]
pub(super) fn wrong_posting(same_id: bool, same_place: bool) -> bool {
    !same_id || !same_place
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !groups || !carries))]
pub(super) fn reads_group_carry(groups: bool, carries: bool) -> bool {
    groups && carries
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_batches_stop_and_complete_aggregates_keep_reading() {
        assert!(!batch_has_room(8, 8));
        assert!(aggregate_stops(false, 8, 8));
        assert!(!aggregate_stops(true, 8, 8));
    }
}
