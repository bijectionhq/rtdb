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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> primary || indexed || (unit && !spatial)))]
pub(super) fn needs_families(indexed: bool, unit: bool, spatial: bool, primary: bool) -> bool {
    !primary && !indexed && (!unit || spatial)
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

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Boundary {
    Take,
    Drain,
    Stop,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: served_page = RTDB.Read.PageLaws.drainRegion
pub open spec fn drain_region(behind: bool, queued: usize) -> bool {
    behind && queued > 0
}
}

/// A head past the page cannot displace an earlier candidate still awaiting hydration.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Take) == !behind,
    (out is Drain) == drain_region(behind, queued),
    (out is Stop) == (behind && queued == 0),
))]
pub(super) fn region_boundary(behind: bool, queued: usize) -> Boundary {
    if !behind { Boundary::Take }
    else if queued == 0 { Boundary::Stop }
    else { Boundary::Drain }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (sought == Some(posted))))]
// lean-link: served_page = RTDB.Read.PageLaws.regionCell
pub(super) fn region_cell(sought: Option<u64>, posted: u64) -> bool {
    matches!(sought, Some(cell) if cell == posted)
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BatchMode {
    Sequence,
    Expand,
    Direct,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: served_page = RTDB.Read.PageLaws.expandBatch
pub open spec fn expand_batch(joins: bool, fusion: bool) -> bool {
    !joins && fusion
}
}

/// A join depends on its left page, even when the batch also contains a fusion.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Sequence) == joins,
    (out is Expand) == expand_batch(joins, fusion),
    (out is Direct) == (!joins && !fusion),
))]
pub(super) fn batch_mode(joins: bool, fusion: bool) -> BatchMode {
    if joins { BatchMode::Sequence }
    else if fusion { BatchMode::Expand }
    else { BatchMode::Direct }
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: served_page = RTDB.Read.PageLaws.showCosts
pub open spec fn show_costs(allowed: bool, partitioned: bool, expires: bool) -> bool {
    allowed && !(partitioned || expires)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == show_costs(allowed, partitioned, expires)))]
pub(super) fn cost_alternatives(allowed: bool, partitioned: bool, expires: bool) -> bool {
    allowed && !partitioned && !expires
}

/// A scan receipt also needs database scope, even when the table alone permits costs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (table && database)))]
// lean-link: served_page = RTDB.Read.PageLaws.scanCosts
pub(super) fn scan_costs(table: bool, database: bool) -> bool {
    database && table
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !allowed || alternatives == 0))]
pub(super) fn compare_seeks(allowed: bool, alternatives: usize) -> bool {
    alternatives != 0 && allowed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> indexed || families == 0 || !id_order || unit))]
pub(super) fn primary_families(indexed: bool, families: usize, id_order: bool, unit: bool) -> bool {
    !indexed && families > 0 && id_order && !unit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> allowed,
    out matches Some(count) ==> count as int == if limit as int + 1025 > usize::MAX {
        usize::MAX as int
    } else { limit as int + 1025 },
))]
pub(super) fn family_probe(allowed: bool, limit: usize) -> Option<usize> {
    if !allowed { return None; }
    Some(if limit > usize::MAX - 1025 { usize::MAX } else { limit + 1025 })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !place || !valid || (indexed && !in_window)))]
pub(super) fn count_input(place: bool, valid: bool, indexed: bool, in_window: bool) -> bool {
    place && valid && (!indexed || in_window)
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ScalarPath {
    Table { displaced: bool },
    Ordered,
    Partition,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Table) == every,
    out matches ScalarPath::Table { displaced } ==> displaced == seek,
    (out is Ordered) == (!every && seek),
    (out is Partition) == (!every && !seek),
))]
pub(super) fn scalar_path(every: bool, seek: bool) -> ScalarPath {
    if every { ScalarPath::Table { displaced: seek } }
    else if seek { ScalarPath::Ordered }
    else { ScalarPath::Partition }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ReceiptAction {
    DisplaceSeek,
    Keep,
    Plan,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: served_page = RTDB.Read.PageLaws.reuseReceipt
pub open spec fn reuse_receipt(displaced: bool, recorded: bool) -> bool {
    recorded && !displaced
}
}

/// A shared table read supersedes even a seek that already has a costed receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is DisplaceSeek) == (path == (ScalarPath::Table { displaced: true })),
    (out is Keep) == reuse_receipt(path == (ScalarPath::Table { displaced: true }), recorded),
    (out is Plan) == (!recorded && path != (ScalarPath::Table { displaced: true })),
))]
pub(super) fn scalar_receipt(path: ScalarPath, recorded: bool) -> ReceiptAction {
    match path {
        ScalarPath::Table { displaced: true } => ReceiptAction::DisplaceSeek,
        ScalarPath::Table { displaced: false } | ScalarPath::Ordered | ScalarPath::Partition => {
            if recorded { ReceiptAction::Keep } else { ReceiptAction::Plan }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> every || place != Some(false)))]
pub(super) fn needs_point(every: bool, place: Option<bool>) -> bool {
    !every && matches!(place, Some(false))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (member && valid && expires > at),
    out matches Some(time) ==> time == expires,
))]
pub(super) fn membership_deadline(member: bool, valid: bool, expires: i64, at: i64) -> Option<i64> {
    if member && valid && at < expires { Some(expires) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !holds_unit || !valid))]
pub(super) fn unit_candidate(holds_unit: bool, valid: bool) -> bool {
    holds_unit && valid
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TableRoute {
    Series,
    Hidden,
    Sections,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Series) == series,
    (out is Hidden) == (!series && !allowed),
    (out is Sections) == (!series && allowed),
))]
pub(super) fn table_route(series: bool, allowed: bool) -> TableRoute {
    if series { TableRoute::Series }
    else if allowed { TableRoute::Sections }
    else { TableRoute::Hidden }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !every && !matches_family))]
pub(super) fn discovered_place(every: bool, matches_family: bool) -> bool {
    every || matches_family
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: served_page = RTDB.Read.PageLaws.usesExpiryFloor
pub open spec fn uses_expiry_floor(expires: bool, series: bool) -> bool {
    expires || series
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= cut, out >= captured, out == cut || out == captured,
))]
pub(super) fn expiry_floor(cut: i64, captured: i64) -> i64 {
    if captured > cut { captured } else { cut }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if uses_expiry_floor(expires, series) && captured > cut { captured } else { cut },
))]
pub(super) fn page_time(cut: i64, captured: i64, expires: bool, series: bool) -> i64 {
    if expires || series { expiry_floor(cut, captured) } else { cut }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !allowed || !posting))]
pub(super) fn opens_units(allowed: bool, posting: bool) -> bool {
    allowed && posting
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if allowed { Some(value) } else { None }))]
pub(super) fn disclosed<T>(allowed: bool, value: T) -> Option<T> {
    if allowed { Some(value) } else { None }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_whole_read_displaces_a_seek_and_subsumes_its_points() {
        assert!(matches!(scalar_path(true, true), ScalarPath::Table { displaced: true }));
        assert!(matches!(scalar_path(true, false), ScalarPath::Table { displaced: false }));
        assert!(matches!(scalar_path(false, true), ScalarPath::Ordered));
        assert!(matches!(scalar_path(false, false), ScalarPath::Partition));
        assert!(!needs_point(true, Some(false)));
        assert!(!needs_point(false, Some(true)));
        assert!(!needs_point(false, None));
        assert!(needs_point(false, Some(false)));
    }

    #[test]
    fn a_displaced_seek_loses_its_receipt_even_if_already_costed() {
        for recorded in [false, true] {
            assert!(matches!(scalar_receipt(scalar_path(true, true), recorded), ReceiptAction::DisplaceSeek));
        }
        for path in [scalar_path(false, true), scalar_path(false, false), scalar_path(true, false)] {
            assert!(matches!(scalar_receipt(path, true), ReceiptAction::Keep));
            assert!(matches!(scalar_receipt(path, false), ReceiptAction::Plan));
        }
    }

    #[test]
    fn only_a_valid_member_can_advance_the_next_deadline() {
        assert_eq!(membership_deadline(true, true, 5, 5), None);
        assert_eq!(membership_deadline(true, true, 6, 5), Some(6));
        assert_eq!(membership_deadline(false, true, 6, 5), None);
        assert_eq!(membership_deadline(true, false, 6, 5), None);
    }

    #[test]
    fn hydration_rechecks_unit_and_validity() {
        assert!(unit_candidate(true, true));
        assert!(!unit_candidate(true, false));
        assert!(!unit_candidate(false, true));
    }

    #[test]
    fn series_use_their_own_selection_and_only_allowed_tables_open_sections() {
        assert!(matches!(table_route(true, false), TableRoute::Series));
        assert!(matches!(table_route(true, true), TableRoute::Series));
        assert!(matches!(table_route(false, false), TableRoute::Hidden));
        assert!(matches!(table_route(false, true), TableRoute::Sections));
        assert!(discovered_place(true, false));
        assert!(discovered_place(false, true));
        assert!(!discovered_place(false, false));
    }

    #[test]
    fn only_expiring_and_series_pages_advance_to_the_captured_floor() {
        assert_eq!(page_time(3, 5, false, false), 3);
        assert_eq!(page_time(3, 5, true, false), 5);
        assert_eq!(page_time(3, 5, false, true), 5);
        assert_eq!(page_time(5, 3, true, true), 5);
        assert_eq!(expiry_floor(i64::MAX, i64::MIN), i64::MAX);
    }

    #[test]
    fn a_denied_read_neither_opens_postings_nor_reveals_counts() {
        assert!(!opens_units(false, true));
        assert!(!opens_units(true, false));
        assert!(opens_units(true, true));
        assert_eq!(disclosed(false, 0), None);
        assert_eq!(disclosed(true, 0), Some(0));
    }

    #[test]
    fn costing_a_seek_does_not_authorize_reporting_its_alternatives() {
        assert!(!compare_seeks(false, 1));
        assert!(!compare_seeks(true, 0));
        assert!(compare_seeks(true, 1));
        assert!(!cost_alternatives(true, true, false));
        assert!(!cost_alternatives(true, false, true));
        assert!(!cost_alternatives(false, false, false));
        assert!(cost_alternatives(true, false, false));
        assert!(scan_costs(true, true));
        assert!(!scan_costs(true, false));
        assert!(!scan_costs(false, true));
        assert!(!scan_costs(false, false));
    }

    #[test]
    fn family_probes_require_an_independent_id_walk_and_bound_only_unrestricted_reads() {
        assert!(!needs_families(false, false, false, true));
        assert!(needs_families(false, true, true, false));
        assert!(primary_families(false, 1, true, false));
        assert!(!primary_families(true, 1, true, false));
        assert!(!primary_families(false, 1, true, true));
        assert!(!primary_families(false, 1, false, false));
        assert!(!primary_families(false, 0, true, false));
        assert_eq!(family_probe(false, 1), None);
        assert_eq!(family_probe(true, 1), Some(1026));
        assert_eq!(family_probe(true, usize::MAX - 1024), Some(usize::MAX));
    }

    #[test]
    fn only_a_committed_index_input_needs_the_seek_window() {
        assert!(count_input(true, true, false, false));
        assert!(!count_input(true, true, true, false));
        assert!(count_input(true, true, true, true));
        assert!(!count_input(true, false, true, true));
        assert!(!count_input(false, true, false, false));
    }

    #[test]
    fn joins_sequence_the_batch_even_alongside_fusion() {
        assert!(matches!(batch_mode(true, true), BatchMode::Sequence));
        assert!(matches!(batch_mode(true, false), BatchMode::Sequence));
        assert!(matches!(batch_mode(false, true), BatchMode::Expand));
        assert!(matches!(batch_mode(false, false), BatchMode::Direct));
    }

    #[test]
    fn region_drains_earlier_candidates_and_only_scores_the_sought_cell() {
        assert!(matches!(region_boundary(false, 0), Boundary::Take));
        assert!(matches!(region_boundary(true, 1), Boundary::Drain));
        assert!(matches!(region_boundary(true, 0), Boundary::Stop));
        assert!(region_cell(Some(0), 0));
        assert!(!region_cell(None, 0));
        assert!(!region_cell(Some(1), 0));
    }

    #[test]
    fn full_batches_stop_and_complete_aggregates_keep_reading() {
        assert!(!batch_has_room(8, 8));
        assert!(aggregate_stops(false, 8, 8));
        assert!(!aggregate_stops(true, 8, 8));
    }
}
