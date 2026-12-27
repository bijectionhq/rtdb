//! Pure in-memory table, change-feed, visibility, purge and receipt transitions.
//!
//! Verified in the `typed_engine_steps` Verus area.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A value enters a partition only if the row can still be live when its validity starts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (expires matches Some(end) ==> start < end),
))]
// lean-link: memory_epoch = RTDB.Read.EpochSlice.arrives
pub fn epoch_arrival(expires: Option<i64>, start: i64) -> bool {
    match expires {
        Some(deadline) => start < deadline,
        None => true,
    }
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: memory_epoch = RTDB.Read.EpochSlice.gatesErasure
pub open spec fn epoch_gates_erasure_spec(retention_hold: bool, live_binding: Option<bool>) -> bool {
    match live_binding {
        Some(live) => retention_hold || !live,
        None => retention_hold,
    }
}

}

/// Only binding tables supply a flag. Creating a live binding leaves erasure unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (retention_hold || live_binding == Some(false)),
        out == epoch_gates_erasure_spec(retention_hold, live_binding),
))]
pub fn epoch_gates_erasure(retention_hold: bool, live_binding: Option<bool>) -> bool {
    retention_hold || matches!(live_binding, Some(false))
}

/// The high half of the hash range is opened one bucket at a time.
/// A slot still awaiting its split belongs to its low partner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires half <= count,
    ensures
        slot < count ==> out == slot,
        slot >= count ==> out as int + half as int == slot,
        slot < 2 * half ==> out < count,
))]
pub fn point_bucket(slot: usize, count: usize, half: usize) -> usize {
    if slot < count { slot } else { slot - half }
}

/// A full bucket budget admits the last row without splitting.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (8 * count < rows),
))]
pub fn point_split_due(rows: usize, count: usize) -> bool {
    if count > usize::MAX / 8 { return false; }
    rows > count * 8
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PointGrowth {
    First,
    Keep,
    Split(usize),
}

/// A split opens exactly the next slot, whose successor fits before computing the new width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is First) == (count == 0),
        (out is Keep) == (count > 0 && rows <= 8 * count),
        (out is Split) == (count > 0 && rows > 8 * count),
        out matches PointGrowth::Split(next) ==> next == count && next < usize::MAX / 2,
))]
pub(super) fn point_growth(rows: usize, count: usize) -> PointGrowth {
    if count == 0 {
        PointGrowth::First
    } else if point_split_due(rows, count) {
        PointGrowth::Split(count)
    } else {
        PointGrowth::Keep
    }
}

/// Access gate for `global_generations_at`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum GlobalGenGate {
    Allowed,
    Forbidden,
    WrongDatabase,
}

/// Bound validation verdict for a change-feed page request.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FeedBoundsVerdict {
    Expired,
    Ahead,
    InvalidBound,
    Window(u64),
}

/// Whether an instant-series change feed request is invalid (non-All valid select or keyed feed).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SeriesFeedCheck {
    Allowed,
    Invalid,
}

/// How a masked put is projected to a reader.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MaskedPutAction {
    ErasedClearBefore,
    DeleteKeepBefore,
}

/// How a masked delete is projected to a reader.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MaskedDeleteAction {
    Unchanged,
    PlainDelete,
    ErasedClearBefore,
}

/// Coarse action category for visibility projection in `StoredChange::select`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ChangeVisKind {
    DeleteOrErased,
    TouchedOrErasedAddress,
    Schema,
}

/// Coarse origin decision for a put event in a commit.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PutOriginDecision {
    Written { masked: bool },
    Again,
    Unstated,
}

/// Coarse event operation kind for in-place purge.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EventOpKind {
    Put,
    Delete,
    Erased,
}

/// Action taken when purging an event slot.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PurgeSlotAction {
    ToErased,
    ClearDeleteUnits,
    NoOp,
}

/// Fast-path classification for `visible_slices_of` and `Table::overlapping`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SliceFastPath {
    Empty,
    Always,
    SingleNonEmpty,
    SingleEmpty,
    Multi,
}

/// Action for one grouped carry entry relative to `valid_until`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CarrySlotAction {
    Accumulate,
    RecordNext,
}

/// Gates `global_generations_at`: unrestricted scope is checked before database identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !is_unrestricted ==> out is Forbidden,
        is_unrestricted && !same_database ==> out is WrongDatabase,
        is_unrestricted && same_database ==> out is Allowed,
))]
pub fn gate_global_generations(is_unrestricted: bool, same_database: bool) -> GlobalGenGate {
    if !is_unrestricted {
        GlobalGenGate::Forbidden
    } else if !same_database {
        GlobalGenGate::WrongDatabase
    } else {
        GlobalGenGate::Allowed
    }
}

/// Validates and clamps a change-feed page window `(after, through]` against `[floor, head]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (expired || told_no_more) ==> out is Expired,
        !(expired || told_no_more) && after > head ==> out is Ahead,
        !(expired || told_no_more) && after <= head && ({
            let upper = match requested_through { Some(t) => t, None => head };
            upper > head || upper < after
        }) ==> out is InvalidBound,
        out matches FeedBoundsVerdict::Window(w) ==> (
            !(expired || told_no_more)
            && after <= w && w <= head
            && (after as int + window as int <= u64::MAX as int ==> w as int <= after as int + window as int)
        ),
))]
pub fn decide_feed_bounds(
    after: u64,
    head: u64,
    expired: bool,
    told_no_more: bool,
    requested_through: Option<u64>,
    window: u64,
) -> FeedBoundsVerdict {
    if expired || told_no_more {
        return FeedBoundsVerdict::Expired;
    }
    if after > head {
        return FeedBoundsVerdict::Ahead;
    }
    let upper = match requested_through {
        Some(t) => t,
        None => head,
    };
    if upper > head || upper < after {
        return FeedBoundsVerdict::InvalidBound;
    }
    let cap = if after <= u64::MAX - window { after + window } else { u64::MAX };
    let clamped = if upper <= cap { upper } else { cap };
    FeedBoundsVerdict::Window(clamped)
}

/// Whether a change-feed ordinal lies within the commit's feed length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (has_entry && ordinal <= feed_len as u64),
))]
pub fn valid_feed_ordinal(has_entry: bool, ordinal: u64, feed_len: usize) -> bool {
    has_entry && ordinal <= feed_len as u64
}

/// Rejects instant-series change feeds with a non-`All` valid-time selector or keyed selection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (is_instant_series && (!valid_is_all || is_keyed)) ==> out is Invalid,
        !(is_instant_series && (!valid_is_all || is_keyed)) ==> out is Allowed,
))]
pub fn check_series_feed(
    is_instant_series: bool,
    valid_is_all: bool,
    is_keyed: bool,
) -> SeriesFeedCheck {
    if is_instant_series && (!valid_is_all || is_keyed) {
        SeriesFeedCheck::Invalid
    } else {
        SeriesFeedCheck::Allowed
    }
}

/// Whether a change event emits a clear-point `ChangeTransition`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        is_ordinary && !same_commit_with_ordinal && all_access
        && !masks_image && !masked && units_empty && clear_point && sole_edit
    ),
))]
pub fn admits_feed_transition(
    is_ordinary: bool,
    same_commit_with_ordinal: bool,
    all_access: bool,
    masks_image: bool,
    masked: bool,
    units_empty: bool,
    clear_point: bool,
    sole_edit: bool,
) -> bool {
    is_ordinary
        && !same_commit_with_ordinal
        && all_access
        && !masks_image
        && !masked
        && units_empty
        && clear_point
        && sole_edit
}

/// Whether a cursor stands inside an empty floor commit that is told to nobody any more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (has_ordinal && version == floor && floor_feed_empty),
))]
pub fn is_told_no_more(
    has_ordinal: bool,
    version: u64,
    floor: u64,
    floor_feed_empty: bool,
) -> bool {
    has_ordinal && version == floor && floor_feed_empty
}

/// Whether `index` is the sole edit of its row in a sorted commit feed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!(index > 0 && matches_prev) && !matches_next),
))]
pub fn is_sole_edit(index: usize, matches_prev: bool, matches_next: bool) -> bool {
    !(index > 0 && matches_prev) && !matches_next
}

/// How an erased put is shown: unrestricted sees `Erased` with cleared before-images;
/// scoped readers see a plain `Delete` over surviving before-images.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        unrestricted ==> out is ErasedClearBefore,
        !unrestricted ==> out is DeleteKeepBefore,
))]
pub fn decide_masked_put(unrestricted: bool) -> MaskedPutAction {
    if unrestricted {
        MaskedPutAction::ErasedClearBefore
    } else {
        MaskedPutAction::DeleteKeepBefore
    }
}

/// How a delete carrying masked units or masked before-images is projected to a reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (!masks_delete && !masks_image) ==> out is Unchanged,
        (masks_delete || masks_image) && (unrestricted || (masks_delete && ended)) ==> out is ErasedClearBefore,
        (masks_delete || masks_image) && !(unrestricted || (masks_delete && ended)) ==> out is PlainDelete,
))]
pub fn decide_masked_delete(
    masks_delete: bool,
    masks_image: bool,
    unrestricted: bool,
    ended: bool,
) -> MaskedDeleteAction {
    if !masks_delete && !masks_image {
        MaskedDeleteAction::Unchanged
    } else if unrestricted || (masks_delete && ended) {
        MaskedDeleteAction::ErasedClearBefore
    } else {
        MaskedDeleteAction::PlainDelete
    }
}

/// Visibility rule for non-put/non-series actions in `StoredChange::select`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        kind is Schema ==> out,
        kind is TouchedOrErasedAddress ==> out == unrestricted,
        kind is DeleteOrErased ==> out == (
            unrestricted
            || (!masked_put && (ended || any_before_admitted))
            || place_admitted
        ),
))]
pub fn decide_change_visible(
    kind: ChangeVisKind,
    unrestricted: bool,
    masked_put: bool,
    ended: bool,
    any_before_admitted: bool,
    place_admitted: bool,
) -> bool {
    match kind {
        ChangeVisKind::Schema => true,
        ChangeVisKind::TouchedOrErasedAddress => unrestricted,
        ChangeVisKind::DeleteOrErased => {
            unrestricted || (!masked_put && (ended || any_before_admitted)) || place_admitted
        }
    }
}

/// Origin classification for a put event inside commit `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !has_erased_in_commit ==> out == (PutOriginDecision::Written { masked: masks_image || any_before_erased }),
        has_erased_in_commit && (newest_version matches Some(v) && v < at) ==> out is Again,
        has_erased_in_commit && !(newest_version matches Some(v) && v < at) ==> out is Unstated,
))]
pub fn decide_put_origin(
    has_erased_in_commit: bool,
    masks_image: bool,
    any_before_erased: bool,
    newest_version: Option<u64>,
    at: u64,
) -> PutOriginDecision {
    if !has_erased_in_commit {
        PutOriginDecision::Written { masked: masks_image || any_before_erased }
    } else {
        match newest_version {
            Some(v) if v < at => PutOriginDecision::Again,
            _ => PutOriginDecision::Unstated,
        }
    }
}

/// In-place purge transition for a single `EventOperation`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        op is Put ==> out is ToErased,
        op is Delete ==> out is ClearDeleteUnits,
        op is Erased ==> out is NoOp,
))]
pub fn decide_purge_slot(op: EventOpKind) -> PurgeSlotAction {
    match op {
        EventOpKind::Put => PurgeSlotAction::ToErased,
        EventOpKind::Delete => PurgeSlotAction::ClearDeleteUnits,
        EventOpKind::Erased => PurgeSlotAction::NoOp,
    }
}

/// Whether a comparable receipt stays visible under closed units and folded-table reach.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (is_comparable && units_disjoint && !reached_since),
))]
pub fn receipt_stays_comparable(
    is_comparable: bool,
    units_disjoint: bool,
    reached_since: bool,
) -> bool {
    is_comparable && units_disjoint && !reached_since
}

/// Whether a receipt at `position` is undone by a restore to `cap`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (position > cap),
))]
pub fn receipt_undone_by_restore(position: u64, cap: u64) -> bool {
    position > cap
}

/// Whether a time boundary already invalidates a witness at `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (boundary matches Some(b) && b <= now),
))]
pub fn witness_boundary_invalidated(boundary: Option<i64>, now: i64) -> bool {
    match boundary {
        Some(b) => b <= now,
        None => false,
    }
}

/// Computes `(held, missing)` coverage counts for a single-owner embedded table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 + out.1 == (if has_rows { 1u64 } else { 0u64 }),
        stops ==> out.0 == 0u64,
        out.0 == (if has_rows && !stops && has_maintained_key { 1u64 } else { 0u64 }),
        out.1 == (if has_rows && (stops || !has_maintained_key) { 1u64 } else { 0u64 }),
))]
pub fn table_coverage_counts(
    has_rows: bool,
    stops: bool,
    has_maintained_key: bool,
) -> (u64, u64) {
    let maintained = !stops && has_maintained_key;
    let held = if has_rows && maintained { 1 } else { 0 };
    let missing = if has_rows && !maintained { 1 } else { 0 };
    (held, missing)
}

/// Whether `RowMap` should materialize its secondary points index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!has_points && len >= threshold),
))]
pub fn should_build_points_index(has_points: bool, len: usize, threshold: usize) -> bool {
    !has_points && len >= threshold
}

/// Whether a wakeup lane's key hash range lies inside the keyed selection range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lane_start >= sel_start && lane_end <= sel_end),
))]
pub fn lane_within_selection(
    lane_start: u64,
    lane_end: u64,
    sel_start: u64,
    sel_end: u64,
) -> bool {
    lane_start >= sel_start && lane_end <= sel_end
}

/// Fast-path selection for visible slices of an `EventList`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        len == 0 ==> out is Empty,
        len > 0 && last_is_always ==> out is Always,
        len == 1 && !last_is_always && last_from < (match last_to { Some(t) => t, None => i64::MAX }) ==> out is SingleNonEmpty,
        len == 1 && !last_is_always && last_from >= (match last_to { Some(t) => t, None => i64::MAX }) ==> out is SingleEmpty,
        len > 1 && !last_is_always ==> out is Multi,
))]
pub fn decide_slice_path(
    len: usize,
    last_is_always: bool,
    last_from: i64,
    last_to: Option<i64>,
) -> SliceFastPath {
    if len == 0 {
        SliceFastPath::Empty
    } else if last_is_always {
        SliceFastPath::Always
    } else if len == 1 {
        let end = match last_to {
            Some(t) => t,
            None => i64::MAX,
        };
        if last_from < end {
            SliceFastPath::SingleNonEmpty
        } else {
            SliceFastPath::SingleEmpty
        }
    } else {
        SliceFastPath::Multi
    }
}

/// Whether a grouped carry entry at `at` folds into the running total before `valid_until`
/// or marks the next boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        at < valid_until ==> out is Accumulate,
        at >= valid_until ==> out is RecordNext,
))]
pub fn decide_carry_slot(at: i64, valid_until: i64) -> CarrySlotAction {
    if at < valid_until {
        CarrySlotAction::Accumulate
    } else {
        CarrySlotAction::RecordNext
    }
}

/// First version scanned by `before_drop` after a change cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        has_ordinal ==> out == cursor_version,
        !has_ordinal && cursor_version < u64::MAX ==> out == cursor_version + 1,
        !has_ordinal && cursor_version == u64::MAX ==> out == u64::MAX,
))]
pub fn before_drop_first_version(cursor_version: u64, has_ordinal: bool) -> u64 {
    if has_ordinal || cursor_version == u64::MAX {
        cursor_version
    } else {
        cursor_version + 1
    }
}

/// Placement survives a drop. An earlier placed definition in this batch takes
/// precedence over the stored declaration.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    placed_in_batch ==> out == requested,
    !placed_in_batch ==> (out <==> (held is None || held == Some(requested))),
))]
pub fn placement_admitted(placed_in_batch: bool, held: Option<bool>, requested: bool) -> bool {
    if placed_in_batch { return requested; }
    match held {
        None => true,
        Some(placed) => placed == requested,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum VisibilityAdmission {
    Admit,
    Refuse,
    RequireEmpty,
}

/// A drop removes the need to inspect old rows, but cannot override a held
/// declaration or a put already observed in this batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Admit <==> (same == Some(true) || (same is None && !put && dropped)),
    out is Refuse <==> (same == Some(false) || (same is None && put)),
    out is RequireEmpty <==> (same is None && !put && !dropped),
))]
pub fn visibility_admission(same: Option<bool>, put: bool, dropped: bool) -> VisibilityAdmission {
    match same {
        Some(true) => VisibilityAdmission::Admit,
        Some(false) => VisibilityAdmission::Refuse,
        None if put => VisibilityAdmission::Refuse,
        None if dropped => VisibilityAdmission::Admit,
        None => VisibilityAdmission::RequireEmpty,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: family_member = RTDB.Read.FamilyIntake.subjectPosition
pub open spec fn subject_position(routes: bool, table: u32, part: u32, limit: u32) -> bool {
    routes && table <= 1 && part == 0 && limit > 0
}

// lean-link: family_member = RTDB.Read.FamilyIntake.resumeTable
pub open spec fn resume_table(start: usize, current: usize) -> bool {
    start == current
}
}

/// The embedded binding and attachment relations each own just one part.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == subject_position(routes, table, part, limit),
    out matches Some(index) ==> index as int == table as int && index < 2,
))]
pub(super) fn subject_start(routes: bool, table: u32, part: u32, limit: u32) -> Option<usize> {
    if !routes || table >= 2 || part != 0 || limit == 0 { return None; }
    Some(table as usize)
}

/// Skipping an absent table cannot spend its cursor in a different relation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if resume_table(start, current) { after } else { None }),
))]
pub(super) fn subject_resume<T>(start: usize, current: usize, after: Option<T>) -> Option<T> {
    if current != start { None } else { after }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (opened == observed)))]
// lean-link: family_member = RTDB.Read.FamilyIntake.scanMask
pub(super) fn scan_mask(opened: usize, observed: usize) -> bool {
    observed == opened
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SubjectAccess {
    Skip,
    Refuse,
    CheckRoutes,
}

/// Check routes even for a missing requested table. Every present table must
/// use the place label, including an attachment table the caller did not name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Skip <==> (!requested && !present),
    out is Refuse <==> (present && !place_label),
    out is CheckRoutes <==> ((present && place_label) || (!present && requested)),
))]
pub fn subject_access(requested: bool, present: bool, place_label: bool) -> SubjectAccess {
    if !present && !requested {
        SubjectAccess::Skip
    } else if present && !place_label {
        SubjectAccess::Refuse
    } else {
        SubjectAccess::CheckRoutes
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PublicationCheck {
    NoCheck,
    Records,
    MaskAndRecords,
}

/// An empty-range observation depends on the entire erase mask even when
/// there are no recorded bodies. Other observations check only staged bodies.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is MaskAndRecords <==> empty_range,
    out is Records <==> (!empty_range && pending),
    out is NoCheck <==> (!empty_range && !pending),
))]
pub fn publication_check(empty_range: bool, pending: bool) -> PublicationCheck {
    if empty_range {
        PublicationCheck::MaskAndRecords
    } else if pending {
        PublicationCheck::Records
    } else {
        PublicationCheck::NoCheck
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn subject_pages_preserve_the_table_of_a_cursor_and_require_the_opening_mask() {
    assert_eq!(subject_start(true, 0, 0, 1), Some(0));
    assert_eq!(subject_start(true, 1, 0, 1), Some(1));
    assert_eq!(subject_start(false, 0, 0, 1), None);
    assert_eq!(subject_start(true, 2, 0, 1), None);
    assert_eq!(subject_start(true, 1, 1, 1), None);
    assert_eq!(subject_start(true, 0, 0, 0), None);
    assert_eq!(subject_resume(1, 1, Some(vec![2])), Some(vec![2]));
    assert_eq!(subject_resume(0, 1, Some(vec![2])), None);
    assert!(scan_mask(3, 3));
    assert!(!scan_mask(3, 4));
}
