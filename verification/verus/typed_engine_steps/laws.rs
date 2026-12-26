//! Cross-step algebraic laws for the four typed & typed-memory decision state machines.

use crate::memory_step::{
    FeedBoundsVerdict, GlobalGenGate, MaskedDeleteAction, MaskedPutAction, PutOriginDecision,
    SliceFastPath,
};
use crate::ranked_state_step::{ClearRowVerdict, KeyColumnKind, PageGate, PartnerCapacity};
use crate::read_step::{FailureSeverity, JoinProbeStep, MembershipTableCheck};
use crate::submit_step::{ArmKind, SiteKind};
use vstd::prelude::*;

verus! {

/// A member position belongs to one of the two relations and carries no cursor to the next.
pub fn subject_cursor_stays_in_its_relation(
    routes: bool, table: u32, part: u32, limit: u32, token: u64, later: usize,
) {
    if let Some(start) = crate::memory_step::subject_start(routes, table, part, limit) {
        assert(routes && table <= 1 && part == 0 && limit > 0);
        assert(start as int == table as int && start < 2);
        let here = crate::memory_step::subject_resume(start, start, Some(token));
        let next = crate::memory_step::subject_resume(start, later, Some(token));
        assert(here == Some(token));
        assert(start < later ==> next is None);
    }
}

/// Even a table with no matching candidates cannot skip route protection or mask revalidation.
pub fn subject_scan_preserves_authority(present: bool, label: bool, opened: usize, observed: usize) {
    let access = crate::memory_step::subject_access(true, present, label);
    let stable = crate::memory_step::scan_mask(opened, observed);
    assert(!(access is Skip));
    assert((access is CheckRoutes) ==> (!present || label));
    assert(opened < observed ==> !stable);
}

/// At a split only the newly opened slot moves, and it comes from the bucket being split.
/// On a width change the old mask is the low half of this same slot range.
pub fn point_split_moves_one_slot(slot: usize, count: usize, half: usize)
    requires
        half <= count < 2 * half,
        count < usize::MAX,
        slot < 2 * half,
{
    let before = crate::memory_step::point_bucket(slot, count, half);
    let source = crate::memory_step::point_bucket(count, count, half);
    let after = crate::memory_step::point_bucket(slot, count + 1, half);
    assert(source < count);
    if slot == count {
        assert(before == source && after == count);
    } else {
        assert(before == after);
    }
}

pub fn point_split_load_boundary(count: usize)
    requires 8 * count < usize::MAX,
{
    let full = crate::memory_step::point_split_due(count * 8, count);
    let over = crate::memory_step::point_split_due(count * 8 + 1, count);
    assert(!full && over);
}

/// No visible instant escapes the arrival charge. Expiry at the start is already too late.
pub fn epoch_arrival_covers_live_instants(start: i64, instant: i64, end: i64)
    requires start <= instant < end,
{
    let charged = crate::memory_step::epoch_arrival(Some(end), start);
    let ended = crate::memory_step::epoch_arrival(Some(start), start);
    assert(charged && !ended);
}

/// A deletion of a binding and every edit to legal hold storage invalidate erasure.
pub fn epoch_removal_invalidates_erasure(live: Option<bool>) {
    let deletion = crate::memory_step::epoch_gates_erasure(false, Some(false));
    let hold = crate::memory_step::epoch_gates_erasure(true, live);
    let creation = crate::memory_step::epoch_gates_erasure(false, Some(true));
    assert(deletion && hold && !creation);
}

/// A forward traversal under the same live hold may publish up to and including the predecessor.
pub fn held_page_admission(lower: u64, first: u64, page: u64, predecessor: u64) {
    let start = crate::census_admission::held_cut(lower, first);
    let resumed = crate::census_admission::held_resume(true, first, page, true);
    let publish = crate::census_admission::range_admitted(true, lower, page, predecessor, true);
    if start && resumed {
        assert(publish == (page <= predecessor));
    }
}

/// No current table can revive a witness whose retained generation disappeared.
pub fn lost_generation_blocks_ranges(current: u64, floor: u64, since: u64, predecessor: u64) {
    let table = crate::census_admission::table_admitted(true, true, true, true, None, Some(current), current);
    let admitted = crate::census_admission::range_admitted(true, floor, since, predecessor, table);
    assert(!admitted);
}

/// No drop permits changing either prior declaration or adding visibility after a put.
pub fn drop_preserves_declarations(placed: bool, put: bool) {
    let move_table = crate::memory_step::placement_admitted(false, Some(placed), !placed);
    let relabel = crate::memory_step::visibility_admission(Some(false), put, true);
    let first = crate::memory_step::visibility_admission(None, true, true);
    assert(!move_table);
    assert(relabel is Refuse);
    assert(first is Refuse);
}

/// A condition-site refusal never attributes a bound denial to either mutation branch.
pub proof fn condition_site_attributes_no_branch(site: SiteKind, arm: Option<ArmKind>)
    requires
        site is Condition ==> arm is None,
        site is Primary ==> arm == Some(ArmKind::Primary),
        site is Alternative ==> arm == Some(ArmKind::Alternative),
    ensures
        arm is Some ==> !(site is Condition),
{
}

/// In ranked-state page stepping, a poisoned state always takes priority over a restore.
pub proof fn poisoned_beats_restore(poisoned: bool, restored: bool, gate: PageGate)
    requires
        poisoned ==> gate is Poisoned,
        !poisoned && restored ==> gate is Restored,
        !poisoned && !restored ==> gate is Proceed,
    ensures
        gate is Proceed ==> !poisoned && !restored,
        gate is Restored ==> !poisoned && restored,
{
}

/// Erasure units always invalidate a ranked row before any temporal check.
pub proof fn units_invalidate_before_temporal(has_units: bool, is_always: bool, has_expiry: bool, v: ClearRowVerdict)
    requires
        has_units ==> v is ErasureInvalidated,
        !has_units && (!is_always || has_expiry) ==> v is IndexVersionChanged,
        !has_units && is_always && !has_expiry ==> v is Clear,
    ensures
        v is Clear ==> !has_units && is_always && !has_expiry,
{
}

/// Join-key kind compatibility is symmetric across left and right key columns.
pub proof fn join_key_compatibility_is_symmetric(left: KeyColumnKind, right: KeyColumnKind)
    ensures
        !(
            (left is Utf8Id && (right is Id || right is Place))
            || ((left is Id || left is Place) && right is Utf8Id)
        ) == !(
            (right is Utf8Id && (left is Id || left is Place))
            || ((right is Id || right is Place) && left is Utf8Id)
        ),
{
}

/// Partner capacity degrades whenever either total rows or per-key fanout reaches its bound.
pub proof fn partner_capacity_enforces_both_bounds(
    total: usize, max_total: usize, fanout: usize, max_fanout: usize, cap: PartnerCapacity,
)
    requires
        (total >= max_total || fanout >= max_fanout) ==> cap is Degrade,
        (total < max_total && fanout < max_fanout) ==> cap is Admit,
    ensures
        cap is Admit ==> total < max_total && fanout < max_fanout,
{
}

/// A final stage failure is never displaced by a waiting or absent failure.
pub proof fn final_stage_failure_is_sticky(held: FailureSeverity, next: FailureSeverity)
    requires held is Final,
    ensures !(held is None || (held is Waits && next is Final)),
{
}

/// Dense right-side results always stop the spatial join probe before exhaustion checks.
pub proof fn dense_join_probe_stops_before_exhaustion(has_dense: bool, remaining: usize, step: JoinProbeStep)
    requires
        has_dense ==> step is StopDense,
        !has_dense && remaining == 0 ==> step is StopExhausted,
        !has_dense && remaining > 0 ==> step is Continue,
    ensures
        step is Continue ==> !has_dense && remaining > 0,
{
}

/// A valid membership table has no expiry and no empty valid-time window.
pub proof fn valid_membership_table_has_no_expiry(
    expires: bool, valid_time: bool, non_all: bool, empty_window: bool, check: MembershipTableCheck,
)
    requires
        expires ==> check is HasExpiry,
        !expires && !valid_time && non_all ==> check is NoValidTime,
        !expires && !(!valid_time && non_all) && empty_window ==> check is EmptyWindow,
        !expires && !(!valid_time && non_all) && !empty_window ==> check is Valid,
    ensures
        check is Valid ==> !expires && !empty_window && (valid_time || !non_all),
{
}

/// An admitted change-feed window between `after` and `head` witnesses `after <= head`.
pub proof fn feed_window_is_bounded(
    after: u64, head: u64, expired: bool, told_no_more: bool, w: u64, v: FeedBoundsVerdict,
)
    requires
        v == FeedBoundsVerdict::Window(w),
        !(expired || told_no_more),
        after <= w && w <= head,
    ensures
        after <= head,
{
}

/// Global-generation access always enforces unrestricted scope before checking database identity.
pub proof fn global_gen_scope_precedes_database(
    is_unrestricted: bool, same_database: bool, gate: GlobalGenGate,
)
    requires
        !is_unrestricted ==> gate is Forbidden,
        is_unrestricted && !same_database ==> gate is WrongDatabase,
        is_unrestricted && same_database ==> gate is Allowed,
    ensures
        gate is Allowed ==> is_unrestricted && same_database,
        gate is WrongDatabase ==> is_unrestricted,
{
}

/// Masking a put clears before-images only for unrestricted readers, and masking a delete
/// never emits `Erased` to a scoped reader when the delete itself was not masked.
pub proof fn masked_projection_preserves_scope_disclosure(
    unrestricted: bool, masks_delete: bool, masks_image: bool, ended: bool,
    put_act: MaskedPutAction, del_act: MaskedDeleteAction,
)
    requires
        unrestricted ==> put_act is ErasedClearBefore,
        !unrestricted ==> put_act is DeleteKeepBefore,
        (!masks_delete && !masks_image) ==> del_act is Unchanged,
        (masks_delete || masks_image) && (unrestricted || (masks_delete && ended)) ==> del_act is ErasedClearBefore,
        (masks_delete || masks_image) && !(unrestricted || (masks_delete && ended)) ==> del_act is PlainDelete,
    ensures
        !unrestricted ==> !(put_act is ErasedClearBefore),
        !unrestricted && !masks_delete ==> !(del_act is ErasedClearBefore),
{
}

/// A put in a commit without erases is always attributed as `Written`, never `Again`.
pub proof fn erase_free_commit_put_is_written(
    has_erased: bool, masks_image: bool, any_before: bool, origin: PutOriginDecision,
)
    requires
        !has_erased,
        origin == (PutOriginDecision::Written { masked: masks_image || any_before }),
    ensures
        !(origin is Again) && !(origin is Unstated),
{
}

/// An empty event list always selects the empty slice fast path, and an always-valid tail never runs multi-slice merge.
pub proof fn slice_fast_path_sound(len: usize, last_is_always: bool, path: SliceFastPath)
    requires
        len == 0 ==> path is Empty,
        len > 0 && last_is_always ==> path is Always,
        len == 1 && !last_is_always ==> (path is SingleNonEmpty || path is SingleEmpty),
        len > 1 && !last_is_always ==> path is Multi,
    ensures
        path is Multi ==> len > 1 && !last_is_always,
{
}

}
