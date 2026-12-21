// Pass A `adapter_submit_judge`: laws of the passive submission judge's pure steps
// (`rust/crates/typed/src/judge/judge_step.rs`). `SubmitJudge::{judge, judge_at}`, `selected`,
// `added_expiry`, `guard_conflict`, `HistoryWindow::{between, judge}` and `table_changes` call these steps, as
// `shells/{row-expiry,adapter-judge-step,adapter-window}.json` bind. `SubmitJudge::judge` takes its
// time from the caller's assignment (`SubmitJudge::judge_at`'s closure; the writer's witnessed grant over
// `rtdb_tx::system_time::assign`, and for an erase `rtdb_tx::time_window::erase_stamp`), whose laws are the `system_time` area's.
use crate::production::{
    GuardCheck, GuardRefusal, ReceiptState, ReceiptStep, RetryRoute, retry_route, WindowBounds, WindowDecision, WindowViolation,
    agrees, check_unchanged_basis, counter_expiry, image_in_window, decide_receipt, first_immediate, fold_guards, immediate, judge_within, next_position,
    retired_basis, valid_between,
};
use vstd::prelude::*;

verus! {

// A live opening qualifies independently of the requested deadline.
// A missing opening must qualify on its own request, even on a shared output key.
pub fn condition_expiry_uses_the_opening(opening: Option<Option<i64>>, requested: Option<i64>, at: i64)
    requires match opening { Some(Some(old)) => at < old, _ => true },
{
    let result = counter_expiry(opening, requested);
    assert((match result { Some(end) => at < end, None => true })
        <==> (opening != None || match requested { Some(end) => at < end, None => true }));
}

// A complete Stage prefix and the later suffix partition the original image window.
// A future image cannot serve as a negative result at either cut.
pub fn stage_and_suffix_partition_images(since: u64, stage: u64, head: u64, at: u64)
    requires since <= stage, stage <= head,
{
    let whole = image_in_window(since, head, at);
    let prefix = image_in_window(since, stage, at);
    let suffix = image_in_window(stage, head, at);
    assert((whole == Some(true)) <==> (prefix == Some(true) || suffix == Some(true)));
    assert(!(prefix == Some(true) && suffix == Some(true)));
    assert(at > head ==> whole == None && suffix == None);
    assert(at <= since ==> whole == Some(false));
}

// The history window, judged on the assigned time before any guard.

pub fn no_window_admits_every_time(assigned: i64) {
    let decision = judge_within(None, assigned);
    assert(decision == WindowDecision::Admitted);
}

pub fn a_time_below_not_before_is_early(not_before: i64, before: i64, assigned: i64)
    requires assigned < not_before,
{
    let between = judge_within(Some(WindowBounds::Between { not_before, before }), assigned);
    let floor = judge_within(Some(WindowBounds::NotBefore(not_before)), assigned);
    assert(between == WindowDecision::Outside(WindowViolation::Early));
    assert(floor == WindowDecision::Outside(WindowViolation::Early));
}

pub fn a_time_at_or_past_before_is_late(not_before: i64, before: i64, assigned: i64)
    requires not_before <= assigned, before <= assigned,
{
    let between = judge_within(Some(WindowBounds::Between { not_before, before }), assigned);
    let ceiling = judge_within(Some(WindowBounds::Before(before)), assigned);
    assert(between == WindowDecision::Outside(WindowViolation::Late));
    assert(ceiling == WindowDecision::Outside(WindowViolation::Late));
}

pub fn a_time_inside_the_window_is_admitted(not_before: i64, before: i64, assigned: i64)
    requires not_before <= assigned, assigned < before,
{
    let between = judge_within(Some(WindowBounds::Between { not_before, before }), assigned);
    assert(between == WindowDecision::Admitted);
}

pub fn an_inverted_window_is_refused_at_construction(not_before: i64, before: i64)
    requires before <= not_before,
{
    let valid = valid_between(not_before, before);
    assert(!valid);
}

// What `between` refuses to build: an inverted window admits no time at all.
pub fn an_inverted_window_would_admit_no_time(not_before: i64, before: i64, assigned: i64)
    requires before <= not_before,
{
    let decision = judge_within(Some(WindowBounds::Between { not_before, before }), assigned);
    assert(decision is Outside);
}

// The single receipt rule over `(principal, retry_key)`.

// A reservation sees only occupancy. The full decision sees the current
// mask and fingerprint. The former may spend a fresh turn exactly when
// the latter proceeds, never when replay discloses only a refusal cut.
pub fn route_refines_receipt(expired: bool, occupied: bool, redacted: bool, retained: Option<[u8; 32]>, requested: [u8; 32], cut: u64) {
    let route = retry_route(expired, occupied);
    let state = if expired {
        ReceiptState::Expired
    } else if !occupied {
        ReceiptState::Absent
    } else if redacted {
        ReceiptState::Redacted { position: cut }
    } else {
        ReceiptState::Comparable { retained, requested, recorded: cut }
    };
    let step = decide_receipt(state);
    assert((route is Fresh) == (step is Proceed));
    assert((route is Expired) == (step is KeyExpired));
    if let RetryRoute::Retained = route {
        if redacted {
            assert(step == ReceiptStep::<u64>::RetryUnverifiable { position: cut });
        } else {
            assert(agrees(retained, requested) ==> step == ReceiptStep::Replay(cut));
            assert(!agrees(retained, requested) ==> step is KeyConflict);
        }
    }
}

pub fn an_absent_receipt_proceeds() {
    let step = decide_receipt::<u64>(ReceiptState::Absent);
    assert(step is Proceed);
}

pub fn a_matching_receipt_replays_its_recorded_outcome(bytes: [u8; 32], recorded: u64) {
    let step = decide_receipt(ReceiptState::Comparable { retained: Some(bytes), requested: bytes, recorded });
    assert(step == ReceiptStep::Replay(recorded));
}

pub fn a_mismatched_fingerprint_is_a_key_conflict(
    original: [u8; 32], requested: [u8; 32], index: usize, recorded: u64,
)
    requires index < 32, original@[index as int] != requested@[index as int],
{
    let step = decide_receipt(ReceiptState::Comparable { retained: Some(original), requested, recorded });
    assert(step is KeyConflict);
}

pub fn an_inline_body_cannot_replay_a_publish_intent(requested: [u8; 32], recorded: u64) {
    let step = decide_receipt(ReceiptState::Comparable { retained: None, requested, recorded });
    assert(step is KeyConflict);
}

pub fn a_redacted_receipt_cannot_be_verified(position: u64) {
    let step = decide_receipt::<u64>(ReceiptState::Redacted { position });
    assert(step == ReceiptStep::<u64>::RetryUnverifiable { position });
}

pub fn an_expired_receipt_refuses_the_key() {
    let step = decide_receipt::<u64>(ReceiptState::Expired);
    assert(step is KeyExpired);
}

// The next position, and the refusal at the maximum time.

pub fn the_maximum_time_has_no_next_position(head_through: u64) {
    let next = next_position(head_through, Some(i64::MAX));
    assert(next is None);
}

pub fn the_next_position_follows_the_head(head_through: u64, head_time: Option<i64>)
    requires head_through < u64::MAX, head_time != Some(i64::MAX),
{
    let next = next_position(head_through, head_time);
    assert(next == Some((head_through + 1) as u64));
}

// Guards against one predecessor.

pub fn a_basis_after_the_predecessor_refuses(predecessor: u64, since: u64)
    requires predecessor < since,
{
    let checked = check_unchanged_basis(predecessor, since);
    assert(checked == Err::<(), u64>(predecessor));
}

pub fn a_basis_at_or_before_the_predecessor_passes(predecessor: u64, since: u64)
    requires since <= predecessor,
{
    let checked = check_unchanged_basis(predecessor, since);
    assert(checked is Ok);
}

pub fn guards_that_all_pass_admit(checks: &[GuardCheck])
    requires forall|index: int| 0 <= index < checks@.len() ==> (#[trigger] checks@[index]) is Passed,
{
    let folded = fold_guards(checks);
    assert(folded is Ok);
}

// Retired evidence refuses in guard order, ahead of every later guard and of every conflict.
pub fn a_retired_basis_refuses_before_any_later_guard_or_conflict(checks: &[GuardCheck], guard: usize, floor: u64)
    requires
        guard < checks@.len(),
        checks@[guard as int] == (GuardCheck::BasisRetired { floor }),
        forall|earlier: int| 0 <= earlier < guard ==> !immediate(#[trigger] checks@[earlier]),
{
    let folded = fold_guards(checks);
    proof {
        assert(first_immediate(checks@, guard as int));
    }
    assert(folded == Err::<(), GuardRefusal>(GuardRefusal::BasisRetired { guard, floor }));
}

// A retired basis is never passed over: the fold neither admits nor reports a conflict.
pub fn a_retired_basis_is_never_passed_over(checks: &[GuardCheck], guard: usize, floor: u64)
    requires guard < checks@.len(), checks@[guard as int] == (GuardCheck::BasisRetired { floor }),
{
    let folded = fold_guards(checks);
    assert(!(folded is Ok));
    assert(!(folded matches Err(GuardRefusal::AssertFailed { .. })));
}

// Readable-window retirement, and the head as the reported floor: an explicit reset anchor.

pub fn genesis_never_retires(time_at_since: i64, head_time: i64, window: i64) {
    let retired = retired_basis(0, time_at_since, head_time, window);
    assert(!retired);
}

pub fn a_basis_inside_the_window_is_retained(since: u64, time_at_since: i64, head_time: i64, window: i64)
    requires window >= 0, head_time as int - window as int <= time_at_since as int,
{
    let retired = retired_basis(since, time_at_since, head_time, window);
    assert(!retired);
}

pub fn a_basis_older_than_the_window_retires(since: u64, time_at_since: i64, head_time: i64, window: i64)
    requires since > 0, window >= 0, (time_at_since as int) < head_time as int - window as int,
{
    let retired = retired_basis(since, time_at_since, head_time, window);
    assert(retired);
}

// `table_changes` reports the head's position as the floor. Batch times are monotone in position, so a basis at or
// after the head carries at least the head's time; a retired basis is therefore strictly older than the floor.
pub fn a_retired_basis_is_older_than_the_reported_floor(
    since: u64, time_at_since: i64, floor: u64, head_time: i64, window: i64,
)
    requires window >= 0, floor <= since ==> head_time <= time_at_since,
{
    let retired = retired_basis(since, time_at_since, head_time, window);
    if retired {
        assert(since < floor);
    }
}

// Re-anchoring an `Unchanged` guard at the reported floor, the head's own batch, is never retired against that head.
pub fn a_guard_reanchored_at_the_reported_floor_is_retained(floor: u64, head_time: i64, window: i64)
    requires window >= 0,
{
    let retired = retired_basis(floor, head_time, head_time, window);
    assert(!retired);
}

}
