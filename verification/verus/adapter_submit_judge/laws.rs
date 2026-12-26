// Pass A `adapter_submit_judge`: laws of the passive submission judge's pure steps
// (`rust/crates/typed/src/judge/judge_step.rs`). `SubmitJudge::{judge, judge_at}`, `selected`,
// `added_expiry`, `guard_conflict`, `HistoryWindow::{bounds, between, judge}` and `table_changes` call these steps, as
// `shells/{row-expiry,adapter-judge-step,adapter-window}.json` bind. `SubmitJudge::judge` takes its
// time from the caller's assignment (`SubmitJudge::judge_at`'s closure; the writer's witnessed grant over
// `rtdb_tx::system_time::assign`, and for an erase `rtdb_tx::time_window::erase_stamp`), whose laws are the `system_time` area's.
use crate::production::{
    GuardCheck, GuardRefusal, ReceiptState, ReceiptStep, RetryRoute, retry_route, WindowBounds, WindowDecision, WindowSide,
    agrees, check_unchanged_basis, counter_expiry, image_in_window, decide_receipt, first_immediate, fold_guards, immediate, judge_within, next_position,
    retired_basis, valid_between,
};
use crate::{timestamp::Timestamp, window::{HistoryWindow, lower, micros}};
use crate::instants::{held_versions_meet, moved, overlaps, shown, through};
use std::collections::BTreeMap;
use vstd::{prelude::*, std_specs::{btree::btree_map_wf, cmp::PartialEqSpec}};

verus! {

use crate::{coord::Version, erasure::{erasure_at, erasure_bytes, erasure_id, erasure_of, fields}};
use crate::coverage::{self, ErasedColumns, SumColumn};
use std::collections::BTreeSet;

fn coincident_changes_cancel<K: Ord + Copy>(at: K, amount: i128, max: u64)
    requires crate::shifts::ordered::<K>(), amount != i128::MIN,
{
    let mut changes = crate::shifts::Shifts::<K>::new(max);
    let ok = changes.over((at, amount), Some((at, -amount)));
    assert(ok is Some);
    assert(changes.by(at) == 0 && changes.max == max);
}

fn opening_a_group_keeps_its_number<K: Ord + Copy, P, F: FnOnce(usize) -> P>(key: K, plan: F)
    requires
        vstd::laws_cmp::obeys_cmp::<K>(),
        forall|number: usize| #[trigger] call_requires(plan, (number,)),
{
    let mut charges = crate::charges::Charges::<K, P, usize>::new();
    let opened = charges.open(key, plan);
    proof {
        rtdb_value::comparison::comparison::<K>();
        assert(rtdb_value::comparison::same(key, key));
        assert(charges.charges(key, opened as int));
    }
    let found = charges.find(&key);
    assert(found == Some(opened));
    assert(charges.histories.count() == 1 && call_ensures(plan, (opened,), charges.groups@[0]));
}

fn registry_and_history_share_the_basis<P>(since: u64, places: &P, present: bool) {
    let claim = crate::guard_reads::Claim::Unchanged { since };
    let position = crate::guard_reads::registry_at(claim);
    let answer = crate::guard_reads::reads(claim, present, crate::guard_reads::Places::Registry(Some(places)));
    assert(answer matches Some(read) && read.after == position && read.after == Some(since)
        && read.standing == present && *read.of == *places);
}

fn staged_index_cannot_mask_an_unordered_active_one<A, S>(active: &A, staged: &S) {
    let found = crate::unique_read::counts(
        Some(crate::unique_read::Named { index: active, ordered: false }),
        false,
        Some(crate::unique_read::Named { index: staged, ordered: true }),
    );
    assert(found is None);
}

fn disclosure_is_inside_the_checked_window(since: u64, through: u64, at: u64, wholesale: Option<u64>) {
    let rows = crate::evidence::is_of_window(since, through, None, wholesale, Some(at));
    let tells = crate::evidence::tells_of_an_erase(since, Some(at));
    let registry = crate::evidence::is_of_window(since, through, Some(at), None, None);
    assert((rows && tells) ==> registry);
    assert(registry == (since < at && at <= through));
}

fn unique_count_needs_every_prefix(count: u64, keys: &[(bool, bool)], at: usize) {
    let answer = crate::evidence::holds_once(count, keys);
    assert(at < keys@.len() && crate::evidence::contradicts(count, keys@, at as int) ==> answer is None);
}

pub open spec fn overlap(uncovered: Set<Seq<char>>, fields: Seq<String>) -> bool {
    exists|i: int| 0 <= i < fields.len() && !uncovered.contains(#[trigger] fields[i]@)
}

// A decimal's precision and scale affect its encoding, never the field it reads.
pub open spec fn sum_name(sum: SumColumn) -> Seq<char> {
    match sum {
        SumColumn::Int64(s) => s@,
        SumColumn::Decimal { column, .. } => column@,
    }
}

/// Binding a typed total as a projection adds no filter or partition.
/// Expiry folding checks the same names even when erase carries are off.
pub fn typed_total(
    uncovered: &BTreeSet<String>, keep: bool, fold: bool, groups: &[String], names: &[String],
    sums: &[SumColumn],
)
    requires
        vstd::std_specs::btree::btree_set_inv(uncovered),
        sums.len() == names.len(),
        forall|i: int| 0 <= i < names.len() ==> sum_name(#[trigger] sums@[i]) == names@[i]@,
{
    let erased = ErasedColumns::Except(uncovered);
    let refuses = erased.covers_declaration(keep, fold, groups, names);
    let projected = erased.covers_projection(&[], groups, &[], sums);
    assert(refuses == ((keep || fold) &&
        (overlap(uncovered.deep_view(), groups@) || overlap(uncovered.deep_view(), names@))));
    assert forall|i: int| 0 <= i < sums.len() implies
        #[trigger] coverage::measure(sums@[i]) == names@[i]@ by {}
    proof {
        if overlap(uncovered.deep_view(), names@) {
            let i = choose|i: int| 0 <= i < names.len() && !uncovered.deep_view().contains(#[trigger] names@[i]@);
            assert(coverage::measure(sums@[i]) == names@[i]@);
            assert(coverage::measures(erased, sums@));
        }
    }
    assert(refuses == ((keep || fold) && projected));
}

/// The general index layer also reads partition and filter fields.
pub fn projection_inputs(
    uncovered: &BTreeSet<String>, partitions: &[String], groups: &[String], filters: &[String], sums: &[SumColumn],
)
    requires
        vstd::std_specs::btree::btree_set_inv(uncovered),
{
    let erased = ErasedColumns::Except(uncovered);
    let refuses = erased.covers_projection(partitions, groups, filters, sums);
    let ghost outside = uncovered.deep_view();
    proof {
        if coverage::measures(erased, sums@) {
            let i = choose|i: int| 0 <= i < sums.len()
                && coverage::covered(erased, #[trigger] coverage::measure(sums@[i]));
            assert(coverage::measure(sums@[i]) == sum_name(sums@[i]));
        }
        if exists|i: int| 0 <= i < sums.len() && !outside.contains(#[trigger] sum_name(sums@[i])) {
            let i = choose|i: int| 0 <= i < sums.len() && !outside.contains(#[trigger] sum_name(sums@[i]));
            assert(coverage::measure(sums@[i]) == sum_name(sums@[i]));
            assert(coverage::measures(erased, sums@));
        }
    }
    assert(refuses == (overlap(outside, partitions@) || overlap(outside, groups@)
        || overlap(outside, filters@) || (exists|i: int| 0 <= i < sums.len()
            && !outside.contains(#[trigger] sum_name(sums@[i])))));
}

// Where the equality of the groups never tells a copy from its original, a list of copies is admitted.
proof fn copies_agree<T: Clone, F: Fn(&T, &T) -> bool>(groups: Seq<T>, selected: Seq<T>, at: Seq<int>, same: F)
    requires
        selected.len() > 0, crate::fit::occurrences(groups, selected, at, crate::fit::copied()),
        forall|a: T, b: T| #[trigger] cloned(a, b) ==> crate::fit::must_agree(same)(a, b),
    ensures crate::fit::admitted(groups, selected, crate::fit::must_agree(same)),
{
    assert forall|j: int| 0 <= j < at.len() implies 0 <= #[trigger] at[j] < groups.len()
        && crate::fit::must_agree(same)(groups[at[j]], selected[j]) by {
        assert(crate::fit::copied()(groups[at[j]], selected[j]));
    }
    assert(crate::fit::occurrences(groups, selected, at, crate::fit::must_agree(same)));
}

// Crossing payloads carry the judge's issue-specific evidence. Only
// request positions influence the denial receipt. `same` is the equality of the groups, which must never tell a copy from
// what it is a copy of.
pub fn fit_replay<T: Clone, U, F: Fn(&T, &T) -> bool>(groups: &[T], failed: &[(usize, U)], same: F)
    requires
        forall|a: T, b: T| #[trigger] cloned(a, b) ==> crate::fit::must_agree(same)(a, b),
        forall|a: &T, b: &T| #[trigger] call_requires(same, (a, b)),
{
    let projected = crate::fit::project(groups, failed);
    if let Some(selected) = projected {
        proof {
            let at = choose|at: Seq<int>| #[trigger] crate::fit::occurrences(groups@, selected@, at, crate::fit::copied())
                && forall|q: int| 0 <= q < groups.len() ==>
                    #[trigger] crate::fit::failed_at(failed@, failed@.len() as int, q) == at.contains(q);
            copies_agree(groups@, selected@, at, same);
        }
        let accepted = crate::fit::admits_denials(groups, &selected, same);
        assert(accepted);
    } else {
        assert(failed.len() == 0 || exists|i: int| 0 <= i < failed.len()
            && (#[trigger] failed@[i]).0 >= groups.len());
    }
}

// The encoder accepts the initial coordinate. Only a positive position
// can come back as an operation on a committed batch.
pub fn erasure_round_trip(position: Version, ordinal: u32) {
    let id = erasure_id(position, ordinal);
    let found = erasure_of(id);
    proof { fields(position.0, ordinal); }
    assert(found == if position.0 == 0 { None } else { Some((position, ordinal)) });
}

// Different coordinates remain distinct even at position zero.
pub fn erasure_identity(a: Version, i: u32, b: Version, j: u32) {
    let one = erasure_id(a, i);
    let two = erasure_id(b, j);
    proof {
        fields(a.0, i);
        fields(b.0, j);
        assert((one@ == two@) == (a == b && i == j));
    }
}

// Compare replay's regenerated bytes with a status reader decoding any
// supplied identifier. Both must recover the same original ordinal.
pub fn erasure_replay(id: [u8; 16], position: Version, ordinal: u32) {
    let expected = erasure_id(position, ordinal);
    let actual = erasure_of(id);
    proof { fields(position.0, ordinal); }
    assert((actual == Some((position, ordinal))) == (position.0 > 0 && id@ == expected@));
}

// The transport supplies arbitrary bytes. Wrong width fails before
// the status lookup, while a purge notice requires the exact issuer.
pub fn erasure_receipt(data: &[u8], position: Version, ordinal: u32) {
    let raw = erasure_bytes(data);
    let status = match raw { Some(id) => erasure_of(id), None => None };
    let number = match raw { Some(id) => erasure_at(id, position), None => None };
    let expected = erasure_id(position, ordinal);
    proof { fields(position.0, ordinal); }
    assert(raw.is_some() == (data@.len() == 16));
    assert((status == Some((position, ordinal))) == (number == Some(ordinal)));
    assert((number == Some(ordinal)) == (position.0 > 0 && data@ == expected@));
}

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
    assert(between == WindowDecision::Outside(WindowSide::Early));
    assert(floor == WindowDecision::Outside(WindowSide::Early));
}

pub fn a_time_at_or_past_before_is_late(not_before: i64, before: i64, assigned: i64)
    requires not_before <= assigned, before <= assigned,
{
    let between = judge_within(Some(WindowBounds::Between { not_before, before }), assigned);
    let ceiling = judge_within(Some(WindowBounds::Before(before)), assigned);
    assert(between == WindowDecision::Outside(WindowSide::Late));
    assert(ceiling == WindowDecision::Outside(WindowSide::Late));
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

// A window that a submission can carry admits its lower bound, so no window refuses every time.
pub fn a_built_window_admits_a_time(not_before: Timestamp, before: Timestamp) {
    if let Some(window) = HistoryWindow::between(not_before, before) {
        let at_start = window.judge(not_before);
        assert(at_start is Ok);
        let at_end = window.judge(before);
        assert(at_end matches Err(WindowSide::Late));
    }
}

// The judge reads a submission's window through `bounds`, and a caller through `judge`. They agree.
pub fn the_judge_and_the_window_agree(window: HistoryWindow, assigned: Timestamp) {
    let told = window.judge(assigned);
    let decided = judge_within(Some(window.bounds()), assigned.0);
    assert((decided == WindowDecision::Admitted) <==> (told is Ok));
}

// A window read from its two bounds states them again.
pub fn bounds_come_back(not_before: Option<Timestamp>, before: Option<Timestamp>) {
    if let Ok(Some(window)) = HistoryWindow::from_bounds(not_before, before) {
        let end = window.before();
        assert(micros(end) == micros(before));
        assert(lower(window) == micros(not_before));
    }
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

// What the two questions of the judge say of one version's valid time. A changed version that does not meet the window from
// the read's present through the commit was in neither answer, and a stored one that did not cross is in both or in none.
pub fn a_version_the_judge_passed_answers_the_same(
    from: i64, to: Option<i64>, present: i64, commit: i64,
) -> (out: (bool, bool))
    requires present <= commit,
    ensures
        !out.0 ==> !shown(from, to, present) && !shown(from, to, commit),
        !out.1 ==> shown(from, to, present) == shown(from, to, commit),
{
    let until = through(present, commit);
    let met = overlaps(from, to, present, until);
    proof {
        if shown(from, to, present) || shown(from, to, commit) { held_versions_meet(from, to, present, commit, until); }
    }
    (met, moved(from, to, present, commit))
}

// A batch is admitted only when every guard judged at its predecessor found no conflict there.
pub fn an_admitted_batch_left_no_guard_in_conflict(checks: &[GuardCheck], conflicts: Ghost<Seq<Option<u64>>>) -> (admitted: bool)
    requires
        conflicts@.len() == checks@.len(),
        forall|i: int| 0 <= i < checks@.len() && (#[trigger] checks@[i]) is Passed ==> conflicts@[i] is None,
    ensures admitted ==> forall|i: int| 0 <= i < checks@.len() ==> (#[trigger] conflicts@[i]) is None,
{
    let folded = fold_guards(checks);
    proof {
        if folded is Ok {
            assert forall|i: int| 0 <= i < checks@.len() implies (#[trigger] conflicts@[i]) is None by { assert(checks@[i] is Passed); }
        }
    }
    folded.is_ok()
}

// A condition takes the fold of its guards, as a batch does. It holds exactly when each of them passes, and it is false
// only where one of them is in conflict and none lacks its evidence. So no guard says less under a condition.
pub fn a_condition_is_the_fold_of_its_guards(checks: &[GuardCheck]) -> (out: Option<bool>)
    ensures
        out == Some(true) <==> forall|i: int| 0 <= i < checks@.len() ==> (#[trigger] checks@[i]) is Passed,
        out == Some(false) ==> {
            &&& forall|i: int| 0 <= i < checks@.len() ==> !immediate(#[trigger] checks@[i])
            &&& exists|i: int| 0 <= i < checks@.len() && (#[trigger] checks@[i]) is Conflict
        },
{
    match fold_guards(checks) {
        Ok(()) => Some(true),
        Err(GuardRefusal::AssertFailed { guard, .. }) => {
            assert(checks@[guard as int] is Conflict);
            Some(false)
        }
        Err(_) => None,
    }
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

proof fn fit_request_selected<T: Clone, K: Ord, F: Fn(&T, &T) -> bool>(
    items: Seq<T>, all: Seq<K>, crossed: Seq<&K>, selected: Seq<T>, same: F,
)
    requires
        selected.len() > 0,
        forall|a: T, b: T| #[trigger] cloned(a, b) ==> crate::fit::must_agree(same)(a, b),
        exists|at: Seq<int>| #[trigger] crate::fit::occurrences(items, selected, at, crate::fit::copied())
            && forall|q: int| 0 <= q < items.len() ==> #[trigger] at.contains(q) == crate::fit::crossed_at(all, crossed, q),
    ensures
        exists|at: Seq<int>| #[trigger] crate::fit::occurrences(items, selected, at, crate::fit::must_agree(same)),
{
    let at = choose|at: Seq<int>| #[trigger] crate::fit::occurrences(items, selected, at, crate::fit::copied())
        && forall|q: int| 0 <= q < items.len() ==> #[trigger] at.contains(q) == crate::fit::crossed_at(all, crossed, q);
    assert forall|q: int| 0 <= q < items.len() && #[trigger] crate::fit::crossed_at(all, crossed, q) implies
        exists|j: int| 0 <= j < selected.len() && cloned(items[q], #[trigger] selected[j]) by {
        assert(at.contains(q));
        let j = choose|j: int| 0 <= j < at.len() && at[j] == q;
        assert(crate::fit::copied()(items[at[j]], selected[j]));
    }
    assert forall|j: int| #![trigger selected[j]] 0 <= j < selected.len() implies
        exists|q: int| 0 <= q < items.len() && #[trigger] crate::fit::crossed_at(all, crossed, q)
            && cloned(items[q], selected[j]) by {
        let q = at[j];
        assert(at.contains(q));
        assert(crate::fit::crossed_at(all, crossed, q));
        assert(crate::fit::copied()(items[at[j]], selected[j]));
    }
    copies_agree(items, selected, at, same);
    assert(crate::fit::occurrences(items, selected, at, crate::fit::must_agree(same)));
}

/// From admission to replay, starting with only the request's own keys.
/// Each crossed key has its group in the receipt, and no other group enters it.
pub fn fit_request<T: Clone, K: Ord, F: Fn(&T, &T) -> bool>(items: &[T], keys: Vec<K>, crossed: &[&K], same: F)
    requires
        forall|a: T, b: T| #[trigger] cloned(a, b) ==> crate::fit::must_agree(same)(a, b),
        forall|a: &T, b: &T| #[trigger] call_requires(same, (a, b)),
        vstd::laws_cmp::obeys_cmp::<K>(), keys@.len() == items@.len(),
{
    let ghost all = keys@;
    let Some(index) = crate::fit::index(keys) else {
        assert(!crate::fit::distinct(all));
        return;
    };
    assert(crate::fit::indexes(all, index@));
    let Some(selected) = crate::fit::denied(items, &index, crossed) else {
        assert(crossed@.len() == 0
            || exists|j: int| 0 <= j < crossed@.len() && !crate::fit::requested(all, *#[trigger] crossed@[j]));
        return;
    };
    proof {
        assert(exists|at: Seq<int>| #[trigger] crate::fit::occurrences(items@, selected@, at, crate::fit::copied())
            && forall|q: int| 0 <= q < items@.len() ==> #[trigger] at.contains(q) == crate::fit::crossed_at(all, crossed@, q));
        fit_request_selected(items@, all, crossed@, selected@, same);
    }
    let accepted = crate::fit::admits_denials(items, &selected, same);
    assert(accepted);
}

proof fn sum_without(values: Seq<u64>, i: int)
    requires 0 <= i < values.len(),
    ensures rtdb_value::algebra::fold::sum(values) == rtdb_value::algebra::fold::sum(values.remove(i)) + values[i],
    decreases values.len(),
{
    let rest = values.remove(i);
    if i < values.len() - 1 {
        sum_without(values.drop_last(), i);
        assert(rest.drop_last() == values.drop_last().remove(i));
    } else { assert(rest == values.drop_last()); }
}

proof fn same_keys_same_sum(map: Map<u64, u64>, left: Seq<u64>, right: Seq<u64>)
    requires left.no_duplicates(), right.no_duplicates(), left.to_set() == right.to_set(),
    ensures rtdb_value::algebra::fold::sum(left.map_values(|k: u64| map[k])) == rtdb_value::algebra::fold::sum(right.map_values(|k: u64| map[k])),
    decreases left.len(),
{
    let value = |k: u64| map[k];
    if left.len() == 0 {
        if right.len() > 0 { assert(left.to_set().contains(right[0])) by { assert(right.to_set().contains(right[0])); } }
    } else {
        let key = left.last();
        assert(right.to_set().contains(key)) by { assert(left.to_set().contains(key)); }
        let i = choose|i: int| 0 <= i < right.len() && right[i] == key;
        let (a, b) = (left.drop_last(), right.remove(i));
        assert forall|k: u64| #[trigger] a.to_set().contains(k) == b.to_set().contains(k) by {
            if a.contains(k) {
                let j = choose|j: int| 0 <= j < a.len() && a[j] == k;
                assert(left[j] == k && k != key);
                assert(right.to_set().contains(k)) by { assert(left.to_set().contains(k)); }
                let n = choose|n: int| 0 <= n < right.len() && right[n] == k;
                assert(b[if n < i { n } else { n - 1 }] == k);
            }
            if b.contains(k) {
                let j = choose|j: int| 0 <= j < b.len() && b[j] == k;
                let n = if j < i { j } else { j + 1 };
                assert(right[n] == k && k != key);
                assert(left.to_set().contains(k)) by { assert(right.to_set().contains(k)); }
                let m = choose|m: int| 0 <= m < left.len() && left[m] == k;
                assert(a[m] == k);
            }
        }
        assert(a.to_set() =~= b.to_set());
        assert forall|m: int, n: int| 0 <= m < b.len() && 0 <= n < b.len() && m != n implies b[m] != b[n] by {
            assert(right[if m < i { m } else { m + 1 }] != right[if n < i { n } else { n + 1 }]);
        }
        same_keys_same_sum(map, a, b);
        assert(left.map_values(value).drop_last() =~= a.map_values(value));
        assert(right.map_values(value).remove(i) =~= b.map_values(value));
        sum_without(right.map_values(value), i);
    }
}

/// A map has one total, so an account cannot be read two ways.
pub(crate) proof fn one_total(map: Map<u64, u64>, left: int, right: int)
    requires crate::exposure::totals(map, left), crate::exposure::totals(map, right),
    ensures left == right,
{
    let a = choose|keys: Seq<u64>| #[trigger] keys.no_duplicates() && keys.to_set() == map.dom()
        && left == rtdb_value::algebra::fold::sum(keys.map_values(|k: u64| map[k]));
    let b = choose|keys: Seq<u64>| #[trigger] keys.no_duplicates() && keys.to_set() == map.dom()
        && right == rtdb_value::algebra::fold::sum(keys.map_values(|k: u64| map[k]));
    same_keys_same_sum(map, a, b);
}

/// The decision of `GroupPlan::first_crossing` from the parent's rows and the planned debits.
/// `listed` is absent for an exact parent, whose account alone gives what is spent.
pub(crate) fn first_crossing<K, R>(
    debits: Vec<(u64, i128, bool)>, blocks: &BTreeMap<u64, u64>, credits: &BTreeMap<u64, u64>,
    listed: Option<Vec<crate::exposure::Listed<K, R>>>, contradiction: R,
)
    requires btree_map_wf(blocks), btree_map_wf(credits),
{
    let mut prefix = crate::prefix::Prefix::<Ghost<int>>::new();
    let ghost steps = Seq::new(debits@.len(), |i: int|
        crate::prefix::Step { max: debits@[i].0, delta: debits@[i].1, refuses: debits@[i].2, at: Ghost(i) });
    let mut i = 0;
    assert(steps.take(0) == Seq::<crate::prefix::Step<Ghost<int>>>::empty());
    while i < debits.len()
        invariant
            i <= debits.len(), steps.len() == debits@.len(), prefix.summarizes(steps.take(i as int)),
            forall|n: int| 0 <= n < steps.len() ==> #[trigger] steps[n] == (crate::prefix::Step {
                max: debits@[n].0, delta: debits@[n].1, refuses: debits@[n].2, at: Ghost(n) }),
        decreases debits.len() - i,
    {
        let (max, delta, refuses) = debits[i];
        if prefix.record(max, delta, refuses, Ghost(i as int)).is_none() { return; }
        assert(steps.take(i as int + 1) == steps.take(i as int).push(steps[i as int]));
        i += 1;
    }
    assert(steps.take(i as int) == steps);
    let spent = match listed {
        None => {
            let Some(spent) = crate::exposure::granted(blocks) else { return };
            assert(crate::exposure::totals(blocks@, spent as int));
            spent
        }
        Some(rows) => match crate::exposure::spent(rows, contradiction) {
            Ok(spent) => {
                assert(crate::exposure::complete(rows@) && spent == crate::exposure::held(rows@));
                assert(forall|n: int| 0 <= n < rows@.len() ==> (#[trigger] rows@[n]).block is Ok);
                spent
            }
            Err(crate::exposure::Unread::Keys(keys)) => {
                assert(keys@.len() > 0 && keys@ == crate::exposure::missing(rows@));
                return;
            }
            Err(crate::exposure::Unread::Refused(_)) => {
                assert(!crate::exposure::complete(rows@) || crate::exposure::held(rows@) > u64::MAX);
                return;
            }
        },
    };
    let Some(exposure) = crate::exposure::net(spent, credits) else { return };
    assert(crate::exposure::totals(credits@, spent - exposure));
    let Some(found) = prefix.first(exposure) else {
        assert(!crate::prefix::bounded(steps, exposure as int));
        return;
    };
    assert(crate::prefix::bounded(steps, exposure as int));
    assert(found is Some == exists|n: int| 0 <= n < steps.len() && #[trigger] crate::prefix::crosses(steps, exposure as int, n)) by {
        if found is Some {
            let n = choose|n: int| #[trigger] crate::prefix::first_at(steps, exposure as int, n);
            assert(crate::prefix::crosses(steps, exposure as int, n));
        }
    }
    if let Some(found) = found {
        assert(crate::prefix::first_at(steps, exposure as int, found.at@));
        assert(found.headroom < debits@[found.at@].1 + crate::prefix::balance(steps, found.at@) || found.full);
    }
}

/// A bound that owes nothing holds no more than its maximum. What its blocks hold above it is exactly what it owes.
pub(crate) proof fn debt_names_the_excess(max: u64, blocks: u64, free: u64, debt: u64)
    requires crate::pool::conserves(max, blocks, free, debt),
    ensures
        debt == 0 ==> blocks <= max,
        blocks > max ==> debt == blocks - max && free == 0,
{}

/// The movements of an account that `BoundRow` makes. Each leaves it conserved, so a refusal and a debt are both judged on what the
/// blocks hold.
pub(crate) fn account_moves(max: u64, blocks: u64, free: u64, debt: u64, back: u64, next: u64, add: u64)
    requires crate::pool::conserves(max, blocks, free, debt), back <= blocks, blocks - back + add <= u64::MAX,
{
    let (free, debt) = crate::pool::returned(free, debt, back);
    let blocks = blocks - back;
    assert(crate::pool::conserves(max, blocks, free, debt));
    let (free, debt) = crate::pool::resized(max, free, debt, next);
    assert(crate::pool::conserves(next, blocks, free, debt));
    if let Some(amount) = crate::pool::lent(free, add) {
        assert(crate::pool::conserves(next, (blocks + amount) as u64, (free - amount) as u64, debt));
        proof { debt_names_the_excess(next, (blocks + amount) as u64, (free - amount) as u64, debt); }
        assert(add > 0 ==> blocks + amount <= next);
    } else {
        assert(blocks + add > next);
        let after = crate::pool::taken(free, debt, add);
        assert(after is Some);
        let Some((free, debt)) = after else { return };
        assert(crate::pool::conserves(next, (blocks + add) as u64, free, debt));
    }
}

/// An absent account gives every answer that the deleted one would give, under the maximum `next` that holds at the next use, zero
/// and a changed one included. `counted` is the quantity of the stored rows that the account was charged, which is what its blocks
/// spent less what is owed to its owners.
///
/// Nothing that belonged to it can come later and find it missing. `counted` is zero, so no row is left with a charge that is not
/// already balanced, and a later refund starts a credit at the absent account as it would at the kept one. The account and the rows
/// that it counts are read at one cut, so the same holds after a restore to an earlier cut and in a fork.
pub(crate) fn a_deleted_account_answers_as_an_absent_one(
    max: u64, spent: u64, headroom: u64, free: u64, debt: u64, credit: u64, leased: bool, next: u64, counted: Ghost<int>,
)
    requires spent + headroom <= u64::MAX, counted@ == spent - credit,
{
    if !crate::pool::emptied(max, spent + headroom, headroom, free, debt, credit != 0, leased) { return; }
    assert(spent == 0 && credit == 0 && counted@ == 0);
    // Once its headroom is back, the kept account is all free, as an account that was never opened is.
    let (free, debt) = crate::pool::returned(free, debt, headroom);
    assert(crate::pool::conserves(max, 0, free, debt));
    assert(free == max && debt == 0);
    let (free, debt) = crate::pool::resized(max, free, debt, next);
    assert(crate::pool::conserves(next, 0, free, debt));
    assert(free == next && debt == 0);
}

/// The order in which `spend` compares two crossings: the operation that made it, then the bound's key.
pub(crate) open spec fn sooner() -> spec_fn((u64, u64), (u64, u64)) -> bool {
    |a: (u64, u64), b: (u64, u64)| a.0 < b.0 || a.0 == b.0 && a.1 < b.1
}

/// `spend` over the answers of its bounds: a commit is applied only when no bound is crossed, and a refusal names a crossed one
/// that no other crossing precedes.
pub(crate) fn judged_bounds<K, R>(asked: Vec<Result<Option<(u64, u64)>, crate::exposure::Unread<K, R>>>) -> (out: Result<Option<(u64, u64)>, ()>)
    ensures
        out == Ok::<Option<(u64, u64)>, ()>(None) ==>
            forall|i: int| 0 <= i < asked@.len() ==> #[trigger] asked@[i] == Ok::<Option<(u64, u64)>, crate::exposure::Unread<K, R>>(None),
        out matches Ok(Some(named)) ==> {
            &&& exists|i: int| 0 <= i < asked@.len()
                && #[trigger] asked@[i] == Ok::<Option<(u64, u64)>, crate::exposure::Unread<K, R>>(Some(named))
            &&& forall|i: int| 0 <= i < asked@.len() ==>
                ((#[trigger] asked@[i]) matches Ok(Some(other)) ==> !sooner()(other, named))
        },
        out is Err ==> exists|i: int| 0 <= i < asked@.len() && (#[trigger] asked@[i]) is Err,
{
    let ghost all = asked@;
    let found = match crate::verdict::gathered(asked) { Ok(found) => found, Err(_) => return Err(()) };
    proof {
        crate::verdict::answers_are_the_asked(all);
        assert(crate::verdict::read(all));
    }
    let precedes = |a: &(u64, u64), b: &(u64, u64)| -> (yes: bool)
        ensures yes == sooner()(*a, *b)
    { a.0 < b.0 || a.0 == b.0 && a.1 < b.1 };
    let first = crate::verdict::earliest(found.as_slice(), precedes);
    proof { assert(crate::verdict::tells_precedes(precedes, sooner())); }
    let Some(at) = first else {
        assert forall|i: int| 0 <= i < all.len() implies
            #[trigger] all[i] == Ok::<Option<(u64, u64)>, crate::exposure::Unread<K, R>>(None)
        by {
            if let Ok(Some(answer)) = all[i] { assert(crate::verdict::answers(all).contains(answer)); }
        }
        return Ok(None);
    };
    let named = found[at];
    assert forall|i: int| 0 <= i < all.len() implies ((#[trigger] all[i]) matches Ok(Some(other)) ==> !sooner()(other, named)) by {
        if let Ok(Some(other)) = all[i] {
            let j = choose|j: int| 0 <= j < found@.len() && found@[j] == other;
            assert(!sooner()(found@[j], found@[at as int]));
        }
    }
    Ok(Some(named))
}

/// One row write of an operation, at the assigned instant: the row it leaves at `at`, or its removal.
pub(crate) ghost struct RowWrite<A, R> { pub at: A, pub after: Option<R>, pub erase: bool }

/// A bounded total: where it counts each row, and whether an erase keeps the row's share.
#[verifier::reject_recursive_types(R)]
pub(crate) ghost struct Total<R> { pub max: u64, pub keeps_erased: bool, pub share: spec_fn(R) -> crate::debits::Share }

pub(crate) open spec fn row_at<A, R>(rows: Map<A, R>, at: A) -> Option<R> {
    if rows.contains_key(at) { Some(rows[at]) } else { None }
}

pub(crate) open spec fn written<A, R>(rows: Map<A, R>, write: RowWrite<A, R>) -> Map<A, R> {
    match write.after { Some(row) => rows.insert(write.at, row), None => rows.remove(write.at) }
}

pub(crate) open spec fn rows_after<A, R>(rows: Map<A, R>, writes: Seq<RowWrite<A, R>>) -> Map<A, R>
    decreases writes.len()
{
    if writes.len() == 0 { rows } else { written(rows_after(rows, writes.drop_last()), writes.last()) }
}

pub(crate) open spec fn share_of<R>(total: Total<R>, row: Option<R>) -> Option<crate::debits::Share> {
    match row { Some(row) => Some((total.share)(row)), None => None }
}

/// The edits `Plan::record` makes for one write: one for each total that does not keep an erased row.
pub(crate) open spec fn write_edits<R>(totals: Seq<Total<R>>, erase: bool, before: Option<R>, after: Option<R>) -> Seq<crate::debits::Edit>
    decreases totals.len()
{
    if totals.len() == 0 { Seq::empty() } else {
        let (earlier, total) = (write_edits(totals.drop_last(), erase, before, after), totals.last());
        if erase && total.keeps_erased { earlier } else {
            earlier.push(crate::debits::Edit { max: total.max, before: share_of(total, before), after: share_of(total, after) })
        }
    }
}

pub(crate) open spec fn operation_edits<A, R>(totals: Seq<Total<R>>, rows: Map<A, R>, writes: Seq<RowWrite<A, R>>) -> Seq<crate::debits::Edit>
    decreases writes.len()
{
    if writes.len() == 0 { Seq::empty() } else {
        let (earlier, write) = (writes.drop_last(), writes.last());
        operation_edits(totals, rows, earlier)
            + write_edits(totals, write.erase, row_at(rows_after(rows, earlier), write.at), write.after)
    }
}

/// What a row adds to the group across the table's totals.
pub(crate) open spec fn weight<R>(totals: Seq<Total<R>>, group: int, row: Option<R>) -> int
    decreases totals.len()
{
    if totals.len() == 0 { 0 } else {
        weight(totals.drop_last(), group, row) + crate::debits::amount(share_of(totals.last(), row), group)
    }
}

/// What a write's erase leaves in the totals that keep erased rows.
pub(crate) open spec fn kept<R>(totals: Seq<Total<R>>, group: int, erase: bool, before: Option<R>, after: Option<R>) -> int
    decreases totals.len()
{
    if totals.len() == 0 { 0 } else {
        let total = totals.last();
        kept(totals.drop_last(), group, erase, before, after) + if erase && total.keeps_erased {
            crate::debits::amount(share_of(total, before), group) - crate::debits::amount(share_of(total, after), group)
        } else { 0 }
    }
}

pub(crate) open spec fn retained<A, R>(totals: Seq<Total<R>>, group: int, rows: Map<A, R>, writes: Seq<RowWrite<A, R>>) -> int
    decreases writes.len()
{
    if writes.len() == 0 { 0 } else {
        let (earlier, write) = (writes.drop_last(), writes.last());
        retained(totals, group, rows, earlier)
            + kept(totals, group, write.erase, row_at(rows_after(rows, earlier), write.at), write.after)
    }
}

/// The group's bounded quantity over the rows live at the instant.
pub(crate) open spec fn stock<A, R>(totals: Seq<Total<R>>, group: int, rows: Map<A, R>) -> int
    decreases rows.dom().len()
{
    if rows.dom().len() == 0 { 0 } else {
        let at = rows.dom().choose();
        weight(totals, group, Some(rows[at])) + stock(totals, group, rows.remove(at))
    }
}

proof fn stock_without<A, R>(totals: Seq<Total<R>>, group: int, rows: Map<A, R>, at: A)
    requires rows.contains_key(at),
    ensures stock(totals, group, rows) == weight(totals, group, Some(rows[at])) + stock(totals, group, rows.remove(at)),
    decreases rows.dom().len(),
{
    let first = rows.dom().choose();
    assert(rows.dom().contains(at));
    assert(rows.dom().len() > 0) by { assert(rows.dom().remove(at).len() == rows.dom().len() - 1); }
    assert(rows.dom().contains(first));
    if first != at {
        let (a, b) = (rows.remove(first), rows.remove(at));
        assert(a.dom() =~= rows.dom().remove(first) && b.dom() =~= rows.dom().remove(at));
        stock_without(totals, group, a, at);
        stock_without(totals, group, b, first);
        assert(a.remove(at) =~= b.remove(first));
    }
}

proof fn weightless<R>(totals: Seq<Total<R>>, group: int)
    ensures weight(totals, group, None::<R>) == 0,
    decreases totals.len(),
{
    if totals.len() > 0 { weightless(totals.drop_last(), group); }
}

proof fn stock_written<A, R>(totals: Seq<Total<R>>, group: int, rows: Map<A, R>, write: RowWrite<A, R>)
    ensures stock(totals, group, written(rows, write)) - stock(totals, group, rows)
        == weight(totals, group, write.after) - weight(totals, group, row_at(rows, write.at)),
{
    let (next, rest) = (written(rows, write), rows.remove(write.at));
    weightless(totals, group);
    if rows.contains_key(write.at) { stock_without(totals, group, rows, write.at); } else { assert(rest =~= rows); }
    if write.after is Some {
        stock_without(totals, group, next, write.at);
        assert(next.remove(write.at) =~= rest);
    }
}

proof fn net_append(left: Seq<crate::debits::Edit>, right: Seq<crate::debits::Edit>, group: int)
    ensures crate::debits::net(left + right, group) == crate::debits::net(left, group) + crate::debits::net(right, group),
    decreases right.len(),
{
    if right.len() == 0 { assert(left + right =~= left); } else {
        assert((left + right).drop_last() =~= left + right.drop_last());
        net_append(left, right.drop_last(), group);
    }
}

proof fn write_net<R>(totals: Seq<Total<R>>, group: int, erase: bool, before: Option<R>, after: Option<R>)
    ensures crate::debits::net(write_edits(totals, erase, before, after), group)
        == weight(totals, group, after) - weight(totals, group, before) + kept(totals, group, erase, before, after),
    decreases totals.len(),
{
    if totals.len() > 0 {
        write_net(totals.drop_last(), group, erase, before, after);
        let (all, earlier) = (write_edits(totals, erase, before, after), write_edits(totals.drop_last(), erase, before, after));
        if !(erase && totals.last().keeps_erased) { assert(all.drop_last() =~= earlier); }
    }
}

/// An operation's net change of a group is the change its writes make to the group's rows, and to what erased rows leave in it.
pub(crate) proof fn net_is_row_change<A, R>(totals: Seq<Total<R>>, group: int, rows: Map<A, R>, writes: Seq<RowWrite<A, R>>)
    ensures crate::debits::net(operation_edits(totals, rows, writes), group)
        == stock(totals, group, rows_after(rows, writes)) + retained(totals, group, rows, writes) - stock(totals, group, rows),
    decreases writes.len(),
{
    if writes.len() > 0 {
        let (earlier, write) = (writes.drop_last(), writes.last());
        let now = rows_after(rows, earlier);
        net_is_row_change(totals, group, rows, earlier);
        net_append(operation_edits(totals, rows, earlier), write_edits(totals, write.erase, row_at(now, write.at), write.after), group);
        write_net(totals, group, write.erase, row_at(now, write.at), write.after);
        stock_written(totals, group, now, write);
    }
}

/// The opening read finds the one version `at` holds, refuses two and reports none.
pub(crate) fn opening_row<R, F: Fn(&R) -> bool>(versions: &[R], active: &F, Ghost(at): Ghost<spec_fn(R) -> bool>)
    requires
        forall|i: int| 0 <= i < versions@.len() ==> #[trigger] call_requires(active, (&versions@[i],)),
        forall|row: R, held: bool| #[trigger] call_ensures(active, (&row,), held) ==> held == at(row),
{
    let found = crate::rows::sole(versions, active);
    assert forall|i: int, held: bool| 0 <= i < versions@.len() && #[trigger] call_ensures(active, (&versions@[i],), held) implies held == at(versions@[i]) by {}
    if let Some(Some(row)) = found {
        let ghost i = choose|i: int| 0 <= i < versions@.len() && *row == versions@[i] && #[trigger] call_ensures(active, (&versions@[i],), true)
            && forall|j: int| 0 <= j < versions@.len() && j != i ==> #[trigger] call_ensures(active, (&versions@[j],), false);
        assert(at(versions@[i]));
        assert forall|j: int| 0 <= j < versions@.len() && j != i implies !at(#[trigger] versions@[j]) by {
            assert(call_ensures(active, (&versions@[j],), false));
        }
    } else if found.is_some() {
        assert forall|j: int| 0 <= j < versions@.len() implies !at(#[trigger] versions@[j]) by {
            assert(call_ensures(active, (&versions@[j],), false));
        }
    }
    assert(found is None == exists|i: int, j: int| 0 <= i < j < versions@.len() && at(#[trigger] versions@[i]) && at(#[trigger] versions@[j]));
    assert((found == Some(None::<&R>)) == forall|i: int| 0 <= i < versions@.len() ==> !at(#[trigger] versions@[i]));
    assert(found matches Some(Some(row)) ==> at(*row) && exists|i: int| 0 <= i < versions@.len() && *row == #[trigger] versions@[i]
        && forall|j: int| 0 <= j < versions@.len() && at(#[trigger] versions@[j]) ==> j == i);
}

/// The groups `Plan::record` gives rows, by their keys: each opens at its key's first row.
pub(crate) fn row_groups<K: Ord>(keys: Vec<K>)
    requires vstd::laws_cmp::obeys_cmp::<K>(),
{
    let ghost all = keys@;
    let mut rest = keys;
    let mut histories = crate::debits::Histories::<usize>::new();
    let mut active = crate::rows::Groups::<K>::new();
    let mut shares: Vec<usize> = Vec::new();
    while rest.len() > 0
        invariant
            vstd::laws_cmp::obeys_cmp::<K>(), rest@.len() + shares@.len() == all.len(), rest@ == all.take(rest@.len() as int),
            active.within(histories.count() as int),
            forall|j: int| 0 <= j < shares@.len() ==> active.opens(all[all.len() - 1 - j], #[trigger] shares@[j] as int),
        decreases rest@.len(),
    {
        let Some(key) = rest.pop() else { return };
        let ghost (k, before) = (key, active);
        assert(all[rest@.len() as int] == k);
        let group = if let Some(group) = active.find(&key) { group } else {
            let history = histories.open();
            active.enter(key, history);
            proof {
                rtdb_value::comparison::comparison::<K>();
                assert(rtdb_value::comparison::same(k, k));
                assert forall|j: int| 0 <= j < shares@.len() implies active.opens(all[all.len() - 1 - j], #[trigger] shares@[j] as int) by {
                    let (other, g) = (all[all.len() - 1 - j], shares@[j] as int);
                    assert(before.opens(other, g));
                    if rtdb_value::comparison::same(k, other) { assert(rtdb_value::comparison::same(other, k)); before.respects(other, k, g); }
                }
            }
            history
        };
        shares.push(group);
    }
    assert forall|i: int, j: int| 0 <= i < shares@.len() && 0 <= j < shares@.len() implies
        (#[trigger] shares@[i] == #[trigger] shares@[j]) == rtdb_value::comparison::same(all[all.len() - 1 - i], all[all.len() - 1 - j]) by {
        active.one_group(histories.count() as int, all[all.len() - 1 - i], all[all.len() - 1 - j], shares@[i] as int, shares@[j] as int);
    }
}

/// One submitted operation as `Plan::record` reads it. `supplied` and `tested` are by group.
pub(crate) struct Submitted {
    pub writes: Vec<(u64, Option<crate::debits::Share>, Option<crate::debits::Share>)>,
    pub client: bool,
    pub supplied: Vec<Option<crate::submit::BoundDisposition>>,
    pub tested: Vec<bool>,
    pub may_owe: bool,
}

pub(crate) open spec fn operation(op: Submitted, n: int) -> crate::debits::Op<usize> {
    crate::debits::Op {
        edits: op.writes@.map_values(|write: (u64, Option<crate::debits::Share>, Option<crate::debits::Share>)|
            crate::debits::Edit { max: write.0, before: write.1, after: write.2 }),
        client: op.client,
        supplied: |group: int| if 0 <= group < op.supplied@.len() { op.supplied@[group] } else { None },
        at: n as usize,
    }
}

pub(crate) open spec fn operations(ops: Seq<Submitted>) -> Seq<crate::debits::Op<usize>> {
    Seq::new(ops.len(), |n: int| operation(ops[n], n))
}

/// The whole of `Plan::record`'s decisions for one operation.
fn record_operation(histories: &mut crate::debits::Histories<usize>, op: &Submitted, at: usize) -> (out: Option<()>)
    ensures
        final(histories).count() == old(histories).count(),
        out is Some ==> forall|ops: Seq<crate::debits::Op<usize>>| #[trigger] old(histories).follows(ops) ==>
            final(histories).follows(ops.push(operation(*op, at as int))),
        out is Some ==> forall|group: int| i128::MIN <= #[trigger] crate::debits::net(operation(*op, at as int).edits, group) <= i128::MAX,
        out is Some ==> crate::debits::declared(operation(*op, at as int).edits),
{
    let ghost edits = operation(*op, at as int).edits;
    let mut changes = crate::debits::Changes::new();
    let mut i = 0;
    assert(edits.take(0) =~= Seq::empty());
    while i < op.writes.len()
        invariant
            i <= op.writes.len(), edits == operation(*op, at as int).edits, edits.len() == op.writes@.len(),
            changes.sums(edits.take(i as int)),
        decreases op.writes.len() - i,
    {
        let (max, before, after) = op.writes[i];
        changes.replace(max, before, after)?;
        assert(edits.take(i + 1) =~= edits.take(i as int).push(edits[i as int]));
        i += 1;
    }
    assert(edits.take(i as int) =~= edits);
    let debits = changes.debits();
    let mut refuses: Vec<bool> = Vec::new();
    let mut k = 0;
    while k < debits.len()
        invariant
            k <= debits.len(), refuses@.len() == k, edits == operation(*op, at as int).edits,
            crate::debits::lists(debits@, edits),
            forall|j: int| 0 <= j < k ==> #[trigger] refuses@[j] == operation(*op, at as int).refuses(debits@[j].group as int),
        decreases debits.len() - k,
    {
        let debit = &debits[k];
        assert(crate::debits::listed(debits@[k as int], edits));
        let supplied = if debit.group < op.supplied.len() { op.supplied[debit.group] } else { None };
        let tested = debit.group < op.tested.len() && op.tested[debit.group];
        match crate::debits::rule(debit.delta, op.client, supplied, tested, op.may_owe) {
            Ok(refused) => refuses.push(refused),
            Err(_) => return None,
        }
        k += 1;
    }
    assert forall|group: int| i128::MIN <= #[trigger] crate::debits::net(edits, group) <= i128::MAX by {
        if crate::debits::net(edits, group) != 0 {
            assert(crate::debits::in_debits(debits@, group));
            let j = choose|j: int| 0 <= j < debits@.len() && (#[trigger] debits@[j]).group == group;
            assert(crate::debits::listed(debits@[j], edits));
        }
    }
    assert(crate::debits::ruled(debits@, refuses@, operation(*op, at as int)));
    histories.record(debits.as_slice(), refuses.as_slice(), at)
}

/// The plan of a whole submit: `count` groups, then every operation in submitted order.
fn plan_operations(submitted: &Vec<Submitted>, count: usize) -> (out: Option<crate::debits::Histories<usize>>)
    ensures
        out matches Some(histories) ==> histories.count() == count && histories.follows(operations(submitted@))
            && (forall|group: int| #[trigger] crate::debits::sized(operations(submitted@), group))
            && forall|n: int| 0 <= n < submitted@.len() ==> crate::debits::declared(#[trigger] operations(submitted@)[n].edits),
{
    let mut histories = crate::debits::Histories::<usize>::new();
    let mut opened = 0;
    while opened < count
        invariant opened <= count, histories.count() == opened, histories.follows(Seq::empty()),
        decreases count - opened,
    {
        histories.open();
        opened += 1;
    }
    let ghost ops = operations(submitted@);
    let mut n = 0;
    assert(ops.take(0) =~= Seq::empty());
    while n < submitted.len()
        invariant
            n <= submitted.len(), ops == operations(submitted@), histories.count() == count, histories.follows(ops.take(n as int)),
            forall|group: int, m: int| 0 <= m < n ==> i128::MIN <= #[trigger] crate::debits::net(ops[m].edits, group) <= i128::MAX,
            forall|m: int| 0 <= m < n ==> crate::debits::declared(#[trigger] ops[m].edits),
        decreases submitted.len() - n,
    {
        record_operation(&mut histories, &submitted[n], n)?;
        assert(ops[n as int] == operation(submitted@[n as int], n as int));
        assert(ops.take(n + 1) =~= ops.take(n as int).push(ops[n as int]));
        n += 1;
    }
    assert(ops.take(n as int) =~= ops);
    Some(histories)
}

/// Settlement charges a group exactly what the operations its crossings were judged on changed.
pub(crate) fn settled_change(submitted: &Vec<Submitted>, count: usize, group: usize, Ghost(exposure): Ghost<int>) {
    let Some(histories) = plan_operations(submitted, count) else { return };
    let ghost ops = operations(submitted@);
    let Some(delta) = histories.settled(group) else { return };
    assert(crate::debits::sized(ops, group as int));
    proof { crate::debits::crossing_is_overrun(ops, group as int, exposure); }
    assert(exposure + delta == crate::debits::level(ops, group as int, exposure, ops.len() as int));
}

/// Whether some operation's own writes take the group past its maximum under a refusing disposition.
pub(crate) open spec fn overrun(ops: Seq<crate::debits::Op<usize>>, group: int, exposure: int) -> bool {
    exists|n: int| 0 <= n < ops.len() && #[trigger] crate::debits::overruns(ops, group, exposure, n)
}

/// The fit condition's receipt, from the submitted writes: a requested group is named exactly when some operation's writes overrun it.
/// `groups` are the plan's keys and `exposures` their openings, which `first_crossing` derives from the stored rows.
pub(crate) fn denied_writes<T: Clone, K: Ord>(
    submitted: &Vec<Submitted>, groups: &Vec<K>, exposures: &Vec<i128>, items: &[T], keys: Vec<K>,
)
    requires
        vstd::laws_cmp::obeys_cmp::<K>(),
        keys@.len() == items@.len(), exposures@.len() == groups@.len(),
{
    let ghost all = keys@;
    let ghost ops = operations(submitted@);
    let Some(index) = crate::fit::index(keys) else { return };
    let Some(histories) = plan_operations(submitted, groups.len()) else { return };
    let mut crossed: Vec<&K> = Vec::new();
    let ghost mut from: Seq<int> = Seq::empty();
    let mut g = 0;
    while g < groups.len()
        invariant
            g <= groups.len(), ops == operations(submitted@), exposures@.len() == groups@.len(), histories.count() == groups@.len(), histories.follows(ops),
            forall|group: int| #[trigger] crate::debits::sized(ops, group),
            forall|n: int| 0 <= n < submitted@.len() ==> crate::debits::declared(#[trigger] ops[n].edits),
            from.len() == crossed@.len(),
            forall|j: int| 0 <= j < from.len() ==> 0 <= #[trigger] from[j] < g && *crossed@[j] == groups@[from[j]]
                && overrun(ops, from[j], exposures@[from[j]] as int),
            forall|group: int| 0 <= group < g && #[trigger] overrun(ops, group, exposures@[group] as int) ==> from.contains(group),
        decreases groups.len() - g,
    {
        let exposure = exposures[g];
        let Some(found) = histories.first(g, exposure) else { return };
        proof {
            assert(crate::debits::sized(ops, g as int));
            crate::debits::crossing_is_overrun(ops, g as int, exposure as int);
        }
        let ghost before = from;
        if let Some(found) = found {
            proof {
                let steps = crate::debits::history(ops, g as int);
                let i = choose|i: int| #[trigger] crate::prefix::first_at(steps, exposure as int, i) && *found.at == steps[i].at;
                let n = choose|n: int| #[trigger] crate::debits::first_overrun(ops, g as int, exposure as int, n) && steps[i] == ops[n].step(g as int);
                assert(crate::debits::overruns(ops, g as int, exposure as int, n));
                // The reported site is the first operation whose writes overrun the group.
                assert(submitted@.len() == submitted.len() && ops[n] == operation(submitted@[n], n));
                assert(*found.at == n);
                // Its one declaration of the bound is the maximum it exceeds.
                assert forall|i: int| 0 <= i < ops[n].edits.len() && (crate::debits::names(#[trigger] ops[n].edits[i].before, g as int)
                    || crate::debits::names(ops[n].edits[i].after, g as int)) implies
                    crate::debits::level(ops, g as int, exposure as int, n + 1) > ops[n].edits[i].max by {
                    assert(crate::debits::declared(ops[n].edits));
                    assert(crate::debits::limit(ops[n].edits, g as int) == Some(ops[n].edits[i].max));
                }
            }
            crossed.push(&groups[g]);
            proof { from = from.push(g as int); }
        } else {
            assert(!overrun(ops, g as int, exposure as int));
        }
        proof {
            assert forall|group: int| 0 <= group < g + 1 && #[trigger] overrun(ops, group, exposures@[group] as int) implies from.contains(group) by {
                if group < g {
                    let j = choose|j: int| 0 <= j < before.len() && before[j] == group;
                    assert(from[j] == group);
                } else { assert(from[before.len() as int] == g); }
            }
        }
        g += 1;
    }
    assert forall|q: int| 0 <= q < all.len() implies #[trigger] crate::fit::crossed_at(all, crossed@, q)
        == exists|group: int| 0 <= group < groups@.len() && rtdb_value::comparison::same(#[trigger] groups@[group], all[q])
            && overrun(ops, group, exposures@[group] as int) by {
        if crate::fit::crossed_at(all, crossed@, q) {
            let j = choose|j: int| 0 <= j < crossed@.len() && rtdb_value::comparison::same(*#[trigger] crossed@[j], all[q]);
            assert(rtdb_value::comparison::same(groups@[from[j]], all[q]));
        }
        if exists|group: int| 0 <= group < groups@.len() && rtdb_value::comparison::same(#[trigger] groups@[group], all[q])
            && overrun(ops, group, exposures@[group] as int) {
            let group = choose|group: int| 0 <= group < groups@.len() && rtdb_value::comparison::same(#[trigger] groups@[group], all[q])
                && overrun(ops, group, exposures@[group] as int);
            assert(from.contains(group));
            let j = choose|j: int| 0 <= j < from.len() && from[j] == group;
            assert(rtdb_value::comparison::same(*crossed@[j], all[q]));
        }
    }
    let Some(selected) = crate::fit::denied(items, &index, crossed.as_slice()) else { return };
    // The receipt is the requested groups the writes overrun, in request order.
    assert(exists|at: Seq<int>| #[trigger] crate::fit::occurrences(items@, selected@, at, crate::fit::copied())
        && forall|q: int| 0 <= q < items@.len() ==> #[trigger] at.contains(q) == exists|group: int| 0 <= group < groups@.len()
            && rtdb_value::comparison::same(#[trigger] groups@[group], all[q]) && overrun(ops, group, exposures@[group] as int)) by {
        let at = choose|at: Seq<int>| #[trigger] crate::fit::occurrences(items@, selected@, at, crate::fit::copied())
            && forall|q: int| 0 <= q < items@.len() ==> #[trigger] at.contains(q) == crate::fit::crossed_at(all, crossed@, q);
        assert forall|q: int| 0 <= q < items@.len() implies #[trigger] at.contains(q) == exists|group: int| 0 <= group < groups@.len()
            && rtdb_value::comparison::same(#[trigger] groups@[group], all[q]) && overrun(ops, group, exposures@[group] as int) by {
            assert(at.contains(q) == crate::fit::crossed_at(all, crossed@, q));
        }
    }
}

/// Typed equality of two values a total can group by. All NaNs are one value.
spec fn same_value(left: crate::model::Value, right: crate::model::Value, repr: spec_fn(crate::model::F64) -> u64) -> bool {
    use crate::model::Value;
    match (left, right) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::Int64(a), Value::Int64(b)) | (Value::Timestamp(a), Value::Timestamp(b)) => a == b,
        (Value::Float64(a), Value::Float64(b)) => crate::float_bits::equal(repr(a), repr(b)),
        (Value::Utf8(a), Value::Utf8(b)) => a@ == b@,
        (Value::Binary(a), Value::Binary(b)) | (Value::Id(a), Value::Id(b)) => a@ == b@,
        _ => false,
    }
}

/// Two scope tuples have one key exactly when their typed values are equal, for any lengths and types a total groups by.
/// `bits` is `f64::to_bits` in production.
pub(crate) fn scope_key<B: Fn(&crate::model::F64) -> u64>(
    left: &[crate::model::Value], right: &[crate::model::Value], bits: &B, Ghost(repr): Ghost<spec_fn(crate::model::F64) -> u64>,
)
    requires
        forall|value: &crate::model::F64| #[trigger] bits.requires((value,)),
        crate::scope::represents(*bits, repr),
{
    let a = crate::scope::bytes(left, bits);
    let b = crate::scope::bytes(right, bits);
    assert(a is Some == crate::scope::groupable(left@, repr));
    let (Some(a), Some(b)) = (a, b) else { return };
    proof {
        let (x, y) = (crate::scope::meanings(left@, repr), crate::scope::meanings(right@, repr));
        crate::scope::scope_injects(x, y);
        assert forall|i: int| 0 <= i < left@.len() && i < right@.len() implies
            (x[i] == y[i]) == #[trigger] same_value(left@[i], right@[i], repr) by {
            assert(crate::scope::meaning(left@[i], repr) is Some && crate::scope::meaning(right@[i], repr) is Some);
            match (left@[i], right@[i]) {
                (crate::model::Value::Float64(p), crate::model::Value::Float64(q)) => { crate::float_bits::classes(repr(p), repr(q)); }
                (crate::model::Value::Utf8(p), crate::model::Value::Utf8(q)) => {
                    vstd::utf8::encode_utf8_decode_utf8(p@);
                    vstd::utf8::encode_utf8_decode_utf8(q@);
                }
                _ => {}
            }
        }
        if left@.len() == right@.len() && (forall|i: int| 0 <= i < left@.len() ==> #[trigger] same_value(left@[i], right@[i], repr)) {
            assert forall|i: int| 0 <= i < x.len() implies x[i] == y[i] by { assert(same_value(left@[i], right@[i], repr)); }
            assert(x =~= y);
        }
        if x == y {
            assert forall|i: int| 0 <= i < left@.len() implies #[trigger] same_value(left@[i], right@[i], repr) by { assert(x[i] == y[i]); }
        }
    }
    assert((a@ == b@) == (left@.len() == right@.len()
        && forall|i: int| 0 <= i < left@.len() ==> #[trigger] same_value(left@[i], right@[i], repr)));
}

/// `F64` compares order keys, and the stored scope keeps canonical bits. Both name the same values.
pub fn float_identity(left: u64, right: u64) {
    let (a, b) = (crate::float_bits::key(left), crate::float_bits::key(right));
    let (x, y) = (crate::float_bits::canonical(left), crate::float_bits::canonical(right));
    proof { crate::float_bits::classes(left, right); }
    assert((a == b) == (x == y));
    assert((a == b) == crate::float_bits::equal(left, right));
}

/// A stored row of a `Period` table: its quantity from `from` until `to`. Expiry is no end: the row is stored until removed.
pub ghost struct Slice {
    pub from: int,
    pub to: Option<int>,
    pub quantity: int,
}

pub open spec fn holds(slice: Slice, t: int) -> bool { slice.from <= t && (slice.to is None || t < slice.to->0) }

/// `S(t)`: the quantity of the stored rows that hold at `t`.
pub open spec fn stored(slices: Seq<Slice>, t: int) -> int
    decreases slices.len()
{
    if slices.len() == 0 { 0 } else {
        stored(slices.drop_last(), t) + if holds(slices.last(), t) { slices.last().quantity } else { 0 }
    }
}

/// The changes one slice makes: up at its start, down at its end, and never down if it has none.
pub open spec fn slice_steps(slice: Slice) -> Seq<(int, int)> {
    match slice.to {
        Some(to) => seq![(slice.from, slice.quantity), (to, -slice.quantity)],
        None => seq![(slice.from, slice.quantity)],
    }
}

pub open spec fn steps_of(slices: Seq<Slice>) -> Seq<(int, int)>
    decreases slices.len()
{
    if slices.len() == 0 { Seq::empty() } else { steps_of(slices.drop_last()) + slice_steps(slices.last()) }
}

/// What the timeline of `steps` stands at.
pub open spec fn stands(steps: Seq<(int, int)>, t: int) -> int
    decreases steps.len()
{
    if steps.len() == 0 { 0 } else { stands(steps.drop_last(), t) + if steps.last().0 <= t { steps.last().1 } else { 0 } }
}

/// The net change the timeline holds at `t`: it lists `t` exactly when this is not zero.
pub open spec fn change_at(steps: Seq<(int, int)>, t: int) -> int
    decreases steps.len()
{
    if steps.len() == 0 { 0 } else { change_at(steps.drop_last(), t) + if steps.last().0 == t { steps.last().1 } else { 0 } }
}

proof fn stands_joined(left: Seq<(int, int)>, right: Seq<(int, int)>, t: int)
    ensures stands(left + right, t) == stands(left, t) + stands(right, t),
    decreases right.len(),
{
    if right.len() == 0 {
        assert(left + right =~= left);
    } else {
        assert((left + right).drop_last() =~= left + right.drop_last());
        assert((left + right).last() == right.last());
        stands_joined(left, right.drop_last(), t);
    }
}

/// The timeline stands at every instant where the stored rows' quantity does.
pub proof fn timeline_is_stored(slices: Seq<Slice>, t: int)
    requires forall|i: int| 0 <= i < slices.len() && (#[trigger] slices[i]).to is Some ==> slices[i].from < slices[i].to->0,
    ensures stands(steps_of(slices), t) == stored(slices, t),
    decreases slices.len(),
{
    if slices.len() > 0 {
        let (earlier, last) = (slices.drop_last(), slices.last());
        assert forall|i: int| 0 <= i < earlier.len() && (#[trigger] earlier[i]).to is Some implies earlier[i].from < earlier[i].to->0 by {
            assert(earlier[i] == slices[i]);
        }
        timeline_is_stored(earlier, t);
        stands_joined(steps_of(earlier), slice_steps(last), t);
        assert(last == slices[slices.len() - 1]);
        let own = slice_steps(last);
        assert(own.drop_last().drop_last() =~= Seq::<(int, int)>::empty() || own.drop_last() =~= Seq::<(int, int)>::empty());
        reveal_with_fuel(stands, 3);
        match last.to {
            Some(to) => { assert(own.drop_last() =~= seq![(last.from, last.quantity)]); }
            None => {}
        }
    }
}

proof fn change_is_difference(steps: Seq<(int, int)>, t: int)
    ensures change_at(steps, t) == stands(steps, t) - stands(steps, t - 1),
    decreases steps.len(),
{
    if steps.len() > 0 { change_is_difference(steps.drop_last(), t); }
}

/// Histories that leave the same quantity at every instant leave the same change points. The tree's nodes are a function of its
/// change points, so its shape depends on the stored rows' quantity alone.
pub proof fn one_timeline(left: Seq<(int, int)>, right: Seq<(int, int)>)
    requires forall|t: int| #[trigger] stands(left, t) == stands(right, t),
    ensures forall|t: int| #[trigger] change_at(left, t) == change_at(right, t),
{
    assert forall|t: int| #[trigger] change_at(left, t) == change_at(right, t) by {
        change_is_difference(left, t);
        change_is_difference(right, t);
        assert(stands(left, t) == stands(right, t) && stands(left, t - 1) == stands(right, t - 1));
    }
}

/// `GroupPlan::timeline` on one range where a write raises the quantity by `rise`: it stands at `before` when the range starts and
/// moves by `inside` within it. The write is refused exactly when at some instant of the range it would pass the maximum.
#[verifier::spinoff_prover]
pub fn timeline_refusal(before: i128, inside: Vec<i128>, rise: i128, max: u64) {
    let ghost changes = inside@.map_values(|change: i128| change as int);
    let mut level = before;
    proof { assert(crate::span::net(changes.take(0)) == 0); }
    if inside.len() > 0 {
        let mut span = crate::span::Span::one(inside[0]);
        let mut i: usize = 1;
        proof { assert(changes.take(1) =~= seq![inside@[0] as int]); }
        while i < inside.len()
            invariant
                1 <= i <= inside.len(), changes == inside@.map_values(|change: i128| change as int),
                span.of(changes.take(i as int)),
            decreases inside.len() - i,
        {
            let one = crate::span::Span::one(inside[i]);
            let Some(joined) = span.then(one) else { return };
            proof {
                let next = seq![inside@[i as int] as int];
                assert(one.of(next));
                assert(changes.take(i as int) + next =~= changes.take(i + 1));
            }
            span = joined;
            i += 1;
        }
        proof {
            assert(changes.take(inside.len() as int) =~= changes);
            crate::span::highest(changes);
        }
        let Some(peak) = before.checked_add(span.high) else { return };
        if peak > level { level = peak; }
    }
    assert(forall|n: int| 0 <= n <= changes.len() ==> before + crate::span::net(#[trigger] changes.take(n)) <= level) by {
        assert forall|n: int| 0 <= n <= changes.len() implies before + crate::span::net(#[trigger] changes.take(n)) <= level by {
            if n == 0 { assert(crate::span::net(changes.take(0)) == 0); }
        }
    }
    assert(exists|n: int| 0 <= n <= changes.len() && before + crate::span::net(#[trigger] changes.take(n)) == level) by {
        if level == before {
            assert(before + crate::span::net(changes.take(0)) == level);
        } else {
            let n = choose|n: int| 0 < n <= changes.len() && crate::span::net(#[trigger] changes.take(n)) == crate::span::high(changes);
            assert(before + crate::span::net(changes.take(n)) == level);
        }
    }
    let Some(refused) = crate::span::passes(level, rise, max) else { return };
    assert(refused is Some == exists|n: int| 0 <= n <= changes.len()
        && before + crate::span::net(#[trigger] changes.take(n)) + rise > max) by {
        if refused is Some {
            let n = choose|n: int| 0 <= n <= changes.len() && before + crate::span::net(#[trigger] changes.take(n)) == level;
            assert(before + crate::span::net(changes.take(n)) + rise > max);
        }
    }
}

}
