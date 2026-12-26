// `seat_ownership`: laws of the decisions that install, keep and replace a database's writer seat
// (`rust/crates/cell/src/lifecycle/tenure.rs`) and of the absence that nominates a takeover
// (`rust/crates/cell-membership/src/membership/absence_step.rs`), and of the register's rule over a quarantined head and of
// which seat a head names (`rust/crates/log/src/scoped_head/ownership.rs`). `RTDB.System.Multi.SeatOwnership` composes the same
// decisions with the register's tenures.
use crate::absence::{Advertised, ExactNegative, covers, exact_negative};
use crate::control::{ControlKind, WriteFence, selects_transfer, write_fence};
use crate::choice::{Decision as OrderDecision, Holds, Scope, Source, Statement, source};
use crate::ownership::{install_order, order_matches};
use crate::ownership::{HeldTenure, HotHead, Leave, Named, SeatName, held_back, leave, names_its_order, sealed_epoch, unsealed};
use crate::tenure::{Basis, Decision, Permit, SealOver, SealedTenure, Serving, Tenure, authorizes, begins_after, floor};
use crate::succession::{KeyAct, KeyQuestion, Landing, LossCall, LossRecord, LostHead, MoveRefusal, MoveStep, Stage, adoption, end_route, ends_unplaced, key_act, loss_call, loss_can_land, loss_route, loss_waits_fit, move_refusal, move_step, stand};
use vstd::prelude::*;

verus! {

pub fn a_quarantined_release_keeps_its_own_restore_and_scope(
    statement: [u8; 32], restore: Option<[u8; 32]>, evidence_digest: [u8; 32],
) {
    let order = Statement { decision: OrderDecision::Released { statement }, restore };
    let named = source(Holds::Ordered(order), Scope::Quarantined { evidence_digest });
    assert(named == (Source::Release { statement, restore, quarantine: Some(evidence_digest) }));
}

// The epoch an installed wake serves at is its own seal's version, above every retired epoch.
pub fn an_installed_wake_serves_above_every_retired_epoch(
    retired: u64, sealed: u64, pinned: bool, opened: u64, observed: u64, serving: Option<Serving>,
)
    requires retired < u64::MAX,
{
    let lowest = floor(retired);
    if let Some(selected) = SealedTenure::select(sealed, lowest, pinned) {
        if let Some(tenure) = selected.confirm(opened, observed, serving) {
            assert(tenure.at() == sealed && opened == sealed && retired < tenure.at());
            assert(observed == sealed && serving is Some && serving->Some_0.at() == sealed);
        }
    }
}

pub fn a_resume_requires_its_annex_twice(
    cold: bool, same_pool: bool, plain: bool, selected: bool, same_database: bool, same_annex: bool, set: bool,
) {
    let prepared = crate::ownership::prepares_resume(cold, same_pool, plain, selected);
    let installed = crate::ownership::wakes(same_database, same_annex, plain, set);
    assert((prepared && installed) <==> (cold && same_pool && plain && selected && same_database && same_annex && set));
}

pub fn a_resume_is_installed_only_at_its_selected_epoch(
    selected_epoch: u64, sealed: u64, opened: u64, observed: u64, serving: Option<Serving>,
) {
    if let Some(selected) = SealedTenure::select(sealed, selected_epoch, true) {
        if let Some(tenure) = selected.confirm(opened, observed, serving) {
            assert(tenure.at() == selected_epoch);
        }
    }
}

// No seat seals over another node's writer on evidence for another version or writer, or on none.
pub fn another_nodes_writer_needs_evidence_at_the_sealed_version(me: [u8; 32], version: u64, hot: [u8; 32], permit: Permit)
    requires
        hot@ != me@,
        match permit {
            Permit::Own => true,
            Permit::Absent { version: at, writer } | Permit::Handed { version: at, writer } => at != version || writer@ != hot@,
            Permit::Unborn { version: at } => at != version,
        },
{
    let over = SealOver::admit(&me, version, Some(hot), permit);
    assert(over is None);
}

// A handoff seal is pinned to the version its predecessor was fenced at.
pub fn a_handoff_seals_exactly_its_own_version(me: [u8; 32], version: u64, hot: Option<[u8; 32]>, at: u64, writer: [u8; 32]) {
    if let Some(over) = SealOver::admit(&me, version, hot, Permit::Handed { version: at, writer }) {
        assert(over.at() == at && over.is_pinned());
        assert(hot is Some && hot->Some_0@ == writer@);
    }
}

// Any annex edit after the seal moves the revision, so a quarantine recorded while the writer opened refuses it.
pub fn a_moved_revision_or_a_replaced_writer_is_never_installed(selected: SealedTenure, opened: u64, later: u64, serving: Option<Serving>)
    requires selected.at() < later,
{
    let moved = selected.confirm(opened, later, serving);
    assert(moved is None);
    let replaced = selected.confirm(opened, opened, None);
    assert(replaced is None);
}

pub fn a_scoped_roll_keeps_its_epoch(held: Tenure, opened: u64, serving: Option<Serving>) {
    if let Some(next) = held.reseated(opened, true, serving) {
        assert(next.at() == held.at());
        assert(serving is Some && serving->Some_0.at() == held.at());
    }
}

pub fn a_replaced_writer_never_reseats(held: Tenure, opened: u64, recorded: bool) {
    let next = held.reseated(opened, recorded, None);
    assert(next is None);
}

// A controlled park decided for one tenure never ends a later one.
pub fn a_later_tenure_refuses_an_earlier_park(decided: Decision, current: Decision)
    requires decided.epoch < current.epoch,
{
    let allowed = authorizes(decided, current);
    assert(!allowed);
}

// Nor does it run over a Standing that nobody judged for it.
pub fn a_changed_standing_refuses_the_park(epoch: u64, read: [u8; 32], now: [u8; 32])
    requires read@ != now@,
{
    let allowed = authorizes(Decision { epoch, basis: Basis::Standing(read) }, Decision { epoch, basis: Basis::Standing(now) });
    assert(!allowed);
}

pub fn a_same_epoch_roll_never_activates_a_prewarmed_target(named: Named) {
    let predecessor = named.epoch();
    let activates = begins_after(predecessor, Some(named));
    assert(!activates);
}

// Evidence that a head names one epoch never serves a writer that occupies the seat at another.
pub fn evidence_of_another_epoch_serves_nobody(occupied: u64, named: Named)
    requires occupied != named.at(),
{
    let serving = Serving::read(Some(occupied), Some(named));
    assert(serving is None);
}

pub fn a_controlled_seal_consumes_only_a_selected_transfer(
    selected: Option<(ControlKind, u64)>, ending: bool, recovers: bool,
) {
    let fence = write_fence(selected);
    assert(fence matches WriteFence::Move(id) ==> selected == Some((ControlKind::Move, id)));
    let selects = selects_transfer(fence);
    let verdict = leave(true, selects, ending, recovers);
    assert(verdict is Consumes <==> (selected matches Some((kind, _)) && (kind is Move || kind is Resume)));
    assert(verdict is Refused <==> !(verdict is Consumes));
}

// Compose the control-slot decision with the conditional read and the register's final mark check.
pub fn a_seal_checks_its_control_before_resolving_a_mark(
    controlled: bool, selects: bool, ending: bool, recovers: bool, marked: bool,
) {
    let refused = match leave(controlled, selects, ending, recovers) {
        Leave::Refused => true,
        Leave::Consumes => false,
        Leave::Resolves => held_back(false, ending, recovers),
        Leave::Asks => held_back(marked, ending, recovers),
    };
    assert(refused == if controlled { !selects } else { marked && !ending && !recovers });
}

// Whatever head stands under the mark, only a Drop's End or the seal that recovers the held batch passes it.
pub fn a_quarantined_head_admits_only_its_resolution(ending: bool, recovers: bool) {
    let waits = held_back(true, ending, recovers);
    assert(waits || ending || recovers);
}

// Whoever acts on what a drop order stood on learns the order from the End alone, so it may show no other one and may not omit it.
pub fn an_end_names_exactly_the_order_that_made_it(stated: Option<u64>, shown: Option<u64>)
    requires stated != shown,
{
    let same = match (stated, shown) {
        (Some(stated), Some(shown)) => stated == shown,
        (None, None) => true,
        _ => false,
    };
    let written = names_its_order(false, stated.is_some(), shown.is_some(), same);
    assert(!written);
}

pub fn the_terminal_cas_uses_the_reader_order(
    ended: bool, stated: Option<[u8; 32]>, shown: Option<[u8; 32]>,
) {
    let written = install_order(ended, stated, shown);
    let read = order_matches(stated, shown);
    assert(written == (!ended && read));
    assert(written ==> (stated is Some) == (shown is Some));
    assert(written ==> match (stated, shown) {
        (Some(left), Some(right)) => left@ == right@,
        (None, None) => true,
        _ => false,
    });
}

pub fn a_second_order_never_changes_what_an_end_names(stated: bool, shown: bool, same: bool) {
    let written = names_its_order(true, stated, shown, same);
    assert(!written);
}

// An annex edit, birth evidence or the start of a restore leaves the public epoch, seal and head as they were.
pub(crate) fn a_tenure_changes_only_by_a_judged_seal_or_a_restores_end(before: (u64, u64), next: (u64, u64), same_head: bool, private: bool)
    requires before != next || !same_head,
{
    let allowed = unsealed(before, next, same_head, false, private);
    assert(!allowed);
}

// The version that a seal writes is above every epoch recorded before it. So a seal that is no roll of the serving writer
// ends that writer's tenure, and a roll over another head records nothing.
pub(crate) fn a_seal_keeps_the_epoch_only_for_a_roll_of_the_serving_writer(rolls: Option<bool>, held: u64, written: u64)
    requires held < written,
{
    let recorded = sealed_epoch(rolls, held, written);
    assert(recorded == Some(held) <==> rolls == Some(true));
    assert(recorded is Some ==> recorded->Some_0 == held || recorded == Some(written));
}

// A register that records epochs names a seat only at the epoch the seat holds, so a writer that comes back to its node
// at a later epoch is not the one that was replaced.
pub(crate) fn a_later_epoch_names_no_earlier_tenure(recorded: u64, held: HeldTenure, hot: Option<HotHead>, seat: SeatName)
    requires held.scoped, held.epoch != recorded,
{
    let named = Named::read(true, recorded, held, hot, seat);
    assert(named is None);
}

// Without epochs too, a seat is named only on a segment it opened.
pub(crate) fn a_segment_the_seat_never_opened_names_it_nowhere(
    recorded: u64, held: HeldTenure, hot: Option<HotHead>, writer: [u8; 32], node: u128, database: bool,
) {
    let named = Named::read(true, recorded, held, hot, SeatName::Tenure { writer, node, database, opened: false });
    assert(named is None);
}

pub fn a_lease_live_at_the_read_start_nominates_no_fence(expires_at_millis: i64, read_start: i64)
    requires read_start < expires_at_millis,
{
    let settled = exact_negative(Advertised::Named { same_writer: true, expires_at_millis }, read_start);
    assert(settled is None);
}

pub fn an_expired_lease_is_named_expired(expires_at_millis: i64, read_start: i64)
    requires expires_at_millis <= read_start,
{
    let settled = exact_negative(Advertised::Named { same_writer: true, expires_at_millis }, read_start);
    assert(settled == Some(ExactNegative::Expired));
}

pub fn an_absence_covers_no_other_revision_or_writer(subject: u64, version: u64, same_writer: bool)
    requires subject != version || !same_writer,
{
    let covered = covers(subject, version, same_writer);
    assert(!covered);
}

// A writer that another node or pool may own is never treated as this node's.
pub fn an_act_runs_here_only_on_its_own_hot_head(in_pool: bool, stage: Stage, mine: bool)
    requires !in_pool || !(stage is Hot) || !mine,
{
    let left = stand(in_pool, stage, mine);
    assert(!(left is Here));
}

// A serving writer always parks before its database ends.
pub fn a_serving_head_is_never_ended_directly() {
    let route = end_route(Stage::Hot, false, false);
    assert(route is Refused);
}

pub fn an_ended_head_never_ends_again(quarantined: bool, last: bool) {
    let route = end_route(Stage::End, quarantined, last);
    assert(route is Refused);
}

// Every quarantined head that has not ended has a route to its End.
pub fn a_quarantined_head_can_be_dropped(stage: Stage, last: bool)
    requires !(stage is End),
{
    let route = end_route(stage, true, last);
    assert(!(route is Refused));
}

// A fork that a name or a directory entry reaches waits for its operator, and one without a mark waits for its attach.
pub fn a_reachable_or_unmarked_fork_never_ends_by_itself(quarantined: bool, placed_elsewhere: bool, routed: bool)
    requires routed || !quarantined,
{
    let ends = ends_unplaced(quarantined, placed_elsewhere, routed);
    assert(!ends);
}

pub fn a_loss_ends_no_parked_or_ended_head(stage: Stage, covered: bool, onward: bool, declared: bool)
    requires !(stage is Hot),
{
    let route = loss_route(stage, covered, onward, declared);
    assert(!(route is Declare));
}

// Whoever holds a recorded plan sends exactly that plan, and acts only while the head is at the recorded version.
pub fn a_loss_acts_only_with_its_recorded_plan(successor: u128, version: u64, found: u64)
    requires found != version,
{
    let planned = LossRecord::Planned { successor, version };
    let sent = loss_call(planned, LostHead::Unread);
    assert(sent == LossCall::Dispatch { successor, version });
    let later = loss_call(planned, LostHead::Open { version: found });
    assert(later is Superseded);
}

// An End that names another successor, or another order, is no answer to this call.
pub fn another_loss_never_answers_the_call(successor: u128, version: u64, named: u128, same_order: bool)
    requires named != successor || !same_order,
{
    let judged = loss_call(LossRecord::Planned { successor, version }, LostHead::Lost { successor: named, same_order });
    assert(!(judged is Answer));
}

// A successor may not end while the hot head is at the version its loss seal replaces, or while nobody recorded that version.
pub fn a_loss_that_can_land_keeps_its_successor(version: u64) {
    let recorded = loss_can_land(Stage::Hot, version, Some(version));
    assert(recorded);
    let unrecorded = loss_can_land(Stage::Hot, version, None);
    assert(unrecorded);
}

// This node's wait and Logkeeper's follow each other inside one call, and half of the call is left for the work.
pub fn both_loss_waits_leave_half_the_call(first: u64, second: u64, wait: u64, call: u64)
    requires first <= wait, second <= wait,
{
    if loss_waits_fit(wait, call) {
        assert(2 * (first + second) <= call);
    }
}

pub fn a_long_quiet_window_cannot_wrap(quiet: u64, wait: u128, call: u128) {
    if crate::succession::has_quiet_interval(quiet) && crate::succession::loss_budget_fits(wait, call) {
        assert(quiet > 0);
        assert(2 * (wait + wait) <= call);
        assert(wait <= u64::MAX / 4);
    }
}

// A node whose own key works, or failed only now, keeps its database, whatever another node proved.
pub fn a_working_key_keeps_the_database(unread: u64, question: KeyQuestion, wait: u64, good: u64)
    requires unread < wait,
{
    let works = key_act(None, question, wait, good);
    assert(works is Keep);
    let short = key_act(Some(unread), question, wait, good);
    assert(short is Keep);
}

// Without a fresh proof nothing moves, however long the outage lasts. So an outage of the key service for every node moves
// no database.
pub fn no_database_moves_without_a_fresh_proof(unread: Option<u64>, since: Option<u64>, proved: bool, age: u64, wait: u64, good: u64)
    requires !proved || good < age,
{
    let asked = key_act(unread, KeyQuestion::Answered { proved, age_us: age }, wait, good);
    assert(!(asked is Move));
    let idle = key_act(unread, KeyQuestion::Idle { since_us: since }, wait, good);
    assert(!(idle is Move));
}

// Two questions of one writer begin at least a whole wait apart.
pub fn a_second_question_waits_a_whole_period(unread: Option<u64>, since: u64, wait: u64, good: u64)
    requires since < wait,
{
    let act = key_act(unread, KeyQuestion::Idle { since_us: Some(since) }, wait, good);
    assert(act is Keep);
}

// Initial and repeat questions include their deadlines, as does a proof at the end of its budget.
pub fn a_due_question_and_fresh_proof_move(first: u64, second: u64, since: u64, age: u64, wait: u64, good: u64)
    requires wait <= first, first <= second, wait <= since, age <= good,
{
    let initial = key_act(Some(first), KeyQuestion::Idle { since_us: None }, wait, good);
    assert(initial is Ask);
    let repeat = key_act(Some(first), KeyQuestion::Idle { since_us: Some(since) }, wait, good);
    assert(repeat is Ask);
    let answer = key_act(Some(second), KeyQuestion::Answered { proved: true, age_us: age }, wait, good);
    assert(answer is Move);
}

// Once a destination's seal is the head's last, the source never finds the move still fenced and takes the database back.
pub fn an_adopted_move_is_never_fenced_again(destination: bool, version: u64, last_seal: u64, cut: u64)
    requires cut < last_seal, last_seal <= version,
{
    let at_source = move_step(true, destination, version, last_seal, cut);
    assert(at_source != Some(MoveStep::Fenced));
}

// An operator can clear a quarantine. So a quarantine alone never lets a desk release the route: the head names the move first.
pub fn a_quarantine_alone_never_refuses_a_move(quarantined: bool) {
    let read = move_refusal(false, false, quarantined, None);
    assert(!(read is Refused));
    assert(quarantined ==> read is Retire);
}

// A refused move stays refused once the quarantine is cleared, and every desk reads the same.
pub fn a_retired_move_stays_refused(ended: bool, quarantined: bool) {
    let read = move_refusal(ended, true, quarantined, None);
    assert(read is Refused);
}

// A destination that took the head keeps it. Whatever else the head says, its source never takes it back.
pub fn an_adopted_head_is_never_taken_back(ended: bool, retired: bool, quarantined: bool) {
    let read = move_refusal(ended, retired, quarantined, Some(MoveStep::Adopted));
    assert(read is Stands);
}

// A fenced head serves nobody. Its source can take it back, and only by a write that marks the move on the head.
pub fn a_fenced_head_is_taken_back_only_by_its_mark(ended: bool, retired: bool, quarantined: bool) {
    let read = move_refusal(ended, retired, quarantined, Some(MoveStep::Fenced));
    assert(read is Retire);
}

// The source is told that a move did not land only if this node's own seal was not applied.
pub fn an_applied_adoption_is_never_answered_as_lost(landing: Landing) {
    let settled = adoption(landing, true);
    assert(!(settled is Lost));
}

}
