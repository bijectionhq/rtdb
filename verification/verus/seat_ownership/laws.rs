// `seat_ownership`: laws of the decisions that install, keep and replace a database's writer seat
// (`rust/crates/cell/src/lifecycle/tenure.rs`) and of the absence that nominates a takeover
// (`rust/crates/cell-membership/src/membership/absence_step.rs`). `RTDB.System.Multi.SeatOwnership` composes the same
// decisions with the register's tenures.
use crate::absence::{Advertised, ExactNegative, covers, exact_negative};
use crate::tenure::{Permit, SealOver, SealedTenure, Tenure, authorizes, floor, succeeds};
use crate::succession::{Landing, MoveStep, Stage, adoption, end_route, loss_route, move_step, stand};
use vstd::prelude::*;

verus! {

// The epoch an installed wake serves at is its own seal's version, above every retired epoch.
pub fn an_installed_wake_serves_above_every_retired_epoch(
    retired: u64, sealed: u64, pinned: bool, opened: u64, observed: u64, serves: bool,
)
    requires retired < u64::MAX,
{
    let lowest = floor(retired);
    if let Some(selected) = SealedTenure::select(sealed, lowest, pinned) {
        if let Some(tenure) = selected.confirm(opened, observed, serves) {
            assert(tenure.at() == sealed && opened == sealed && retired < tenure.at());
            assert(observed == sealed && serves);
        }
    }
}

pub fn a_resume_is_installed_only_at_its_selected_epoch(
    selected_epoch: u64, sealed: u64, opened: u64, observed: u64, serves: bool,
) {
    if let Some(selected) = SealedTenure::select(sealed, selected_epoch, true) {
        if let Some(tenure) = selected.confirm(opened, observed, serves) {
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
pub fn a_moved_revision_or_a_replaced_writer_is_never_installed(selected: SealedTenure, opened: u64, later: u64, serves: bool)
    requires selected.at() < later,
{
    let moved = selected.confirm(opened, later, serves);
    assert(moved is None);
    let replaced = selected.confirm(opened, opened, false);
    assert(replaced is None);
}

pub fn a_scoped_roll_keeps_its_epoch(held: Tenure, opened: u64, serves: bool) {
    if let Some(next) = held.reseated(opened, true, serves) {
        assert(next.at() == held.at());
        assert(serves);
    }
}

pub fn a_replaced_writer_never_reseats(held: Tenure, opened: u64, recorded: bool) {
    let next = held.reseated(opened, recorded, false);
    assert(next is None);
}

// A controlled park decided for one tenure never ends a later one.
pub fn a_later_tenure_refuses_an_earlier_park(decided: u64, current: u64, same: bool)
    requires decided < current,
{
    let allowed = authorizes(decided, current, same);
    assert(!allowed);
}

pub fn a_same_epoch_roll_never_activates_a_prewarmed_target(predecessor: u64, names: bool) {
    let activates = succeeds(predecessor, predecessor, names);
    assert(!activates);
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

pub fn a_loss_ends_no_parked_or_ended_head(stage: Stage, covered: bool, onward: bool, declared: bool)
    requires !(stage is Hot),
{
    let route = loss_route(stage, covered, onward, declared);
    assert(!(route is Declare));
}

// Once a destination's seal is the head's last, the source never finds the move still fenced and takes the database back.
pub fn an_adopted_move_is_never_fenced_again(destination: bool, version: u64, last_seal: u64, cut: u64)
    requires cut < last_seal, last_seal <= version,
{
    let at_source = move_step(true, destination, version, last_seal, cut);
    assert(at_source != Some(MoveStep::Fenced));
}

// The source is told that a move did not land only if this node's own seal was not applied.
pub fn an_applied_adoption_is_never_answered_as_lost(landing: Landing) {
    let settled = adoption(landing, true);
    assert(!(settled is Lost));
}

}
