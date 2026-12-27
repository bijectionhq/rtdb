//! Decisions of a multiplexed watch session: watch
//! admission and cursors, the feed principal, lane upkeep and capacity, a
//! registration that moves between lanes, and confirmation batches.
#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the session takes a new waiter for a database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: client_watch
pub enum WatchAdmission {
    /// A change past its cut is already known.
    Answer,
    /// The present registration began at or before its cut.
    Join,
    /// Its cut is earlier than the registration's.
    Register,
}

/// What a feed's principal does to the session's one feed principal.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: client_watch
pub enum PrincipalStep {
    Keep,
    /// The first commissioned feed selects every lane's default grant.
    Select,
    Refuse,
}

/// What is due for a lane.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: client_watch
pub enum LaneUpkeep {
    Keep,
    /// It carried nothing for the whole idle time.
    Close,
    /// It is past its flow age.
    Rotate,
}

/// What a lane does once a registration left it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: client_watch
pub enum LaneAfterRelease {
    Carries,
    Idles,
    /// An aged lane whose last registration has moved.
    Drained,
}

/// What becomes of a database registration whose lane ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: client_watch
pub enum LostRegistration {
    Unrelated,
    /// The registration being left ended. Its replacement stands.
    OldGone,
    /// A replacement was lost, and the old lane still carries the subscription.
    KeepOld,
    Unplaced,
}

/// The part a registration has in its subscription.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: client_watch
pub enum RegistrationRole {
    Stale,
    Leaving,
    Current,
}

/// The form of one reply for a database registration.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: client_watch
pub enum ReplyForm {
    Subscribed,
    Unsubscribed,
    Refusal,
    Changed,
    Rescan,
    OtherEvent,
    Unreadable,
}

/// What a reply does to a registration that is being left.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: client_watch
pub enum LeavingStep {
    Stay,
    /// It may carry a cut past the subscription's.
    Progress,
    /// RTDB already ended it.
    Ended,
    /// The session still has to unsubscribe it.
    Abandon,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: client_watch = RTDB.Core.ClientWatch.sessionReclaimable
pub open spec fn session_reclaimable_spec(handles: usize, idle_expired: bool) -> bool {
    handles == 1 && idle_expired
}

// lean-link: client_watch = RTDB.Core.ClientWatch.nextIdentity
pub open spec fn next_identity_spec(last: u64) -> Option<u64> {
    if last == u64::MAX {
        None
    } else {
        Some((last + 1) as u64)
    }
}

// lean-link: client_watch = RTDB.Core.ClientWatch.watchAdmission
pub open spec fn watch_admission_spec(known_change: bool, from: u64, after: u64) -> WatchAdmission {
    if known_change {
        WatchAdmission::Answer
    } else if from <= after {
        WatchAdmission::Join
    } else {
        WatchAdmission::Register
    }
}

// lean-link: client_watch = RTDB.Core.ClientWatch.passesCut
pub open spec fn passes_cut_spec(pos: u64, cut: u64) -> bool {
    pos > cut
}

// lean-link: client_watch = RTDB.Core.ClientWatch.eventIsUsable
pub open spec fn event_is_usable_spec(through: u64, from: u64, resumable: bool) -> bool {
    through >= from && resumable
}

// lean-link: client_watch = RTDB.Core.ClientWatch.principalStep
pub open spec fn principal_step_spec(selected: bool, same: bool) -> PrincipalStep {
    if !selected {
        PrincipalStep::Select
    } else if same {
        PrincipalStep::Keep
    } else {
        PrincipalStep::Refuse
    }
}

// lean-link: client_watch = RTDB.Core.ClientWatch.forgetsPrincipal
pub open spec fn forgets_principal_spec(refused: bool, principal_lane: bool) -> bool {
    refused && principal_lane
}

// lean-link: client_watch = RTDB.Core.ClientWatch.laneAccepts
pub open spec fn lane_accepts_spec(full: bool, retiring: bool) -> bool {
    !full && !retiring
}

// lean-link: client_watch = RTDB.Core.ClientWatch.laneUpkeep
pub open spec fn lane_upkeep_spec(idle: bool, idle_expired: bool, rotation_due: bool) -> LaneUpkeep {
    if idle && idle_expired {
        LaneUpkeep::Close
    } else if !idle && rotation_due {
        LaneUpkeep::Rotate
    } else {
        LaneUpkeep::Keep
    }
}

// lean-link: client_watch = RTDB.Core.ClientWatch.laneAfterRelease
pub open spec fn lane_after_release_spec(empty: bool, retiring: bool) -> LaneAfterRelease {
    if !empty {
        LaneAfterRelease::Carries
    } else if retiring {
        LaneAfterRelease::Drained
    } else {
        LaneAfterRelease::Idles
    }
}

// lean-link: client_watch = RTDB.Core.ClientWatch.registrationMoves
pub open spec fn registration_moves_spec(current: bool, leaving: bool) -> bool {
    current && !leaving
}

// lean-link: client_watch = RTDB.Core.ClientWatch.registrationRole
pub open spec fn registration_role_spec(leaving: bool, current: bool) -> RegistrationRole {
    if leaving {
        RegistrationRole::Leaving
    } else if current {
        RegistrationRole::Current
    } else {
        RegistrationRole::Stale
    }
}

// lean-link: client_watch = RTDB.Core.ClientWatch.lostRegistration
pub open spec fn lost_registration_spec(role: RegistrationRole, has_old: bool) -> LostRegistration {
    match role {
        RegistrationRole::Stale => LostRegistration::Unrelated,
        RegistrationRole::Leaving => LostRegistration::OldGone,
        RegistrationRole::Current => {
            if has_old {
                LostRegistration::KeepOld
            } else {
                LostRegistration::Unplaced
            }
        },
    }
}

// lean-link: client_watch = RTDB.Core.ClientWatch.keepsOld
pub open spec fn keeps_old_spec(failed_is_current: bool, has_old: bool) -> bool {
    failed_is_current && has_old
}

// lean-link: client_watch = RTDB.Core.ClientWatch.movesFromFullLane
pub open spec fn moves_from_full_lane_spec(overflow: bool, shared: bool) -> bool {
    !overflow || shared
}

// lean-link: client_watch = RTDB.Core.ClientWatch.pageEndsRegistration
pub open spec fn page_ends_registration_spec(ended: bool, stopped: bool) -> bool {
    ended || stopped
}

// lean-link: client_watch = RTDB.Core.ClientWatch.leavingStep
pub open spec fn leaving_step_spec(form: ReplyForm) -> LeavingStep {
    match form {
        ReplyForm::Changed => LeavingStep::Progress,
        ReplyForm::Subscribed => LeavingStep::Stay,
        ReplyForm::Refusal | ReplyForm::Unsubscribed | ReplyForm::Rescan => LeavingStep::Ended,
        ReplyForm::OtherEvent | ReplyForm::Unreadable => LeavingStep::Abandon,
    }
}

// lean-link: client_watch = RTDB.Core.ClientWatch.confirmationBatchFull
pub open spec fn confirmation_batch_full_spec(pending: usize, most: usize) -> bool {
    pending >= most
}

// lean-link: client_watch = RTDB.Core.ClientWatch.confirmationsCorrespond
pub open spec fn confirmations_correspond_spec(replies: usize, asked: usize, same_scopes: bool) -> bool {
    replies == asked && same_scopes
}

} // verus!

/// Whether the table can drop a session: it holds the only handle, for the whole idle time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == session_reclaimable_spec(handles, idle_expired),
    handles > 1 ==> !out,
    !idle_expired ==> !out,
))]
pub fn session_reclaimable(handles: usize, idle_expired: bool) -> bool {
    handles == 1 && idle_expired
}

/// The next registration, lane or interest number. A spent count gives none, so no number returns.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == next_identity_spec(last),
    (out is None) <==> last == u64::MAX,
    out matches Some(next) ==> next > last && next == last + 1,
))]
pub fn next_identity(last: u64) -> Option<u64> {
    if last == u64::MAX {
        None
    } else {
        Some(last + 1)
    }
}

/// Take a waiter that has read through `after` beside a registration that began at `from`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == watch_admission_spec(known_change, from, after),
    known_change ==> out == WatchAdmission::Answer,
    out == WatchAdmission::Join <==> (!known_change && from <= after),
    (!known_change && after < from) ==> out == WatchAdmission::Register,
))]
pub fn watch_admission(known_change: bool, from: u64, after: u64) -> WatchAdmission {
    if known_change {
        WatchAdmission::Answer
    } else if from <= after {
        WatchAdmission::Join
    } else {
        WatchAdmission::Register
    }
}

/// Whether a position is news to a reader of `cut`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == passes_cut_spec(pos, cut),
    pos == cut ==> !out,
))]
pub fn passes_cut(pos: u64, cut: u64) -> bool {
    pos > cut
}

/// Whether a change can move the subscription: it does not go back and it carries
/// a resume cursor. Any other one makes the reader scan again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == event_is_usable_spec(through, from, resumable),
    through < from ==> !out,
    !resumable ==> !out,
))]
pub fn event_is_usable(through: u64, from: u64, resumable: bool) -> bool {
    through >= from && resumable
}

/// Judge the principal of a commissioned feed. A session has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == principal_step_spec(selected, same),
    !selected ==> out == PrincipalStep::Select,
    (selected && !same) ==> out == PrincipalStep::Refuse,
))]
pub fn principal_step(selected: bool, same: bool) -> PrincipalStep {
    if !selected {
        PrincipalStep::Select
    } else if same {
        PrincipalStep::Keep
    } else {
        PrincipalStep::Refuse
    }
}

/// Whether a lane's end clears the feed principal: only a refusal of the lane it opened does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == forgets_principal_spec(refused, principal_lane),
    !refused ==> !out,
    !principal_lane ==> !out,
))]
pub fn forgets_principal(refused: bool, principal_lane: bool) -> bool {
    refused && principal_lane
}

/// Whether a lane takes new registrations.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == lane_accepts_spec(full, retiring),
    full ==> !out,
    retiring ==> !out,
))]
pub fn lane_accepts(full: bool, retiring: bool) -> bool {
    !full && !retiring
}

/// What the upkeep timer does to one lane. An idle lane ends and never rotates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == lane_upkeep_spec(idle, idle_expired, rotation_due),
    out == LaneUpkeep::Close <==> (idle && idle_expired),
    out == LaneUpkeep::Rotate <==> (!idle && rotation_due),
))]
pub fn lane_upkeep(idle: bool, idle_expired: bool, rotation_due: bool) -> LaneUpkeep {
    if idle && idle_expired {
        LaneUpkeep::Close
    } else if !idle && rotation_due {
        LaneUpkeep::Rotate
    } else {
        LaneUpkeep::Keep
    }
}

/// What a lane does once it no longer carries a registration.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == lane_after_release_spec(empty, retiring),
    !empty ==> out == LaneAfterRelease::Carries,
    out == LaneAfterRelease::Drained <==> (empty && retiring),
))]
pub fn lane_after_release(empty: bool, retiring: bool) -> LaneAfterRelease {
    if !empty {
        LaneAfterRelease::Carries
    } else if retiring {
        LaneAfterRelease::Drained
    } else {
        LaneAfterRelease::Idles
    }
}

/// Whether rotation moves a registration: it is the subscription's current one, and no
/// earlier move is still open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == registration_moves_spec(current, leaving),
    out <==> registration_role_spec(leaving, current) == RegistrationRole::Current,
    !current ==> !out,
    leaving ==> !out,
))]
pub fn registration_moves(current: bool, leaving: bool) -> bool {
    current && !leaving
}

/// The part of the registration a reply names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == registration_role_spec(leaving, current),
    leaving ==> out == RegistrationRole::Leaving,
    out == RegistrationRole::Current <==> (!leaving && current),
))]
pub fn registration_role(leaving: bool, current: bool) -> RegistrationRole {
    if leaving {
        RegistrationRole::Leaving
    } else if current {
        RegistrationRole::Current
    } else {
        RegistrationRole::Stale
    }
}

/// What a subscription does when the lane of one of its registrations ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == lost_registration_spec(role, has_old),
    out == LostRegistration::KeepOld <==> keeps_old_spec(role == RegistrationRole::Current, has_old),
    out == LostRegistration::Unplaced <==> (role == RegistrationRole::Current && !has_old),
    role == RegistrationRole::Leaving ==> out == LostRegistration::OldGone,
))]
pub fn lost_registration(role: RegistrationRole, has_old: bool) -> LostRegistration {
    match role {
        RegistrationRole::Stale => LostRegistration::Unrelated,
        RegistrationRole::Leaving => LostRegistration::OldGone,
        RegistrationRole::Current => {
            if has_old {
                LostRegistration::KeepOld
            } else {
                LostRegistration::Unplaced
            }
        },
    }
}

/// Whether a failed replacement gives the subscription back to its old lane.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == keeps_old_spec(failed_is_current, has_old),
    !failed_is_current ==> !out,
    !has_old ==> !out,
))]
pub fn keeps_old(failed_is_current: bool, has_old: bool) -> bool {
    failed_is_current && has_old
}

/// Whether a registration refused for a full lane tries another. A lane opened for
/// the overflow that refuses its sole registration ends the search.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == moves_from_full_lane_spec(overflow, shared),
    (overflow && !shared) ==> !out,
    !overflow ==> out,
))]
pub fn moves_from_full_lane(overflow: bool, shared: bool) -> bool {
    !overflow || shared
}

/// Whether a feed page is the registration's last: RTDB ended it, or its reader did not take the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == page_ends_registration_spec(ended, stopped),
    ended ==> out,
    stopped ==> out,
    (!ended && !stopped) ==> !out,
))]
pub fn page_ends_registration(ended: bool, stopped: bool) -> bool {
    ended || stopped
}

/// What a reply does to a registration being left. Its replacement reports for the subscription.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == leaving_step_spec(form),
    form == ReplyForm::Changed <==> out == LeavingStep::Progress,
    form == ReplyForm::Unreadable ==> out == LeavingStep::Abandon,
    form == ReplyForm::Refusal ==> out == LeavingStep::Ended,
))]
pub fn leaving_step(form: ReplyForm) -> LeavingStep {
    match form {
        ReplyForm::Changed => LeavingStep::Progress,
        ReplyForm::Subscribed => LeavingStep::Stay,
        ReplyForm::Refusal | ReplyForm::Unsubscribed | ReplyForm::Rescan => LeavingStep::Ended,
        ReplyForm::OtherEvent | ReplyForm::Unreadable => LeavingStep::Abandon,
    }
}

/// Whether the waiting confirmations fill one batch, which then goes without its delay.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == confirmation_batch_full_spec(pending, most),
    pending >= most ==> out,
))]
pub fn confirmation_batch_full(pending: usize, most: usize) -> bool {
    pending >= most
}

/// Whether RTDB answered every scope of a batch, in the order asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == confirmations_correspond_spec(replies, asked, same_scopes),
    replies != asked ==> !out,
    !same_scopes ==> !out,
))]
pub fn confirmations_correspond(replies: usize, asked: usize, same_scopes: bool) -> bool {
    replies == asked && same_scopes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_move_preserves_the_old_registration_only_while_it_stands() {
        let current = registration_role(false, true);
        let leaving = registration_role(true, false);
        assert_eq!(lost_registration(current, true), LostRegistration::KeepOld);
        assert_eq!(lost_registration(current, false), LostRegistration::Unplaced);
        assert_eq!(lost_registration(leaving, false), LostRegistration::OldGone);
        assert!(!moves_from_full_lane(true, false));
        assert!(!event_is_usable(7, 8, true));
        assert!(!event_is_usable(9, 8, false));
        assert!(event_is_usable(9, 8, true));
    }
}
