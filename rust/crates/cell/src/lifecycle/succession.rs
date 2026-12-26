//! Where a head leaves an act, and which act may end or move it.
//!
//! Each function takes what one checked read of the head says and answers the only allowed next step. The callers read,
//! ask here and write at the version they read. `verification/verus/seat_ownership` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The state of a database head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub enum Stage {
    Hot,
    Cold,
    End,
}

/// Where a head leaves an act of one node.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub enum Stand {
    /// Another pool holds the head.
    Elsewhere,
    Ended,
    /// Another node writes it.
    Other,
    /// This node writes it.
    Here,
    Parked,
}

/// `in_pool` says that this node's pool holds the head, and `mine` that a `Hot` head names this node.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !in_pool { Stand::Elsewhere } else {
        match stage {
            Stage::End => Stand::Ended,
            Stage::Cold => Stand::Parked,
            Stage::Hot => if mine { Stand::Here } else { Stand::Other },
        }
    },
))]
// lean-link: seat_ownership = RTDB.System.Multi.Succession.stand
pub fn stand(in_pool: bool, stage: Stage, mine: bool) -> Stand {
    if !in_pool {
        return Stand::Elsewhere;
    }
    match stage {
        Stage::End => Stand::Ended,
        Stage::Cold => Stand::Parked,
        Stage::Hot => if mine { Stand::Here } else { Stand::Other },
    }
}

/// How an `End` may be sealed over a head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub enum EndRoute {
    /// Over the parked root.
    Parked,
    /// Over the fenced segment of a quarantined `Hot` head.
    Disputed,
    /// Over the fenced segment of a `Hot` head that no writer can park.
    LastHot,
    /// Not from this head: it already ended, or its writer must park first.
    Refused,
}

/// `last` says that no writer can park the head: the log admits no seal but the End over it, or an erase ledger that every
/// writer of the database reads lost an entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match stage {
        Stage::Cold => EndRoute::Parked,
        Stage::End => EndRoute::Refused,
        Stage::Hot => if quarantined { EndRoute::Disputed } else if last { EndRoute::LastHot } else { EndRoute::Refused },
    },
))]
// lean-link: seat_ownership = RTDB.System.Multi.Succession.endRoute
pub fn end_route(stage: Stage, quarantined: bool, last: bool) -> EndRoute {
    match stage {
        Stage::Cold => EndRoute::Parked,
        Stage::End => EndRoute::Refused,
        Stage::Hot => {
            if quarantined {
                EndRoute::Disputed
            } else if last {
                EndRoute::LastHot
            } else {
                EndRoute::Refused
            }
        }
    }
}

/// Whether a fork whose attach chose another pool ends by itself. A `quarantined` head takes no Move, and without a route
/// no operator reaches its mark. `placed_elsewhere` says that the attach reserved another pool, and `routed` that a name or
/// a directory entry leads to the fork.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (quarantined && placed_elsewhere && !routed),
))]
// lean-link: seat_ownership = RTDB.System.Multi.Succession.endsUnplaced
pub fn ends_unplaced(quarantined: bool, placed_elsewhere: bool, routed: bool) -> bool {
    quarantined && placed_elsewhere && !routed
}

/// Whether the seal of a declared loss can still land on a head that is at `version`. `seals_at` is the version that the
/// seal replaces, as the successor's birth record states it, and `None` where nobody recorded it. The successor may end
/// only when this is false: an End that names an ended successor would leave the database without a continuation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match stage {
        Stage::Hot => match seals_at { Some(sealed) => version <= sealed, None => true },
        Stage::Cold => false,
        Stage::End => false,
    },
))]
// lean-link: seat_ownership = RTDB.System.Multi.Succession.lossCanLand
pub fn loss_can_land(stage: Stage, version: u64, seals_at: Option<u64>) -> bool {
    match stage {
        Stage::Hot => match seals_at {
            Some(sealed) => version <= sealed,
            None => true,
        },
        Stage::Cold | Stage::End => false,
    }
}

/// What the record of an operator's retry key says to one call that declares a loss under it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub enum LossRecord {
    Absent,
    /// The key belongs to another statement.
    Other,
    /// The statement is this one, and the record holds no plan.
    Unplanned,
    /// The one successor and the version of the lost head that every call under the key acts with.
    Planned { successor: u128, version: u64 },
}

/// What a call knows of the lost database's head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub enum LostHead {
    /// The control process has not asked. The node that runs the act reads it.
    Unread,
    /// Not ended, at `version`.
    Open { version: u64 },
    /// Ended lost to `successor`. `same_order` says that the End selects this declaration's own order.
    Lost { successor: u128, same_order: bool },
    /// Ended in another way.
    Ended,
}

/// The one next step of a call that declares a loss.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub enum LossCall {
    /// Record a plan with a fresh successor, create-only, and judge again.
    Record,
    /// Send the recorded plan to the node.
    Dispatch { successor: u128, version: u64 },
    /// Wait, birth the recorded successor and seal over the recorded version.
    Act,
    /// The End answers.
    Answer,
    /// The head left the recorded version. The key declares nothing any more.
    Superseded,
    Conflict,
    Unsettled,
    Ended,
}

/// Decides a call that declares a loss: the control process asks with the record it read and [`LostHead::Unread`], and the
/// node with the plan it was sent and the head it read. Only [`LossCall::Record`] takes a new successor, and only where no
/// record stands, so all calls under one key act with one (Lean `Succession.one_retry_key_gives_one_successor`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match record {
        LossRecord::Absent => LossCall::Record,
        LossRecord::Other => LossCall::Conflict,
        LossRecord::Unplanned => LossCall::Unsettled,
        LossRecord::Planned { successor, version } => match head {
            LostHead::Unread => LossCall::Dispatch { successor, version },
            LostHead::Open { version: found } => if found == version { LossCall::Act } else { LossCall::Superseded },
            LostHead::Lost { successor: named, same_order } =>
                if named == successor && same_order { LossCall::Answer } else { LossCall::Ended },
            LostHead::Ended => LossCall::Ended,
        },
    },
))]
// lean-link: seat_ownership = RTDB.System.Multi.Succession.lossCall
pub fn loss_call(record: LossRecord, head: LostHead) -> LossCall {
    match record {
        LossRecord::Absent => LossCall::Record,
        LossRecord::Other => LossCall::Conflict,
        LossRecord::Unplanned => LossCall::Unsettled,
        LossRecord::Planned { successor, version } => match head {
            LostHead::Unread => LossCall::Dispatch { successor, version },
            LostHead::Open { version: found } => {
                if found == version {
                    LossCall::Act
                } else {
                    LossCall::Superseded
                }
            }
            LostHead::Lost { successor: named, same_order } => {
                if named == successor && same_order {
                    LossCall::Answer
                } else {
                    LossCall::Ended
                }
            }
            LostHead::Ended => LossCall::Ended,
        },
    }
}

/// What a declared loss does with a head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub enum LossRoute {
    /// The evidence covers the hot segment.
    Declare,
    /// It covers only the segment before it, which a quorum sealed.
    SealedOnward,
    Unproven,
    /// The head already ended lost to the same successor.
    Declared,
    NotLost,
    NotHot,
}

/// `covered` and `onward` say that the evidence names a lost quorum of the hot segment and of the one before it, and
/// `declared` that an `End` is the loss to this declaration's own successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match stage {
        Stage::Hot => if covered { LossRoute::Declare } else if onward { LossRoute::SealedOnward } else { LossRoute::Unproven },
        Stage::Cold => LossRoute::NotLost,
        Stage::End => if declared { LossRoute::Declared } else { LossRoute::NotHot },
    },
))]
// lean-link: seat_ownership = RTDB.System.Multi.Succession.lossRoute
pub fn loss_route(stage: Stage, covered: bool, onward: bool, declared: bool) -> LossRoute {
    match stage {
        Stage::Hot => {
            if covered {
                LossRoute::Declare
            } else if onward {
                LossRoute::SealedOnward
            } else {
                LossRoute::Unproven
            }
        }
        Stage::Cold => LossRoute::NotLost,
        Stage::End => if declared { LossRoute::Declared } else { LossRoute::NotHot },
    }
}

/// Whether a declared loss can answer the call of `call_us` that asked for it. The call holds two waits one after the
/// other, each of at most `wait_us`: this node's before the successor is born, and Logkeeper's for the head lease of a
/// writer it cannot reach. Both live in memory, so every call waits both in full. They may take half of the call, and the
/// fences, the birth and the head write have the rest (Lean `Succession.the_loss_waits_leave_the_call_room`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (4 * wait_us <= call_us),
))]
// lean-link: seat_ownership = RTDB.System.Multi.Succession.lossWaitsFit
pub const fn loss_waits_fit(wait_us: u64, call_us: u64) -> bool {
    wait_us <= call_us / 4
}

/// A keeper must provide a quiet interval before this node inflates it for its own clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (quiet_us > 0),
))]
// lean-link: seat_ownership = RTDB.System.Multi.Succession.hasQuietInterval
pub(crate) const fn has_quiet_interval(quiet_us: u64) -> bool {
    quiet_us != 0
}

/// Durations give microseconds as u128, while the declared-loss budget fits in a u64.
/// A wait beyond that range cannot fit even the longest representable call.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (4 * wait_us <= call_us && 4 * wait_us <= u64::MAX),
))]
// lean-link: seat_ownership = RTDB.System.Multi.Succession.lossBudgetFits
pub(crate) const fn loss_budget_fits(wait_us: u128, call_us: u128) -> bool {
    if wait_us > u64::MAX as u128 { return false; }
    let budget = if call_us > u64::MAX as u128 { u64::MAX } else { call_us as u64 };
    loss_waits_fit(wait_us as u64, budget)
}

/// How far the question to the ranked successor has come, for a writer whose node cannot use its segment keys.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub enum KeyQuestion {
    /// No question is open. The last one began `since_us` ago, or there was none.
    Idle { since_us: Option<u64> },
    /// The question that began `age_us` ago is over. `proved` says that the successor used its keys for exactly this
    /// database, head version and segment, and answered this question.
    Answered { proved: bool, age_us: u64 },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub enum KeyAct {
    /// The writer stays, and nothing is asked.
    Keep,
    /// Ask the ranked successor whether it can use its keys.
    Ask,
    /// Hand the database to the successor that gave the proof.
    Move,
    /// The writer stays, and an operator is told. No node is known to do better.
    Alarm,
}

/// What a node does with a writer whose own tests of its segment keys have failed for `unread_us`, or `None` where the
/// last one worked. Between an answer and this call the node tests its own keys once more. It waits `wait_us` before it
/// asks and between two questions, and an answer is good for `good_us` from the start of its question
/// (Lean `Succession.keyAct`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match unread_us {
        None => KeyAct::Keep,
        Some(unread) => if unread < wait_us { KeyAct::Keep } else {
            match question {
                KeyQuestion::Idle { since_us: Some(since) } => (if since < wait_us { KeyAct::Keep } else { KeyAct::Ask }),
                KeyQuestion::Idle { since_us: None } => KeyAct::Ask,
                KeyQuestion::Answered { proved, age_us } =>
                    (if proved && age_us <= good_us { KeyAct::Move } else { KeyAct::Alarm }),
            }
        },
    },
))]
// lean-link: seat_ownership = RTDB.System.Multi.Succession.keyAct
pub fn key_act(unread_us: Option<u64>, question: KeyQuestion, wait_us: u64, good_us: u64) -> KeyAct {
    match unread_us {
        None => KeyAct::Keep,
        Some(unread) => {
            if unread < wait_us {
                return KeyAct::Keep;
            }
            match question {
                KeyQuestion::Idle { since_us: Some(since) } => if since < wait_us { KeyAct::Keep } else { KeyAct::Ask },
                KeyQuestion::Idle { since_us: None } => KeyAct::Ask,
                KeyQuestion::Answered { proved, age_us } => if proved && age_us <= good_us { KeyAct::Move } else { KeyAct::Alarm },
            }
        }
    }
}

/// How far a pool move whose control the head selects has come.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub enum MoveStep {
    /// The source cut is selected and the destination has not sealed.
    Fenced,
    /// The destination's seal is the one right after the cut.
    Adopted,
}

/// The step of a move whose cut is the head version `cut`, or `None` for a head no step of it leaves. `source` and
/// `destination` say which of its two pools holds the head at `version`, last sealed at `last_seal`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if source && version == cut { Some(MoveStep::Fenced) }
        else if destination && last_seal == cut + 1 { Some(MoveStep::Adopted) }
        else { None },
))]
// lean-link: seat_ownership = RTDB.System.Multi.Succession.moveStep
pub fn move_step(source: bool, destination: bool, version: u64, last_seal: u64, cut: u64) -> Option<MoveStep> {
    if source && version == cut {
        Some(MoveStep::Fenced)
    } else if destination && cut < last_seal && last_seal - cut == 1 {
        Some(MoveStep::Adopted)
    } else {
        None
    }
}

/// What a desk may do with an admitted move whose source act failed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub enum MoveRefusal {
    /// No fence of this move can take the head any more, so the desk may record the refusal and release the route.
    Refused,
    /// The same once this move's id stands on the head as retired. Over a fence that write also takes the fence off.
    Retire,
    /// The move can still be made, by this desk or another, or the destination made it.
    Stands,
}

/// `selected` is the step of this move that the head selects. An operator can clear a quarantine, so a quarantined head
/// refuses a move only after the head itself names it `retired`. A fenced head serves nobody, and its source takes it back by
/// the same mark. The adoption and that write replace the same head version, so one of them wins. An adopted head is never
/// taken back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match selected {
        Some(step) => match step { MoveStep::Fenced => MoveRefusal::Retire, MoveStep::Adopted => MoveRefusal::Stands },
        None => if ended || retired { MoveRefusal::Refused } else if quarantined { MoveRefusal::Retire } else { MoveRefusal::Stands },
    },
))]
// lean-link: seat_ownership = RTDB.System.Multi.Succession.moveRefusal
pub fn move_refusal(ended: bool, retired: bool, quarantined: bool, selected: Option<MoveStep>) -> MoveRefusal {
    if let Some(step) = selected {
        return match step {
            MoveStep::Fenced => MoveRefusal::Retire,
            MoveStep::Adopted => MoveRefusal::Stands,
        };
    }
    if ended || retired {
        MoveRefusal::Refused
    } else if quarantined {
        MoveRefusal::Retire
    } else {
        MoveRefusal::Stands
    }
}

/// What the head read after a destination's seal says of the seal at the version right after the cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub enum Landing {
    /// A seal into this pool stands there. `selected` says that the head still selects this move's control, and
    /// `exact` that nothing was written over the head since that seal.
    Seal { selected: bool, exact: bool },
    /// Another seal stands there.
    Another,
    /// The read decides nothing.
    Unclear,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub enum Adoption {
    Adopted,
    /// This move did not land.
    Lost,
    Unsettled,
}

/// How a destination's seal settled. `committed` says that the keepers answered this node's own seal as applied.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match landing {
        Landing::Seal { selected, exact } => if selected { Adoption::Adopted }
            else if exact && !committed { Adoption::Lost } else { Adoption::Unsettled },
        Landing::Another => if committed { Adoption::Unsettled } else { Adoption::Lost },
        Landing::Unclear => Adoption::Unsettled,
    },
))]
// lean-link: seat_ownership = RTDB.System.Multi.Succession.adoption
pub fn adoption(landing: Landing, committed: bool) -> Adoption {
    match landing {
        Landing::Seal { selected, exact } => {
            if selected {
                Adoption::Adopted
            } else if exact && !committed {
                Adoption::Lost
            } else {
                Adoption::Unsettled
            }
        }
        Landing::Another => if committed { Adoption::Unsettled } else { Adoption::Lost },
        Landing::Unclear => Adoption::Unsettled,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_act_runs_here_only_on_this_nodes_hot_head_in_its_pool() {
        for stage in [Stage::Hot, Stage::Cold, Stage::End] {
            for mine in [false, true] {
                assert_eq!(stand(false, stage, mine), Stand::Elsewhere);
                assert_eq!(stand(true, stage, mine) == Stand::Here, stage == Stage::Hot && mine);
            }
        }
        assert_eq!(stand(true, Stage::Hot, false), Stand::Other);
    }

    #[test]
    fn a_serving_head_never_ends_directly() {
        assert_eq!(end_route(Stage::Hot, false, false), EndRoute::Refused);
        assert_eq!(end_route(Stage::Hot, false, true), EndRoute::LastHot);
        assert_eq!(end_route(Stage::Hot, true, true), EndRoute::Disputed);
        assert_eq!(end_route(Stage::Cold, true, false), EndRoute::Parked);
        assert_eq!(end_route(Stage::End, true, true), EndRoute::Refused);
    }

    #[test]
    fn a_loss_is_declared_only_over_a_covered_hot_segment() {
        assert_eq!(loss_route(Stage::Hot, true, true, false), LossRoute::Declare);
        assert_eq!(loss_route(Stage::Hot, false, true, false), LossRoute::SealedOnward);
        assert_eq!(loss_route(Stage::Hot, false, false, true), LossRoute::Unproven);
        assert_eq!(loss_route(Stage::Cold, true, true, true), LossRoute::NotLost);
        assert_eq!(loss_route(Stage::End, false, false, true), LossRoute::Declared);
        assert_eq!(loss_route(Stage::End, true, true, false), LossRoute::NotHot);
    }

    #[test]
    fn a_loss_can_land_until_the_head_passes_the_version_it_replaces() {
        assert!(loss_can_land(Stage::Hot, 7, Some(7)) && !loss_can_land(Stage::Hot, 8, Some(7)));
        assert!(loss_can_land(Stage::Hot, 8, None), "an unrecorded version keeps the successor");
        assert!(!loss_can_land(Stage::Cold, 7, Some(7)) && !loss_can_land(Stage::End, 7, None));
    }

    #[test]
    fn a_loss_call_acts_only_with_its_recorded_plan() {
        let planned = LossRecord::Planned { successor: 4, version: 7 };
        assert_eq!(loss_call(LossRecord::Absent, LostHead::Unread), LossCall::Record);
        assert_eq!(loss_call(planned, LostHead::Unread), LossCall::Dispatch { successor: 4, version: 7 });
        assert_eq!(loss_call(planned, LostHead::Open { version: 7 }), LossCall::Act);
        for found in [6, 8] {
            assert_eq!(loss_call(planned, LostHead::Open { version: found }), LossCall::Superseded);
        }
        assert_eq!(loss_call(planned, LostHead::Lost { successor: 4, same_order: true }), LossCall::Answer);
        assert_eq!(loss_call(planned, LostHead::Lost { successor: 5, same_order: true }), LossCall::Ended);
        assert_eq!(loss_call(planned, LostHead::Lost { successor: 4, same_order: false }), LossCall::Ended);
        assert_eq!(loss_call(planned, LostHead::Ended), LossCall::Ended);
        for head in [LostHead::Unread, LostHead::Open { version: 7 }, LostHead::Ended] {
            assert_eq!(loss_call(LossRecord::Other, head), LossCall::Conflict);
            assert_eq!(loss_call(LossRecord::Unplanned, head), LossCall::Unsettled);
        }
    }

    #[test]
    fn two_loss_waits_take_at_most_half_of_a_call() {
        assert!(loss_waits_fit(30, 120) && !loss_waits_fit(31, 120));
        // One such wait fits the call and two do not.
        assert!(!loss_waits_fit(61, 120));
        assert!(loss_waits_fit(u64::MAX / 4, u64::MAX) && !loss_waits_fit(u64::MAX, u64::MAX));
    }

    #[test]
    fn a_long_wait_cannot_wrap_to_a_short_one() {
        let last = u128::from(u64::MAX);
        assert!(loss_budget_fits(last / 4, last + 1));
        assert!(!loss_budget_fits(last / 4 + 1, last + 1));
        assert!(!loss_budget_fits(last + 1, 120_000_000));
        assert!(!loss_budget_fits(u128::MAX, u128::MAX));
        assert!(!has_quiet_interval(0));
        assert!(has_quiet_interval(1));
    }

    #[test]
    fn a_node_without_its_key_moves_a_database_only_on_a_fresh_proof() {
        let act = |unread, question| key_act(unread, question, 35, 30);
        let answered = |proved, age_us| KeyQuestion::Answered { proved, age_us };
        // A key that works again keeps the database, whatever the successor proved.
        assert_eq!(act(None, answered(true, 1)), KeyAct::Keep);
        assert_eq!(act(Some(34), answered(true, 1)), KeyAct::Keep);
        assert_eq!(act(Some(34), KeyQuestion::Idle { since_us: None }), KeyAct::Keep);
        assert_eq!(act(Some(35), KeyQuestion::Idle { since_us: None }), KeyAct::Ask);
        assert_eq!(act(Some(90), KeyQuestion::Idle { since_us: Some(34) }), KeyAct::Keep);
        assert_eq!(act(Some(90), KeyQuestion::Idle { since_us: Some(35) }), KeyAct::Ask);
        assert_eq!(act(Some(35), answered(true, 30)), KeyAct::Move);
        assert_eq!(act(Some(90), answered(true, 31)), KeyAct::Alarm);
        assert_eq!(act(Some(90), answered(false, 1)), KeyAct::Alarm);
    }

    #[test]
    fn a_move_is_adopted_only_by_the_seal_after_its_cut() {
        assert_eq!(move_step(true, false, 7, 6, 7), Some(MoveStep::Fenced));
        assert_eq!(move_step(true, false, 8, 8, 7), None);
        assert_eq!(move_step(false, true, 9, 8, 7), Some(MoveStep::Adopted));
        assert_eq!(move_step(false, true, 9, 9, 7), None);
        assert_eq!(move_step(false, true, 7, 7, 7), None);
        assert_eq!(move_step(false, true, u64::MAX, 0, u64::MAX), None);
    }

    #[test]
    fn a_quarantine_alone_never_refuses_a_move() {
        assert_eq!(move_refusal(false, false, true, None), MoveRefusal::Retire);
        assert_eq!(move_refusal(false, false, false, None), MoveRefusal::Stands);
        for (ended, retired) in [(true, false), (false, true), (true, true)] {
            for quarantined in [false, true] {
                assert_eq!(move_refusal(ended, retired, quarantined, None), MoveRefusal::Refused);
            }
        }
        assert_eq!(move_refusal(false, false, false, Some(MoveStep::Fenced)), MoveRefusal::Retire);
        assert_eq!(move_refusal(false, false, true, Some(MoveStep::Adopted)), MoveRefusal::Stands);
    }

    #[test]
    fn a_committed_adoption_is_never_answered_as_lost() {
        let other = Landing::Seal { selected: false, exact: true };
        assert_eq!(adoption(other, false), Adoption::Lost);
        assert_eq!(adoption(Landing::Another, false), Adoption::Lost);
        for landing in [other, Landing::Another, Landing::Unclear, Landing::Seal { selected: false, exact: false }] {
            assert_eq!(adoption(landing, true), Adoption::Unsettled);
        }
        assert_eq!(adoption(Landing::Seal { selected: true, exact: false }, false), Adoption::Adopted);
    }
}
