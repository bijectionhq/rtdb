//! Composition laws for publication claims, the answers of a retry key and the replay of a served log.

use crate::{decision_step, publication_step, replay_step};
use publication_step::{Held, Stage, Step, Told, Transport};
use vstd::prelude::*;

verus! {

/// Where a replay stands after `step`, if a delivery at `stage` has taken it.
spec fn walked(at: Option<Stage>, step: Step, stage: Stage, proposed: bool) -> Option<Stage> {
    if !publication_step::passed(step, stage, proposed) {
        at
    } else {
        match at {
            Some(at) => publication_step::next(at, step),
            None => None,
        }
    }
}

/// The types of the phases admit no other pair.
spec fn is_phase(stage: Stage, proposed: bool) -> bool {
    match stage {
        Stage::Reading => !proposed,
        Stage::Prepared => proposed,
        Stage::Rejected => proposed,
        Stage::Selected => proposed,
        Stage::Sending => true,
        Stage::Acknowledged => true,
    }
}

/// The transitions that a replay takes lead from Reading to the very stage that the claim records, and none is refused.
proof fn a_replay_ends_where_the_claim_stands(stage: Stage, proposed: bool)
    requires is_phase(stage, proposed),
    ensures ({
        let prepared = walked(Some(Stage::Reading), Step::Prepare, stage, proposed);
        let rejected = walked(prepared, Step::Reject, stage, proposed);
        let selected = walked(rejected, Step::Select, stage, proposed);
        let sending = walked(selected, Step::Send, stage, proposed);
        walked(sending, Step::Acknowledge, stage, proposed) == Some(stage)
    }),
{
}

/// No action takes a delivery back to where its answer has not left.
proof fn a_sent_answer_stays_sent(stage: Stage, step: Step)
    requires publication_step::sent(stage), publication_step::next(stage, step) is Some,
    ensures publication_step::sent(publication_step::next(stage, step)->Some_0),
{
}

/// A settlement without a proposal states what became of the answer exactly where one may have left.
proof fn a_plain_settlement_accounts_for_the_answer(stage: Stage, proposed: bool, told: Told)
    requires publication_step::settled(Held::Delivery { stage, proposed }, told),
    ensures publication_step::answer_of(Held::Delivery { stage, proposed }, told) is Some <==> publication_step::sent(stage),
{
}

/// So does a settlement that selects a proposal.
proof fn a_selected_settlement_accounts_for_the_answer(stage: Stage, transport: Option<Transport>)
    requires publication_step::disclosed(stage, transport),
    ensures transport is Some <==> publication_step::sent(stage),
{
}

/// An answer whose delivery was confirmed is never settled as withheld.
proof fn a_confirmed_answer_is_never_withheld(independent: bool)
    ensures !publication_step::disclosed(Stage::Acknowledged, Some(Transport { delivered: false, independent })),
{
}

/// Claims of two groups never exclude each other, and a claim of the whole domain excludes every other one.
proof fn only_shared_groups_exclude(one: u16, other: u16, scope: Option<u16>)
    ensures
        publication_step::overlapping(Some(one), Some(other)) <==> one == other,
        publication_step::overlapping(None, scope),
        publication_step::overlapping(scope, None),
{
}

/// A claim that was let in leaves its group a revision for the resolution.
proof fn room_that_was_left_is_there(revision: u64, whole: bool, full: bool)
    requires publication_step::has_room(revision, whole, full),
    ensures
        publication_step::following(revision) is Some,
        publication_step::following(revision)->Some_0 > revision,
{
}

/// The refusal that closes a key holds for every send of its request, whoever has the key.
proof fn a_closed_key_is_settled(told: decision_step::Told, late: bool, taken: bool)
    requires decision_step::closed_for_good(told, late),
    ensures decision_step::settled(told, taken),
{
}

/// Each record that the replay takes leaves one fewer missing, so it ends at the base and never passes it.
proof fn each_record_leaves_one_fewer(next: u64, base: u64)
    requires replay_step::wanting(next, base),
    ensures
        replay_step::missing((next + 1) as u64, base) == replay_step::missing(next, base) - 1,
        replay_step::missing((next + 1) as u64, base) >= 0,
{
}

}
