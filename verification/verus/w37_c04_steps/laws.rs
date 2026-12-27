//! Composition laws for embedded sessions, repeated sends, recovery envelopes and the segment of gathered records.

use crate::{recovery_envelope_step, retry_step, sealed_w37_step, session_step};
use vstd::prelude::*;

verus! {

/// The segment that gathered records keep.
enum Segment {
    Any,
    One(u128),
    Mixed,
}

/// What two sides keep, as `SealedFor::and` puts the decision into effect.
spec fn gathered(one: Segment, other: Segment) -> Segment {
    match sealed_w37_step::kept(!(one is Any), !(other is Any), one == other) {
        sealed_w37_step::Kept::First => one,
        sealed_w37_step::Kept::Second => other,
        sealed_w37_step::Kept::Neither => Segment::Mixed,
    }
}

/// A read stands at one cut or waits for a least one, and never both.
proof fn a_read_names_one_place(asked: session_step::Asked)
    ensures session_step::exact_of(asked) is None || session_step::least_of(asked) is None,
{
}

/// A reader is told that nothing follows only where the changes end at the reader's own cursor.
proof fn progress_is_never_withheld(cut_commit: Option<u64>, through: u64, after: u64)
    requires through != after,
    ensures !(session_step::ends_at(cut_commit, through, after) is Nothing),
{
}

/// A submission whose fate the database does not know stays in doubt for the sender, until a decision settles its key.
proof fn an_unknown_fate_stays_in_doubt(fault: session_step::Fault, open: bool, later: bool)
    requires !session_step::undecided(fault),
    ensures
        retry_step::doubt(retry_step::doubt(open, !session_step::undecided(fault)), later),
        retry_step::unsettled(retry_step::doubt(open, !session_step::undecided(fault)), false),
        !retry_step::unsettled(retry_step::doubt(open, !session_step::undecided(fault)), true),
{
}

/// A fault that rules a decision out raises no doubt of its own.
proof fn a_refusal_raises_no_doubt(fault: session_step::Fault)
    requires session_step::undecided(fault),
    ensures !retry_step::doubt(false, !session_step::undecided(fault)),
{
}

/// A call that has no send left never gets one back, and each pause is twice the one before it.
proof fn sends_run_out(sent: u32, sends: u32)
    requires 0 < sent < u32::MAX,
    ensures
        retry_step::doubled(sent, sends) is None ==> retry_step::doubled((sent + 1) as u32, sends) is None,
        retry_step::doubled((sent + 1) as u32, sends) is Some ==>
            retry_step::doubled((sent + 1) as u32, sends)->0 == retry_step::doubled(sent, sends)->0 + 1,
{
}

/// A frame that no commit reaches is never told as one without a version, nor the reverse.
proof fn each_frame_that_recovers_nothing_says_why(one: Option<bool>, other: Option<bool>)
    requires recovery_envelope_step::standing(one) == recovery_envelope_step::standing(other),
    ensures one == other,
{
}

/// Neither the order of the records nor how they were grouped changes the segment that they keep together.
proof fn gathering_ignores_order_and_groups(one: Segment, other: Segment, last: Segment)
    ensures
        gathered(one, other) == gathered(other, one),
        gathered(gathered(one, other), last) == gathered(one, gathered(other, last)),
{
}

/// Records of two segments never pass for those of one, whatever joins them later.
proof fn a_mixed_batch_stays_mixed(later: Segment)
    ensures gathered(Segment::Mixed, later) is Mixed,
{
}

}
