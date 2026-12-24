//! What the replies to the groups of one sent batch say of the whole batch.
//!
//! The replies are read in the order of the groups. A batch whose every group was refused by every member is held by
//! nobody, so its positions can be claimed again. One held or unanswered group ends that: the rest is settled only by the
//! end that the writer's reseal recovers. Nothing after a hole joins the verified prefix.
//!
//! `verification/verus/append_landing` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one reply says of its group.
#[derive(Clone, Copy)]
pub enum Reply {
    /// A quorum holds it, in its place behind the group before.
    Held,
    /// Every member refused it, so none holds it.
    Refused,
    /// A member may hold it.
    Unknown,
}

/// What the replies so far say of the batch.
#[derive(Clone, Copy)]
pub enum Stage {
    /// Every group so far is held. `empty` says that there was none yet.
    Open { empty: bool },
    /// No member holds any group so far.
    Refused,
    /// A member may hold a part of the batch.
    Stopped,
}

/// What the next reply changes.
#[derive(Clone, Copy)]
pub enum Step {
    /// The group joins the held prefix.
    Extend,
    /// The batch becomes one that nobody holds.
    Refuse,
    /// The batch stops at this reply.
    Stop,
    /// The batch stops at a refusal behind a held group.
    StopBehindHeld,
    /// The batch stops because a group behind a refused one is not refused.
    StopMixed,
    /// The batch stays as it is.
    Keep,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn all(replies: Seq<Reply>, reply: Reply) -> bool {
    forall|i: int| 0 <= i < replies.len() ==> #[trigger] replies[i] == reply
}

pub open spec fn stands(replies: Seq<Reply>) -> Stage {
    if all(replies, Reply::Held) {
        Stage::Open { empty: replies.len() == 0 }
    } else if all(replies, Reply::Refused) {
        Stage::Refused
    } else {
        Stage::Stopped
    }
}

pub open spec fn after(stage: Stage, step: Step) -> Stage {
    match step {
        Step::Extend => Stage::Open { empty: false },
        Step::Refuse => Stage::Refused,
        Step::Stop | Step::StopBehindHeld | Step::StopMixed => Stage::Stopped,
        Step::Keep => stage,
    }
}

pub open spec fn follows(stage: Stage, reply: Reply) -> Stage {
    match (stage, reply) {
        (Stage::Open { .. }, Reply::Held) => Stage::Open { empty: false },
        (Stage::Open { empty: true }, Reply::Refused) => Stage::Refused,
        (Stage::Refused, Reply::Refused) => Stage::Refused,
        _ => Stage::Stopped,
    }
}

proof fn one_more_of(replies: Seq<Reply>, reply: Reply, kind: Reply)
    ensures all(replies.push(reply), kind) == (all(replies, kind) && reply == kind),
{
    let longer = replies.push(reply);
    if all(longer, kind) {
        assert(longer[replies.len() as int] == kind);
        assert forall|i: int| 0 <= i < replies.len() implies #[trigger] replies[i] == kind by {
            assert(longer[i] == kind);
        }
    }
    if all(replies, kind) && reply == kind {
        assert forall|i: int| 0 <= i < longer.len() implies #[trigger] longer[i] == kind by {
            if i < replies.len() {
                assert(replies[i] == kind);
            }
        }
    }
}

pub proof fn one_more(replies: Seq<Reply>, reply: Reply)
    ensures stands(replies.push(reply)) == follows(stands(replies), reply),
{
    one_more_of(replies, reply, Reply::Held);
    one_more_of(replies, reply, Reply::Refused);
    if replies.len() > 0 {
        let first = replies[0];
        assert(all(replies, Reply::Held) ==> first == Reply::Held);
        assert(all(replies, Reply::Refused) ==> first == Reply::Refused);
    }
}

}

/// What `reply` changes for a batch at `stage`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        after(stage, out) == follows(stage, reply),
        forall|replies: Seq<Reply>| stands(replies) == stage
            ==> after(stage, out) == stands(#[trigger] replies.push(reply)),
))]
pub fn settle(stage: Stage, reply: Reply) -> Step {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|replies: Seq<Reply>| stands(replies) == stage implies
            stands(#[trigger] replies.push(reply)) == follows(stage, reply)
        by { one_more(replies, reply); }
    }
    match (stage, reply) {
        (Stage::Open { .. }, Reply::Held) => Step::Extend,
        (Stage::Open { empty: true }, Reply::Refused) => Step::Refuse,
        (Stage::Open { empty: false }, Reply::Refused) => Step::StopBehindHeld,
        (Stage::Open { .. }, Reply::Unknown) => Step::Stop,
        (Stage::Refused, Reply::Refused) => Step::Keep,
        (Stage::Refused, Reply::Held | Reply::Unknown) => Step::StopMixed,
        (Stage::Stopped, _) => Step::Keep,
    }
}

/// Where a held group lies against the prefix that ends before `next_at`.
pub enum Joins {
    /// It extends the prefix, and the next group begins at this position.
    Before(u64),
    /// It lies elsewhere, so a group between them is missing or read twice.
    Elsewhere,
    /// It ends at the last position. No group can follow it.
    Last,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Elsewhere <==> at != next_at,
        out is Last <==> at == next_at && end == u64::MAX,
        out matches Joins::Before(following) ==> following == end + 1,
))]
pub fn joins(next_at: u64, at: u64, end: u64) -> Joins {
    if at != next_at {
        Joins::Elsewhere
    } else if end == u64::MAX {
        Joins::Last
    } else {
        Joins::Before(end + 1)
    }
}
