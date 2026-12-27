//! How a publication claim moves, which claims exclude one another, and which evidence settles a claim whose holder is fenced.
//!
//! `verification/verus/w37_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The phase of a delivery without its proposal.
#[derive(Clone, Copy)]
pub(super) enum Stage {
    Reading,
    Prepared,
    Rejected,
    Selected,
    Sending,
    Acknowledged,
}

/// An action without what it names.
#[derive(Clone, Copy)]
pub(super) enum Step {
    Prepare,
    Reject,
    Select,
    Send,
    Acknowledge,
}

/// What a claim holds. `proposed` says whether the delivery has a proposal.
#[derive(Clone, Copy)]
pub(super) enum Held {
    /// A change, an erase or a write.
    Direct,
    Captured,
    Delivery { stage: Stage, proposed: bool },
}

/// A verdict that selects no proposal.
#[derive(Clone, Copy)]
pub(super) enum Told {
    Excluded,
    Applied,
    Disclosed,
}

/// The receipt of the transport beside a selected proposal.
#[derive(Clone, Copy)]
pub(super) struct Transport {
    pub(super) delivered: bool,
    /// It is not empty, and not the primary receipt told a second time.
    pub(super) independent: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn next(stage: Stage, step: Step) -> Option<Stage> {
    match (stage, step) {
        (Stage::Reading, Step::Prepare) => Some(Stage::Prepared),
        (Stage::Prepared, Step::Reject) => Some(Stage::Rejected),
        (Stage::Prepared, Step::Select) => Some(Stage::Selected),
        (Stage::Reading, Step::Send) => Some(Stage::Sending),
        (Stage::Selected, Step::Send) => Some(Stage::Sending),
        (Stage::Sending, Step::Acknowledge) => Some(Stage::Acknowledged),
        _ => None,
    }
}

/// The answer may have left.
pub(super) open spec fn sent(stage: Stage) -> bool { stage is Sending || stage is Acknowledged }

/// A delivery at `stage` has taken `step`.
pub(super) open spec fn passed(step: Step, stage: Stage, proposed: bool) -> bool {
    match step {
        Step::Prepare => proposed,
        Step::Reject => stage is Rejected,
        Step::Select => stage is Selected || proposed && sent(stage),
        Step::Send => sent(stage),
        Step::Acknowledge => stage is Acknowledged,
    }
}

/// `None` stands for the whole domain.
pub open spec fn overlapping(one: Option<u16>, other: Option<u16>) -> bool {
    one is None || other is None || one == other
}

pub open spec fn has_room(revision: u64, whole: bool, full: bool) -> bool {
    revision < u64::MAX && !(whole && full)
}

pub open spec fn following(revision: u64) -> Option<u64> {
    if revision < u64::MAX { Some((revision + 1) as u64) } else { None }
}

pub(super) open spec fn settled(held: Held, told: Told) -> bool {
    match held {
        Held::Direct => told is Applied || told is Excluded,
        Held::Captured => told is Excluded,
        Held::Delivery { stage, proposed } => {
            ||| told is Excluded && (stage is Reading || stage is Prepared || stage is Rejected)
            ||| told is Excluded && stage is Sending && !proposed
            ||| told is Disclosed && sent(stage) && !proposed
        },
    }
}

pub(super) open spec fn disclosed(stage: Stage, transport: Option<Transport>) -> bool {
    match transport {
        None => stage is Prepared || stage is Selected,
        Some(receipt) => receipt.independent && (stage is Sending || stage is Acknowledged && receipt.delivered),
    }
}

/// `Some(true)` for an answer that was delivered, `Some(false)` for one that was withheld.
pub(super) open spec fn answer_of(held: Held, told: Told) -> Option<bool> {
    if told is Disclosed {
        Some(true)
    } else if told is Excluded && held == (Held::Delivery { stage: Stage::Sending, proposed: false }) {
        Some(false)
    } else {
        None
    }
}

}

/// Where `step` leads. `fits` says whether what it names is what the claim allows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if fits { next(stage, step) } else { None }))]
pub(super) fn moved(stage: Stage, step: Step, fits: bool) -> Option<Stage> {
    if !fits {
        return None;
    }
    match (stage, step) {
        (Stage::Reading, Step::Prepare) => Some(Stage::Prepared),
        (Stage::Prepared, Step::Reject) => Some(Stage::Rejected),
        (Stage::Prepared, Step::Select) => Some(Stage::Selected),
        (Stage::Reading | Stage::Selected, Step::Send) => Some(Stage::Sending),
        (Stage::Sending, Step::Acknowledge) => Some(Stage::Acknowledged),
        _ => None,
    }
}

/// Whether a delivery may end here. Its holder must first learn what became of a conditional write or of a sent answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> stage is Prepared || stage is Sending))]
pub(super) fn completes(stage: Stage) -> bool {
    match stage {
        Stage::Prepared | Stage::Sending => false,
        Stage::Reading | Stage::Rejected | Stage::Selected | Stage::Acknowledged => true,
    }
}

/// Whether a replay up to `stage` takes `step`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> passed(step, stage, proposed)))]
pub(super) fn takes(step: Step, stage: Stage, proposed: bool) -> bool {
    match (step, stage) {
        (Step::Prepare, _) => proposed,
        (Step::Reject, Stage::Rejected) | (Step::Select, Stage::Selected) => true,
        (Step::Select, Stage::Sending | Stage::Acknowledged) => proposed,
        (Step::Send, Stage::Sending | Stage::Acknowledged) | (Step::Acknowledge, Stage::Acknowledged) => true,
        _ => false,
    }
}

/// Whether a register can stand with this many groups, of which at most `most` are assigned. The first one holds the rest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named && open_first && 1 <= groups <= most + 1))]
pub(super) fn commissioned(named: bool, groups: usize, most: usize, open_first: bool) -> bool {
    named && open_first && groups > 0 && groups - 1 <= most
}

/// Whether a database joins its group. `fresh` says that no group had it, and `assigned` counts it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> fresh && assigned <= most))]
pub(super) fn assigns(fresh: bool, assigned: usize, most: usize) -> bool {
    fresh && assigned <= most
}

/// Whether two scopes share a group. `None` is the whole domain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> overlapping(one, other)))]
pub(super) fn overlaps(one: Option<u16>, other: Option<u16>) -> bool {
    match (one, other) {
        (Some(one), Some(other)) => one == other,
        _ => true,
    }
}

/// The group whose revision an epoch of `scope` states.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    scope matches Some(group) ==> out == group as usize,
    scope is None ==> out == 0,
))]
pub(super) fn register_index(scope: Option<u16>) -> usize {
    match scope {
        Some(group) => group as usize,
        None => 0,
    }
}

/// Whether a capture names all that a settlement will be checked against.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> epoch && authority && operation && destination))]
pub(super) fn names_target(epoch: bool, authority: bool, operation: bool, destination: bool) -> bool {
    epoch && authority && operation && destination
}

/// Whether nothing speaks against what the caller expects. `None` is a caller that expects nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> met == Some(false)))]
pub(super) fn agrees(met: Option<bool>) -> bool {
    match met {
        Some(met) => met,
        None => true,
    }
}

/// Whether a claim leaves room for the revision of its fenced resolution. `full` says that some group has the last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> has_room(revision, whole, full)))]
pub(super) fn leaves_room(revision: u64, whole: bool, full: bool) -> bool {
    revision != u64::MAX && !(whole && full)
}

/// The revision after this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == following(revision)))]
pub(super) fn raised(revision: u64) -> Option<u64> {
    if revision < u64::MAX { Some(revision + 1) } else { None }
}

/// Whether a verdict without a proposal settles what the claim holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> settled(held, told)))]
pub(super) fn settles(held: Held, told: Told) -> bool {
    match (held, told) {
        (Held::Direct, Told::Applied | Told::Excluded) | (Held::Captured, Told::Excluded) => true,
        (Held::Delivery { stage, proposed }, Told::Excluded) => match stage {
            Stage::Reading | Stage::Prepared | Stage::Rejected => true,
            Stage::Sending => !proposed,
            Stage::Selected | Stage::Acknowledged => false,
        },
        (Held::Delivery { stage, proposed }, Told::Disclosed) => match stage {
            Stage::Sending | Stage::Acknowledged => !proposed,
            Stage::Reading | Stage::Prepared | Stage::Rejected | Stage::Selected => false,
        },
        _ => false,
    }
}

/// Whether the transport attests the effect that a selected proposal at `stage` can have had.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> disclosed(stage, transport)))]
pub(super) fn discloses(stage: Stage, transport: Option<Transport>) -> bool {
    match (stage, transport) {
        (Stage::Prepared | Stage::Selected, None) => true,
        (Stage::Sending, Some(receipt)) => receipt.independent,
        (Stage::Acknowledged, Some(receipt)) => receipt.independent && receipt.delivered,
        _ => false,
    }
}

/// Whether the primary receipt says that an unchanged answer was delivered. `None` where it says nothing of an answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == answer_of(held, told)))]
pub(super) fn answered(held: Held, told: Told) -> Option<bool> {
    match (held, told) {
        (_, Told::Disclosed) => Some(true),
        (Held::Delivery { stage: Stage::Sending, proposed: false }, Told::Excluded) => Some(false),
        _ => None,
    }
}
