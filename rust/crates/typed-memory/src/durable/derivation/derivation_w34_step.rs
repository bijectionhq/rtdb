//! Which image a derivation may publish, when it retires, and what one visit or one route changes in the registry.
//!
//! `verification/verus/w34_c01_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a journal holds for a derivation, seen from the source tip that its caller expects.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Held {
    Vacant,
    Active { expected: bool, position: u64 },
    Retired { expected: bool },
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Retire {
    /// The same retirement is on record.
    Standing,
    Write,
    Refuse,
}

/// The phase of an obligation, without its evidence.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stage {
    Bound,
    Prepared,
    Published,
    Retired,
}

/// What a repeated registration changes.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Rebind {
    Relocate,
    /// The observed destination settles the publication that was prepared.
    Settle,
    Keep,
    Refuse,
}

/// How a visited destination compares with the obligation that it answers for.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Arrival {
    Admitted,
    WrongBirth,
    UnexpectedHead,
}

/// What a visit says of its destination.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Answer {
    Live,
    Deferred { length: usize },
    Retired,
    /// A derivation that has not been reconciled itself.
    Nested,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Resolve {
    Settle,
    /// No publication is prepared.
    Keep,
    Refuse,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A tip goes on from a held one: the same source, no dependency lost, and a later position.
pub(super) open spec fn later(same_source: bool, covers: bool, held: u64, at: u64) -> bool {
    same_source && covers && held < at
}

/// The bytes of a checkpoint: its tag, the length of the registration, the registration and the image.
pub(super) open spec fn framed(registration: int, image: int) -> int { 16 + registration + image }

/// A route of a registration has a size that every reader of the index takes.
pub(super) open spec fn routable(length: int) -> bool { 0 < length <= 16_384 }

/// What an obligation may still add to the index: its other phase and time, and the rest of a full cursor.
pub(super) open spec fn reserve(progress: int) -> int {
    if progress <= 1024 { 128 + 1024 - progress } else { 128 }
}

/// The index with all its reserves, and the entry of the queue, stays within `most`.
pub(super) open spec fn roomy(used: int, reserved: int, most: int) -> bool { used + reserved + 64 <= most }

/// A publication starts at the generation that the registry holds, which has a successor.
pub(super) open spec fn preparable(admitted: bool, held: u64, generation: u64, retired: bool) -> bool {
    admitted && held == generation && generation < u64::MAX && !retired
}

}

/// Whether `at` is the tip after the one `held`, of the same source, over at least the same dependencies.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> later(same_source, covers, held, at)))]
pub(super) fn extends(same_source: bool, covers: bool, held: u64, at: u64) -> bool {
    same_source && covers && at > held
}

/// Whether a journal takes the next image. `extended` says whether the tip goes on from the active one that its caller named,
/// and is none where nothing is active. There a caller that names a predecessor is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    extended is None ==> out == !named,
    extended matches Some(extended) ==> out == (named && extended),
))]
pub(super) fn takes_image(extended: Option<bool>, named: bool) -> bool {
    match extended {
        Some(extended) => named && extended,
        None => !named,
    }
}

/// The bytes of a checkpoint, or `None` for one longer than `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> framed(registration as int, image as int) <= most,
    out matches Some(bytes) ==> bytes == framed(registration as int, image as int),
))]
pub(super) fn checkpoint_bytes(registration: usize, image: usize, most: usize) -> Option<usize> {
    if most < 16 || most - 16 < registration || most - 16 - registration < image {
        None
    } else {
        Some(16 + registration + image)
    }
}

/// What a retirement at `at` does. Only the active tip that the caller expects retires, and no earlier than its position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Standing <==> held == (Held::Retired { expected: true }),
    out is Write <==> (held matches Held::Active { expected, position } && expected && position <= at),
))]
pub(super) fn retire_step(held: Held, at: u64) -> Retire {
    match held {
        Held::Retired { expected } => if expected { Retire::Standing } else { Retire::Refuse },
        Held::Active { expected, position } => if expected && position <= at { Retire::Write } else { Retire::Refuse },
        Held::Vacant => Retire::Refuse,
    }
}

/// Whether the index takes a route of `length` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> routable(length as int)))]
pub(super) fn route_fits(length: usize) -> bool {
    length != 0 && length <= 16_384
}

/// The time of the last visit under a new coverage. Only a retired destination owes no other visit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    retired ==> out == visited,
    !retired ==> out is None,
))]
pub(super) fn kept_visit(retired: bool, visited: Option<u64>) -> Option<u64> {
    if retired { visited } else { None }
}

/// What a registration changes in the obligation that its destination has. `moved` is none for one that names no former place,
/// and says otherwise whether the obligation stands there and leaves it. `same_place` says whether it is registered as before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Relocate <==> moved == Some(true) && (stage is Bound || stage is Published),
    out is Settle <==> moved is None && same_place && stage is Prepared,
    out is Keep <==> moved is None && same_place && (stage is Bound || stage is Published),
))]
pub(super) fn rebind(stage: Stage, moved: Option<bool>, same_place: bool) -> Rebind {
    let stands = match moved {
        Some(moved) => moved,
        None => same_place,
    };
    if !stands { return Rebind::Refuse; }
    match stage {
        Stage::Retired => Rebind::Refuse,
        Stage::Prepared => if moved.is_none() { Rebind::Settle } else { Rebind::Refuse },
        Stage::Bound | Stage::Published => if moved.is_none() { Rebind::Keep } else { Rebind::Relocate },
    }
}

/// Whether a destination without an obligation gets one: the index has room for a route, and the destination is new and empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count < most && !moved && !populated))]
pub(super) fn may_enroll(count: usize, most: usize, moved: bool, populated: bool) -> bool {
    count < most && !moved && !populated
}

/// The bytes that the index keeps free for an obligation whose cursor has `progress` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reserve(progress as int)))]
pub(super) fn entry_reserve(progress: usize) -> u64 {
    if progress <= 1024 { 128 + (1024 - progress) as u64 } else { 128 }
}

/// Whether an index of `used` bytes stays within `most` when every obligation in it grows by its reserve.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> roomy(used as int, reserved as int, most as int)))]
pub(super) fn leaves_room(used: u64, reserved: u64, most: u64) -> bool {
    most >= 64 && used <= most - 64 && reserved <= most - 64 - used
}

/// Whether a visit may answer for an obligation. A destination of another birth never does, whatever head it shows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is WrongBirth <==> !same_birth,
    out is Admitted <==> same_birth && admitted,
))]
pub(super) fn arrival(same_birth: bool, admitted: bool) -> Arrival {
    if !same_birth {
        Arrival::WrongBirth
    } else if admitted {
        Arrival::Admitted
    } else {
        Arrival::UnexpectedHead
    }
}

/// Whether the registry records an answer. An empty destination can only be live, and a deferral needs a cursor that fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    answer is Live ==> out,
    answer matches Answer::Deferred { length } ==> out == (populated && 0 < length <= 1024),
    answer is Retired ==> out == populated,
    answer is Nested ==> !out,
))]
pub(super) fn counts(answer: Answer, populated: bool) -> bool {
    match answer {
        Answer::Live => true,
        Answer::Deferred { length } => populated && length != 0 && length <= 1024,
        Answer::Retired => populated,
        Answer::Nested => false,
    }
}

/// Whether a publication over the destination at `generation` may be prepared.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> preparable(admitted, held, generation, retired)))]
pub(super) fn may_prepare(admitted: bool, held: u64, generation: u64, retired: bool) -> bool {
    admitted && !retired && held == generation && generation != u64::MAX
}

/// What an observed destination does to its obligation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refuse <==> !admitted || stage is Retired,
    out is Settle <==> admitted && stage is Prepared,
))]
pub(super) fn resolve_step(admitted: bool, stage: Stage) -> Resolve {
    if !admitted { return Resolve::Refuse; }
    match stage {
        Stage::Retired => Resolve::Refuse,
        Stage::Prepared => Resolve::Settle,
        Stage::Bound | Stage::Published => Resolve::Keep,
    }
}
