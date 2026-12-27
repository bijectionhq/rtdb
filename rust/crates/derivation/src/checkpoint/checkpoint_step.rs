//! Which image a journal accepts and when that image can retire.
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

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn retires(held: Held, at: u64) -> bool {
    held matches Held::Active { expected, position } && expected && position <= at
}

pub(super) open spec fn standing(held: Held) -> bool {
    held == (Held::Retired { expected: true })
}

/// A tip goes on from a held one: the same source, no dependency lost, and a later position.
pub(super) open spec fn later(same_source: bool, covers: bool, held: u64, at: u64) -> bool {
    same_source && covers && held < at
}

/// The bytes of a checkpoint: its tag, the length of the registration, the registration and the image.
pub(super) open spec fn framed(registration: int, image: int) -> int { 16 + registration + image }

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
    out is Standing <==> standing(held),
    out is Write <==> retires(held, at),
))]
pub(super) fn retire_step(held: Held, at: u64) -> Retire {
    match held {
        Held::Retired { expected } => if expected { Retire::Standing } else { Retire::Refuse },
        Held::Active { expected, position } => if expected && position <= at { Retire::Write } else { Retire::Refuse },
        Held::Vacant => Retire::Refuse,
    }
}
