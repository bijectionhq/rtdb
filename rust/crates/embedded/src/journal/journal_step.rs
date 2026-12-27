//! Which installation a journal belongs to, and how the position of an unanswered write stands after a reopening.
//!
//! `verification/verus/w32_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a journal is registered as. Each of them derives its installations in a domain of its own.
#[derive(Clone, Copy)]
pub(super) enum Registration {
    Family,
    Installation,
    Attachment,
    Simulation,
}

/// How an expected write stands in the generation that was recovered.
pub(super) enum Standing {
    /// The evidence for an exact retry is gone.
    Retired,
    Held,
    Excluded,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn domain_of(registration: Registration) -> int {
    match registration {
        Registration::Family => 2,
        Registration::Installation => 3,
        Registration::Attachment => 4,
        Registration::Simulation => 5,
    }
}

/// How a checkpoint through `at` stands beside a root through `through`, whose image is the expected one if `same_image`.
pub(super) open spec fn checkpoint_stands(at: u64, through: u64, same_image: bool) -> Standing {
    if at > through {
        Standing::Excluded
    } else if at == through && same_image {
        Standing::Held
    } else {
        Standing::Retired
    }
}

}

/// The byte that keeps the installations of one registration apart from those of every other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == domain_of(registration)))]
pub(super) fn domain(registration: Registration) -> u8 {
    match registration {
        Registration::Family => 2,
        Registration::Installation => 3,
        Registration::Attachment => 4,
        Registration::Simulation => 5,
    }
}

/// Whether a journal keeps competing caches of its installation out by a lock file.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (registration is Family || registration is Simulation),
))]
pub(super) fn excludes_caches(registration: Registration) -> bool {
    match registration {
        Registration::Installation | Registration::Attachment => true,
        Registration::Family | Registration::Simulation => false,
    }
}

/// Whether an image fits into one object of the local log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> bytes > limit))]
pub(super) fn image_fits(bytes: usize, limit: usize) -> bool {
    bytes <= limit
}

/// Whether an expectation names this store: the same installation, and the same incarnation of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!installation || !incarnation)))]
pub(super) fn names_store(installation: bool, incarnation: bool) -> bool {
    installation && incarnation
}

/// Whether a checkpoint through `through` already covers the decision at `at`, and with it the receipt of the decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> at > through))]
pub(super) fn is_covered(at: u64, through: u64) -> bool {
    at <= through
}

/// How a decision stands whose receipt was looked for in the log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Held <==> found,
    out is Excluded <==> !found,
))]
pub(super) fn decision_standing(found: bool) -> Standing {
    if found { Standing::Held } else { Standing::Excluded }
}

/// Whether the image of the root says anything about a checkpoint through `at`. Another checkpoint may cover the same prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (at < through || at > through)))]
pub(super) fn compares_image(at: u64, through: u64) -> bool {
    at == through
}

/// How a checkpoint through `at` stands beside the root through `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == checkpoint_stands(at, through, same_image)))]
pub(super) fn checkpoint_standing(at: u64, through: u64, same_image: bool) -> Standing {
    if at > through {
        Standing::Excluded
    } else if at == through && same_image {
        Standing::Held
    } else {
        Standing::Retired
    }
}

/// Whether the decision at `next` is the one right after `previous`. Nothing follows the last ordinal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> next == previous + 1))]
pub(super) fn follows(previous: u64, next: u64) -> bool {
    previous < u64::MAX && next == previous + 1
}
