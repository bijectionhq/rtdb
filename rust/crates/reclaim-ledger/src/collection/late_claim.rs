//! What becomes of a claim that stands after the disposal of its database swept its names, and what the pass over those claims
//! may say in the end. Verus area `late_claim`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Who wrote the claim, as far as it matters here.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum By {
    /// The cut-off writer, or a rewrite of it.
    Writer,
    EraseJob,
    LogTail,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Step {
    /// The claim goes, and nothing has to be destroyed for it.
    Release,
    /// The claim stays, and with it the keyring that it names.
    Keep,
    /// The claim goes once its keyring is destroyed.
    Destroy,
}

/// How a pass ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Told {
    /// Something could not be asked or destroyed. The next pass goes on.
    Again,
    /// Every key but those of damaged objects is destroyed.
    Damaged,
    Destroyed,
}

/// `ringed` says that the claim names a keyring, and `erases_ended` that no erase job can store under a claim of its own any more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Destroy <==> by is Writer && ringed,
        out is Keep <==> by is EraseJob && !erases_ended,
))]
pub(super) fn step(by: By, ringed: bool, erases_ended: bool) -> Step {
    match by {
        By::Writer => if ringed { Step::Destroy } else { Step::Release },
        By::EraseJob => if erases_ended { Step::Release } else { Step::Keep },
        By::LogTail => Step::Release,
    }
}

/// `failed` says that one key at least was not settled, and `damaged` that one is damaged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Destroyed <==> !failed && !damaged, out is Again <==> failed,
))]
pub(super) fn told(failed: bool, damaged: bool) -> Told {
    match (failed, damaged) {
        (true, _) => Told::Again,
        (false, true) => Told::Damaged,
        (false, false) => Told::Destroyed,
    }
}
