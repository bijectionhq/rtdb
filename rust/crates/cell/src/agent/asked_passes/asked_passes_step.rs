//! Which maintenance passes exclude each other, and how long a failure that nobody heard is kept.
//!
//! `verification/verus/w24_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The work that a due asks for, without what it names.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Asked {
    Pass,
    ActivateIndex,
    FinishErase,
    DamagedRoot,
    PruneHistory,
    HoldLease,
    RowExpiry,
}

/// What may not run twice at once for a database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Slot {
    /// The passes that run catalog jobs. They share one cancellation of the seat.
    Jobs,
    FinishErase,
    DamagedRoot,
    PruneHistory,
    HoldLease,
    RowExpiry,
}

/// The kind of the due that asks for a work.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum AskedBy {
    Maintenance,
    IndexActivation,
    FinishErase,
    Collect,
    Awake,
    RowExpiry,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The works that run catalog jobs, and so would cancel each other's.
pub(crate) open spec fn runs_jobs(asked: Asked) -> bool { asked is Pass || asked is ActivateIndex }

pub(crate) open spec fn slot(asked: Asked) -> Slot {
    match asked {
        Asked::Pass | Asked::ActivateIndex => Slot::Jobs,
        Asked::FinishErase => Slot::FinishErase,
        Asked::DamagedRoot => Slot::DamagedRoot,
        Asked::PruneHistory => Slot::PruneHistory,
        Asked::HoldLease => Slot::HoldLease,
        Asked::RowExpiry => Slot::RowExpiry,
    }
}

pub(crate) open spec fn asker(asked: Asked) -> AskedBy {
    match asked {
        Asked::Pass => AskedBy::Maintenance,
        Asked::ActivateIndex => AskedBy::IndexActivation,
        Asked::FinishErase => AskedBy::FinishErase,
        Asked::DamagedRoot | Asked::PruneHistory => AskedBy::Collect,
        Asked::HoldLease => AskedBy::Awake,
        Asked::RowExpiry => AskedBy::RowExpiry,
    }
}

/// `age` is `None` for a pass that runs.
pub open spec fn kept(age: Option<u128>, limit: u128) -> bool {
    match age { Some(age) => age < limit, None => true }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == slot(asked), out is Jobs <==> runs_jobs(asked),
))]
pub(crate) fn slot_of(asked: Asked) -> Slot {
    match asked {
        Asked::Pass | Asked::ActivateIndex => Slot::Jobs,
        Asked::FinishErase => Slot::FinishErase,
        Asked::DamagedRoot => Slot::DamagedRoot,
        Asked::PruneHistory => Slot::PruneHistory,
        Asked::HoldLease => Slot::HoldLease,
        Asked::RowExpiry => Slot::RowExpiry,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == asker(asked)))]
pub(crate) fn asker_of(asked: Asked) -> AskedBy {
    match asked {
        Asked::Pass => AskedBy::Maintenance,
        Asked::ActivateIndex => AskedBy::IndexActivation,
        Asked::FinishErase => AskedBy::FinishErase,
        Asked::DamagedRoot | Asked::PruneHistory => AskedBy::Collect,
        Asked::HoldLease => AskedBy::Awake,
        Asked::RowExpiry => AskedBy::RowExpiry,
    }
}

/// Whether a failure is recent enough to tell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> age < limit))]
pub(crate) fn is_recent(age: u128, limit: u128) -> bool { age < limit }

/// Whether a pass stays remembered. `age` is that of its failure, and `None` while it runs: a running pass is never forgotten,
/// however long it takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> kept(age, limit)))]
pub(crate) fn stays(age: Option<u128>, limit: u128) -> bool {
    match age {
        Some(age) => is_recent(age, limit),
        None => true,
    }
}

/// Whether a local pass may begin. `running` tells of the last pass, and is `None` where none is remembered. An unheard failure
/// does not hold a local pass up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> running != Some(true)))]
pub(crate) fn admits_local(running: Option<bool>) -> bool {
    match running {
        Some(running) => !running,
        None => true,
    }
}

/// Whether the asker that heard its answer takes a remembered failure away. `same` says that the failure is of its own work,
/// and is `None` where no failure is remembered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same == Some(true)))]
pub(crate) fn was_heard(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => false,
    }
}

/// Whether an answer after `answered` seconds leaves its asker at least as long again of the `question` seconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> answered + answered <= question))]
pub(crate) const fn answers_in_time(answered: u64, question: u64) -> bool { answered <= question / 2 }
