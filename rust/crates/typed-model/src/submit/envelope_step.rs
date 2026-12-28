//! What a submission holds against its envelope: the charge of each guard and edit, and the plan that follows from them.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A batch is one indivisible Submit in every host.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SubmissionPlan {
    Inline,
    Exceeded,
}

/// What a prepared request may still do.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Admission {
    Retained,
    Inline { expects_versions: bool },
}

/// The encoded bytes of one guard. A recipe within them is charged to the whole operation.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum GuardCharge {
    Answer { bytes: usize, recipe: usize },
    Predicate { bytes: usize },
    Record { bytes: usize },
}

/// The recipes of the guards read so far: their bytes together.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Recipes {
    pub bytes: usize,
}

/// The erases of the edits read so far.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Terminal {
    pub count: usize,
    pub bytes: usize,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The sum, or the highest number where the sum is above it.
pub(crate) open spec fn sum(held: usize, more: usize) -> usize {
    if held + more > usize::MAX { usize::MAX } else { (held + more) as usize }
}

pub(crate) open spec fn rest(whole: usize, part: usize) -> usize {
    if whole > part { (whole - part) as usize } else { 0 }
}

pub(crate) open spec fn guard_fits(guard: GuardCharge, operation: usize, total: usize) -> bool {
    match guard {
        GuardCharge::Answer { bytes, recipe } => rest(bytes, recipe) <= operation,
        GuardCharge::Predicate { bytes } => bytes <= total,
        GuardCharge::Record { bytes } => bytes <= operation,
    }
}

pub(crate) open spec fn with_guard(held: Recipes, guard: GuardCharge) -> Recipes {
    match guard {
        GuardCharge::Answer { recipe, .. } => Recipes { bytes: sum(held.bytes, recipe) },
        _ => held,
    }
}

pub(crate) open spec fn with_edit(held: Terminal, erase: bool, bytes: usize) -> Terminal {
    if erase { Terminal { count: sum(held.count, 1), bytes: sum(held.bytes, bytes) } } else { held }
}

pub(crate) open spec fn admitted(plan: Option<SubmissionPlan>, expects_versions: bool) -> Option<Admission> {
    match plan {
        None => Some(Admission::Retained),
        Some(SubmissionPlan::Inline) => Some(Admission::Inline { expects_versions }),
        Some(SubmissionPlan::Exceeded) => None,
    }
}

pub(crate) open spec fn takes_fresh(admission: Admission, expects_versions: bool) -> bool {
    match admission {
        Admission::Retained => false,
        Admission::Inline { expects_versions: measured } => measured == expects_versions,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (guards <= max_guards && mutations <= max_mutations),
))]
pub(crate) fn records_fit(guards: usize, mutations: usize, max_guards: u32, max_mutations: u32) -> bool {
    guards <= max_guards as usize && mutations <= max_mutations as usize
}

/// What a request may do under `plan`. A retained one has no plan, and none that is exceeded may be sent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted(plan, expects_versions),
))]
pub(crate) fn admission(plan: Option<SubmissionPlan>, expects_versions: bool) -> Option<Admission> {
    match plan {
        None => Some(Admission::Retained),
        Some(SubmissionPlan::Inline) => Some(Admission::Inline { expects_versions }),
        Some(SubmissionPlan::Exceeded) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> takes_fresh(admission, expects_versions),
))]
pub(crate) fn admits_fresh(admission: Admission, expects_versions: bool) -> bool {
    match admission {
        Admission::Retained => false,
        Admission::Inline { expects_versions: measured } => measured == expects_versions,
    }
}

/// The bytes of an encoding. One that cannot be measured counts as the highest number, which no envelope holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match encoded {
        Some(bytes) => if bytes <= usize::MAX { bytes as int } else { usize::MAX as int },
        None => usize::MAX as int,
    },
))]
pub(crate) fn measured(encoded: Option<u64>) -> usize {
    match encoded {
        Some(bytes) => if bytes <= usize::MAX as u64 { bytes as usize } else { usize::MAX },
        None => usize::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sum(held, more)))]
pub(crate) fn joined(held: usize, more: usize) -> usize {
    if more > usize::MAX - held { usize::MAX } else { held + more }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == rest(whole, part)))]
pub(crate) fn remaining(whole: usize, part: usize) -> usize {
    if whole > part { whole - part } else { 0 }
}

/// Charges one more guard. `None` where it alone is above its allowance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if guard_fits(guard, operation, total) { Some(with_guard(held, guard)) } else { None },
))]
pub(crate) fn take_guard(held: Recipes, guard: GuardCharge, operation: usize, total: usize) -> Option<Recipes> {
    match guard {
        GuardCharge::Answer { bytes, recipe } => {
            if remaining(bytes, recipe) > operation { return None; }
            Some(Recipes { bytes: joined(held.bytes, recipe) })
        }
        GuardCharge::Predicate { bytes } => if bytes > total { None } else { Some(held) },
        GuardCharge::Record { bytes } => if bytes > operation { None } else { Some(held) },
    }
}

/// Charges one more edit. `None` where it alone is above its allowance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes <= operation { Some(with_edit(held, erase, bytes)) } else { None },
))]
pub(crate) fn take_edit(held: Terminal, erase: bool, bytes: usize, operation: usize) -> Option<Terminal> {
    if bytes > operation {
        None
    } else if erase {
        Some(Terminal { count: joined(held.count, 1), bytes: joined(held.bytes, bytes) })
    } else {
        Some(held)
    }
}

/// The erases share one part. The recipes share a separate allowance of the same size.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (erases.count <= max_mutations && erases.bytes <= total && recipes.bytes <= total),
))]
pub(crate) fn part_charges_fit(erases: Terminal, recipes: Recipes, max_mutations: u32, total: usize) -> bool {
    erases.count <= max_mutations as usize && erases.bytes <= total && recipes.bytes <= total
}

/// After record and part admission, deduct only the recipe payload from the encoded request.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Inline <==> (recipes.bytes <= total && rest(whole, recipes.bytes) <= total),
))]
pub(crate) fn whole_plan(recipes: Recipes, whole: usize, total: usize) -> SubmissionPlan {
    if recipes.bytes <= total && remaining(whole, recipes.bytes) <= total {
        SubmissionPlan::Inline
    } else {
        SubmissionPlan::Exceeded
    }
}
