//! What a submission holds against its envelope: the charge of each guard and edit, and the plan that follows from them.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A terminal part is indivisible. A staged decision cannot carry a structural
/// epoch premise. An inline erase that exceeds its allowance cannot be split.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SubmissionPlan {
    Inline,
    Staged,
    Exceeded,
}

/// What a prepared request may still do.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Admission {
    Retained,
    Inline { expects_epochs: bool },
    Staged,
}

/// The encoded bytes of one guard. A recipe within them is charged to the whole operation.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum GuardCharge {
    Answer { bytes: usize, recipe: usize },
    Predicate { bytes: usize },
    Record { bytes: usize },
}

/// The recipes of the guards read so far: their bytes together, and the largest guard that carries one.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Recipes {
    pub(crate) bytes: usize,
    pub(crate) largest: usize,
}

/// The erases of the edits read so far.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Terminal {
    pub(crate) count: usize,
    pub(crate) bytes: usize,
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

pub(crate) open spec fn larger(one: usize, other: usize) -> usize {
    if one < other { other } else { one }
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
        GuardCharge::Answer { bytes, recipe } => Recipes { bytes: sum(held.bytes, recipe), largest: larger(held.largest, bytes) },
        _ => held,
    }
}

pub(crate) open spec fn with_edit(held: Terminal, erase: bool, bytes: usize) -> Terminal {
    if erase { Terminal { count: sum(held.count, 1), bytes: sum(held.bytes, bytes) } } else { held }
}

/// A plan that cannot be inline. Only one without an epoch premise can be staged.
pub(crate) open spec fn beyond_inline(indivisible: bool) -> SubmissionPlan {
    if indivisible { SubmissionPlan::Exceeded } else { SubmissionPlan::Staged }
}

pub(crate) open spec fn first_plan(guards: usize, limit: u32, mixed_erase: bool, repartition: bool, expects_epochs: bool) -> SubmissionPlan {
    if mixed_erase || repartition || guards > limit { beyond_inline(expects_epochs) } else { SubmissionPlan::Inline }
}

pub(crate) open spec fn admitted(plan: Option<SubmissionPlan>, expects_epochs: bool) -> Option<Admission> {
    match plan {
        None => Some(Admission::Retained),
        Some(SubmissionPlan::Inline) => Some(Admission::Inline { expects_epochs }),
        Some(SubmissionPlan::Staged) => Some(Admission::Staged),
        Some(SubmissionPlan::Exceeded) => None,
    }
}

pub(crate) open spec fn takes_fresh(admission: Admission, expects_epochs: bool) -> bool {
    match admission {
        Admission::Retained => false,
        Admission::Inline { expects_epochs: measured } => measured == expects_epochs,
        Admission::Staged => !expects_epochs,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (guards <= max_guards && mutations <= max_mutations),
))]
pub(crate) fn records_fit(guards: usize, mutations: usize, max_guards: u32, max_mutations: u32) -> bool {
    guards <= max_guards as usize && mutations <= max_mutations as usize
}

/// A cheap routing decision before encoding. An inline candidate must
/// still pass its codec's exact measurement before the first send.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == first_plan(guards, max_guards, mixed_erase, repartition, expects_epochs),
))]
pub(crate) fn candidate(guards: usize, max_guards: u32, mixed_erase: bool, repartition: bool, expects_epochs: bool) -> SubmissionPlan {
    if mixed_erase || repartition || guards > max_guards as usize {
        if expects_epochs { SubmissionPlan::Exceeded } else { SubmissionPlan::Staged }
    } else {
        SubmissionPlan::Inline
    }
}

/// The plan after the whole request was measured. `within` says that an inline request fits its envelope.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if plan is Inline && !within { beyond_inline(erases || expects_epochs) } else { plan },
))]
pub(crate) fn settled(plan: SubmissionPlan, within: bool, erases: bool, expects_epochs: bool) -> SubmissionPlan {
    match plan {
        SubmissionPlan::Inline if !within => {
            if erases || expects_epochs { SubmissionPlan::Exceeded } else { SubmissionPlan::Staged }
        }
        _ => plan,
    }
}

/// What a request may do under `plan`. A retained one has no plan, and none that is exceeded may be sent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted(plan, expects_epochs),
))]
pub(crate) fn admission(plan: Option<SubmissionPlan>, expects_epochs: bool) -> Option<Admission> {
    match plan {
        None => Some(Admission::Retained),
        Some(SubmissionPlan::Inline) => Some(Admission::Inline { expects_epochs }),
        Some(SubmissionPlan::Staged) => Some(Admission::Staged),
        Some(SubmissionPlan::Exceeded) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> takes_fresh(admission, expects_epochs),
))]
pub(crate) fn admits_fresh(admission: Admission, expects_epochs: bool) -> bool {
    match admission {
        Admission::Retained => false,
        Admission::Inline { expects_epochs: measured } => measured == expects_epochs,
        Admission::Staged => !expects_epochs,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admission is Staged))]
pub(crate) fn is_staged(admission: Admission) -> bool {
    matches!(admission, Admission::Staged)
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
            let largest = if held.largest < bytes { bytes } else { held.largest };
            Some(Recipes { bytes: joined(held.bytes, recipe), largest })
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

/// Whether the erases fit the one part that they must share.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (erases.count <= max_mutations && erases.bytes <= total),
))]
pub(crate) fn terminal_fits(erases: Terminal, max_mutations: u32, total: usize) -> bool {
    erases.count <= max_mutations as usize && erases.bytes <= total
}

/// Whether the request fits one envelope. Its recipes have an allowance of their own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (records_fit && recipes <= total && rest(whole, recipes) <= total),
))]
pub(crate) fn whole_fits(records_fit: bool, recipes: usize, whole: usize, total: usize) -> bool {
    records_fit && recipes <= total && remaining(whole, recipes) <= total
}

/// Whether a staged request can be published in parts. A recipe guard is one operation, and so is a condition that is
/// no list of guards, given as its entries and its bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> largest <= operation && match condition {
        Some(held) => held.0 <= max_mutations && held.1 <= operation,
        None => true,
    },
))]
pub(crate) fn staged_fits(largest: usize, condition: Option<(usize, usize)>, operation: usize, max_mutations: u32) -> bool {
    largest <= operation && match condition {
        Some((entries, bytes)) => entries <= max_mutations as usize && bytes <= operation,
        None => true,
    }
}
