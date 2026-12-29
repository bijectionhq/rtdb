#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!already_erased && (erase || (match system_upper {
            Some(upper) => system_from < upper,
            None => true,
        }))),
))]
pub(crate) fn applies(already_erased: bool, erase: bool, system_from: i64, system_upper: Option<i64>) -> bool {
    !already_erased && (erase || match system_upper {
        Some(upper) => system_from < upper,
        None => true,
    })
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn last_possible_coordinate(valid_to: i64, system_to: i64) -> i64 {
        if valid_to < system_to { valid_to } else { system_to }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 >= previous,
        out.0 >= last_possible_coordinate(valid_to, system_to),
        out.0 == previous || out.0 == last_possible_coordinate(valid_to, system_to),
        out.1 == (out.0 >= valid_from),
))]
pub(crate) fn recency_step(previous: i64, valid_from: i64, valid_to: i64, system_to: i64) -> (i64, bool) {
    let bound = if valid_to < system_to { valid_to } else { system_to };
    let best = if previous > bound { previous } else { bound };
    (best, best >= valid_from)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if erase { Some(true) } else {
        match original {
            Some(position) => Some(position <= through),
            None => None,
        }
    }),
))]
#[allow(clippy::manual_map)] // Verus postcondition needs the explicit match.
pub(crate) fn position_visible(original: Option<i64>, through: i64, erase: bool) -> Option<bool> {
    if erase { return Some(true); }
    match original {
        Some(event) => Some(event <= through),
        None => None,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Admission {
    Skip,
    Apply,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Apply) == (time <= seen && !already_erased && (erase || (time <= cut && time < cap))),
        (out is Skip) == !(time <= seen && !already_erased && (erase || (time <= cut && time < cap))),
))]
pub(crate) fn admit(
    time: i64,
    erase: bool,
    cut: i64,
    seen: i64,
    cap: i64,
    already_erased: bool,
) -> Admission {
    if time > seen || already_erased {
        Admission::Skip
    } else if erase {
        Admission::Apply
    } else if time > cut || time >= cap {
        Admission::Skip
    } else {
        Admission::Apply
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Apply) == (erase && (seen matches Some(head) && time <= head)),
        (out is Skip) == !(erase && (seen matches Some(head) && time <= head)),
))]
pub(crate) fn admit_genesis(time: i64, erase: bool, seen: Option<i64>) -> Admission {
    if erase && matches!(seen, Some(head) if time <= head) {
        Admission::Apply
    } else {
        Admission::Skip
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Horizon {
    Genesis { seen: Option<i64> },
    Applied { cut: i64, seen: i64 },
}

/// The open endpoint cannot be a captured admission head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> seen != Some(i64::MAX),
    out matches Some(h) ==> h == (Horizon::Genesis { seen }),
))]
pub(super) fn genesis(seen: Option<i64>) -> Option<Horizon> {
    match seen {
        Some(i64::MAX) => None,
        _ => Some(Horizon::Genesis { seen }),
    }
}

/// Genesis retains the admission head for erasures without acquiring a data cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match horizon {
        Horizon::Genesis { seen } => (None, seen),
        Horizon::Applied { cut, seen } => (Some(cut), Some(seen)),
    }),
))]
pub(super) fn coordinates(horizon: Horizon) -> (Option<i64>, Option<i64>) {
    match horizon {
        Horizon::Genesis { seen: head } => (None, head),
        Horizon::Applied { cut, seen } => (Some(cut), Some(seen)),
    }
}

/// Dispatch on the captured horizon itself. Genesis has no ordinary history,
/// even if the admission head is the first representable timestamp.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Apply) == (match horizon {
        Horizon::Genesis { seen } => erase && (seen matches Some(head) && time <= head),
        Horizon::Applied { cut, seen } =>
            time <= seen && !already_erased && (erase || (time <= cut && time < cap)),
    }),
))]
pub(super) fn admit_at(
    horizon: Horizon, cap: i64, time: i64, erase: bool, already_erased: bool,
) -> Admission {
    match horizon {
        Horizon::Genesis { seen } => admit_genesis(time, erase, seen),
        Horizon::Applied { cut, seen } => admit(time, erase, cut, seen, cap, already_erased),
    }
}
