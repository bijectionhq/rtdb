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

#[cfg(verus_keep_ghost)]
verus! {
    /// The valid slices of one version from the lowest up, each with the system time that closed it.
    pub open spec fn ascending(cells: Seq<(i64, i64, i64)>) -> bool {
        forall|i: int, j: int| 0 <= i < j < cells.len() ==> (#[trigger] cells[i]).1 <= (#[trigger] cells[j]).0
    }

    /// No cell can be current at a valid and a system time that both reach `date` (Lean `RTDB.Read.DatedFile.Bounds`).
    pub open spec fn bounds(date: i64, cells: Seq<(i64, i64, i64)>) -> bool {
        forall|i: int| 0 <= i < cells.len() ==>
            last_possible_coordinate((#[trigger] cells[i]).1, cells[i].2) <= date
    }
}

/// The last coordinate at which one of `count` ascending cells can be current. It reads them from the last down, and a
/// cell that starts at or below what it has cannot be passed by an earlier one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(cells): Ghost<Seq<(i64, i64, i64)>>
    requires
        cells.len() == count,
        ascending(cells),
        forall|i: usize| i < count ==> #[trigger] cell.requires((i,)),
        forall|i: usize, r: (i64, i64, i64)| #[trigger] cell.ensures((i,), r) ==> r == cells[i as int],
    ensures
        bounds(out, cells),
        out == i64::MIN || exists|i: int| 0 <= i < cells.len()
            && last_possible_coordinate((#[trigger] cells[i]).1, cells[i].2) == out,
))]
pub(crate) fn recency<F: Fn(usize) -> (i64, i64, i64)>(count: usize, cell: F) -> i64 {
    let mut best = i64::MIN;
    let mut left = count;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left <= count == cells.len(),
            ascending(cells),
            forall|i: usize| i < count ==> #[trigger] cell.requires((i,)),
            forall|i: usize, r: (i64, i64, i64)| #[trigger] cell.ensures((i,), r) ==> r == cells[i as int],
            forall|i: int| left <= i < cells.len() ==>
                last_possible_coordinate((#[trigger] cells[i]).1, cells[i].2) <= best,
            best == i64::MIN || exists|i: int| left <= i < cells.len()
                && last_possible_coordinate((#[trigger] cells[i]).1, cells[i].2) == best,
        decreases left,
    ))]
    while left > 0 {
        left -= 1;
        let (valid_from, valid_to, system_to) = cell(left);
        let (bound, finished) = recency_step(best, valid_from, valid_to, system_to);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert((valid_from, valid_to, system_to) == cells[left as int]);
            assert forall|i: int| finished && 0 <= i < left implies
                last_possible_coordinate((#[trigger] cells[i]).1, cells[i].2) <= bound by {
                assert(cells[i].1 <= cells[left as int].0);
            }
        }
        best = bound;
        if finished { return best; }
    }
    best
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

#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, Eq, PartialEq))]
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

#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, Eq, PartialEq))]
pub(super) enum Horizon {
    Genesis { seen: Option<i64> },
    Applied { cut: i64, seen: i64 },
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
