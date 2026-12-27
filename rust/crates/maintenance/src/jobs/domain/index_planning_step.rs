//! Stage retirement decisions and bounded cold section planning.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn settled(applied: bool, already: bool) -> bool {
    applied || already
}

pub open spec fn retry(result: Option<bool>) -> bool {
    result == Some(false)
}

pub open spec fn pass_size(manifests: usize) -> usize {
    if manifests <= 4 { manifests } else { 4 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> settled(applied, already),
))]
pub(crate) fn retirement_settled(applied: bool, already: bool) -> bool {
    already || applied
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> retry(result),
))]
pub(crate) fn retry_retirement(result: Option<bool>) -> bool {
    matches!(result, Some(false))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !has_index,
))]
pub(crate) fn skip_discovery(has_index: bool) -> bool {
    !has_index
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if detached { Some(name) } else { None },
))]
pub(crate) fn retire_name<T>(detached: bool, name: T) -> Option<T> {
    if detached { Some(name) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> names > 0,
))]
pub(crate) fn publish_retirement(names: usize) -> bool {
    names != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match last { Some(version) => version, None => 0 },
))]
pub(crate) fn erase_floor(last: Option<u64>) -> u64 {
    match last { None => 0, Some(version) => version }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 4,
))]
pub(crate) fn cold_budget() -> usize {
    4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == pass_size(manifests), out <= manifests, out <= 4,
))]
pub(crate) fn cold_limit(manifests: usize) -> usize {
    if manifests < cold_budget() { manifests } else { cold_budget() }
}

/// Either store can have work even when its peer is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (current || cold),
))]
pub(crate) fn plan_table(current: bool, cold: bool) -> bool {
    current || cold
}

/// A failure naming a row is final. Only a failure of the build itself counts toward the unbuilt alert.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match failure {
        Some((code, false)) => Some(code),
        _ => None,
    },
))]
pub(crate) fn unbuilt_code<T>(failure: Option<(T, bool)>) -> Option<T> {
    match failure {
        Some((code, has_row)) => if has_row { None } else { Some(code) },
        None => None,
    }
}

/// Only a successful plan with no section requests clears the table's outstanding failure.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match *sections {
        Ok(requests) => requests@.len() > 0,
        Err(_) => true,
    },
))]
pub(crate) fn still_owing<T, E>(sections: &Result<Vec<T>, E>) -> bool {
    match sections {
        Ok(requests) => !requests.is_empty(),
        Err(_) => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_cold_only_table_needs_a_plan_and_only_an_empty_success_clears_its_debt() {
        assert!(plan_table(false, true));
        assert!(plan_table(true, false));
        assert!(!plan_table(false, false));
        assert!(still_owing::<u8, _>(&Err(())));
        assert!(still_owing::<_, ()>(&Ok(vec![1])));
        assert!(!still_owing::<u8, ()>(&Ok(Vec::new())));
    }

    #[test]
    fn only_a_failure_without_a_row_counts_as_unbuilt() {
        assert_eq!(unbuilt_code(Some((7, false))), Some(7));
        assert_eq!(unbuilt_code(Some((7, true))), None);
        assert_eq!(unbuilt_code::<u8>(None), None);
    }
}
