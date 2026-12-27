//! Decisions shared by the projected schema and the full decoder's event payload selection.
//! `verification/verus/w26_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A selection with children needs both the child plan and the corresponding decoded container.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Reading<P, F> {
    Whole,
    Part(P, F),
    WrongForm,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn reads<P, F>(parts: Option<P>, form: Option<F>) -> Reading<P, F> {
    match (parts, form) {
        (None, _) => Reading::Whole,
        (Some(p), Some(f)) => Reading::Part(p, f),
        (Some(_), None) => Reading::WrongForm,
    }
}

pub(super) open spec fn within(positions: Seq<usize>, width: usize) -> bool {
    forall|at: int| 0 <= at < positions.len() ==> #[trigger] positions[at] < width
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reads(parts, form)))]
pub(super) fn reading<P, F>(parts: Option<P>, form: Option<F>) -> Reading<P, F> {
    let Some(parts) = parts else { return Reading::Whole };
    match form {
        Some(value) => Reading::Part(parts, value),
        None => Reading::WrongForm,
    }
}

/// Kept fields have one entry per surviving source field, before any output repetitions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (retained < source)))]
pub(super) fn leaves_out(source: usize, retained: usize) -> bool {
    retained < source
}

/// A narrower put needs a projection even when every root field survives.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (retained < source || nested)))]
pub(super) fn is_asked_for(source: usize, retained: usize, nested: bool) -> bool {
    nested || leaves_out(source, retained)
}

/// Take columns in request order, including repeated positions. Refuse the whole selection on a missing column.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> within(positions@, columns@.len() as usize),
    out matches Some(selected) ==> selected@.len() == positions@.len()
        && forall|i: int| 0 <= i < positions@.len() ==> cloned(columns@[positions@[i] as int], #[trigger] selected@[i]),
))]
#[allow(clippy::indexing_slicing, reason = "The loop guard and the decoded width bound both indices.")]
pub(super) fn places_within<T: Clone>(positions: &[usize], columns: &[T]) -> Option<Vec<T>> {
    let count = columns.len();
    let mut selected = Vec::with_capacity(positions.len());
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= positions@.len(),
            selected@.len() == at,
            count == columns@.len(),
            columns@.len() <= usize::MAX,
            forall|i: int| 0 <= i < at ==> #[trigger] positions@[i] < columns@.len(),
            forall|i: int| 0 <= i < at ==> cloned(columns@[positions@[i] as int], #[trigger] selected@[i]),
        decreases positions@.len() - at,
    ))]
    while at < positions.len() {
        let index = positions[at];
        if index >= count {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(positions@[at as int] >= columns@.len());
                assert(!within(positions@, columns@.len() as usize));
            }
            return None;
        }
        selected.push(columns[index].clone());
        at += 1;
    }
    Some(selected)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn a_missing_form_only_refuses_a_partial_read() {
        assert!(matches!(reading(None::<u8>, Some(2)), Reading::Whole));
        assert!(matches!(reading(Some(1), None::<u8>), Reading::WrongForm));
        assert!(matches!(reading(Some(1), Some(2)), Reading::Part(1, 2)));
    }

    #[test]
    fn a_root_or_put_omission_changes_the_page() {
        assert!(!is_asked_for(2, 2, leaves_out(0, 0)));
        assert!(is_asked_for(2, 1, leaves_out(3, 3)));
        assert!(is_asked_for(2, 2, leaves_out(3, 2)));
    }

    #[test]
    fn repeated_columns_share_the_decoded_value_and_one_bad_position_refuses_all() {
        let columns = [Arc::new(1), Arc::new(2)];
        let selected = places_within(&[1, 0, 1], &columns).unwrap();
        assert!(Arc::ptr_eq(&selected[0], &columns[1]));
        assert!(Arc::ptr_eq(&selected[1], &columns[0]));
        assert!(Arc::ptr_eq(&selected[0], &selected[2]));
        assert!(places_within(&[1, 2], &columns).is_none());
        assert!(places_within::<u8>(&[], &[]).unwrap().is_empty());
    }
}
