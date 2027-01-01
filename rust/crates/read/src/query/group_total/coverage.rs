//! Passive maintenance of a sparse bag under one complete signed change.
//! The caller owns history, projection and interval admission. In particular,
//! never construct a complete delta from a wake or a partial group.

use std::collections::BTreeMap;
use rtdb_storage_encoding::keyed::SharedMap;

use super::counts::{CountPatch, count_patch, install_patch};

/// Publish the new dependencies only when their observation is accepted.
/// Missing evidence and a certified empty change have different outcomes.
/// Fork the captured root and install it only after every changed path passes.
pub fn patch_counts<K: Ord + Clone>(
    inputs: &mut SharedMap<K, i64>,
    deltas: Option<BTreeMap<K, i128>>,
    accept: impl FnOnce(&SharedMap<K, i64>) -> bool,
) -> bool {
    let Some(deltas) = deltas else { return false; };
    let mut next = inputs.clone();
    for (key, delta) in deltas {
        let Ok(edit) = count_patch(inputs.get(&key).copied(), delta) else { return false; };
        apply_edit(&mut next, key, edit);
    }
    let accepted = accept(&next);
    install_patch(inputs, next, accepted)
}

fn apply_edit<K: Ord + Clone>(next: &mut SharedMap<K, i64>, key: K, edit: CountPatch) {
    match edit {
        CountPatch::Unchanged => {}
        CountPatch::Remove => { next.remove(&key); }
        CountPatch::Store(rows) => { next.insert(key, rows); }
    }
}

#[cfg(test)]
mod tests {
    use super::{SharedMap, patch_counts};
    use std::collections::BTreeMap;

    #[test]
    fn a_full_count_can_leave_and_an_absent_count_can_fill_but_never_underflow() {
        let seed = SharedMap::from_iter([(1, i64::MAX)]);
        let mut inputs = seed.clone();
        let full = i128::from(i64::MAX);
        assert!(!patch_counts(&mut inputs, Some([(1, -full), (2, -1)].into()), |_| panic!()));
        assert!(inputs.ptr_eq(&seed));
        assert!(patch_counts(&mut inputs, Some([(1, -full), (2, full), (3, 0)].into()), |next| {
            *next == SharedMap::from_iter([(2, i64::MAX)])
        }));
        assert_eq!(inputs, SharedMap::from_iter([(2, i64::MAX)]));
    }

    #[test]
    fn replacement_keeps_the_new_dependencies_even_when_the_count_is_quiet() {
        let mut inputs = SharedMap::from_iter([(1, 2i64), (3, 1)]);
        assert!(patch_counts(&mut inputs, Some([(1, -2), (2, 2), (3, 0)].into()), |next| {
            next.values().sum::<i64>() == 3
        }));
        assert_eq!(inputs, SharedMap::from_iter([(2, 2), (3, 1)]));
        assert!(patch_counts(&mut inputs, Some([(2, -1)].into()), |_| true));
        assert_eq!(inputs, SharedMap::from_iter([(2, 1), (3, 1)]));
    }

    #[test]
    fn a_gap_never_certifies_silence_and_a_failed_patch_leaves_the_seed() {
        let seed = SharedMap::from_iter([(1, 1i64), (4, 1)]);
        let mut inputs = seed.clone();
        assert!(!patch_counts(&mut inputs, None, |_| panic!()));
        assert!(patch_counts(&mut inputs, Some(BTreeMap::new()), |next| next == &seed));
        for delta in [-2, i128::MAX, i128::from(i64::MAX)] {
            assert!(!patch_counts(&mut inputs, Some([(1, -1), (2, 1), (4, delta)].into()), |_| panic!()));
            assert!(inputs.ptr_eq(&seed));
        }
        assert!(!patch_counts(&mut inputs, Some([(1, -1), (2, 1), (4, 1)].into()), |_| false));
        assert!(inputs.ptr_eq(&seed));
    }
}
