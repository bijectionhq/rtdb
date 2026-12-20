//! Passive maintenance of a sparse bag under one complete signed change.
//! The caller owns history, projection and interval admission. In particular,
//! never construct a complete delta from a wake or a partial group.

use std::collections::BTreeMap;

use super::Refusal;

pub(super) fn next_count(prior: i64, delta: i128) -> Result<i64, Refusal> {
    let next = i128::from(prior).checked_add(delta).ok_or(Refusal::Overflow)?;
    if next < 0 {
        return Err(Refusal::InvalidMultiplicity);
    }
    i64::try_from(next).map_err(|_| Refusal::Overflow)
}

/// Publish the new dependencies only when their observation is accepted.
/// Missing evidence and a certified empty change have different outcomes.
/// Undo storage is proportional to changed keys, independent of the seed.
pub fn patch_counts<K: Ord + Clone>(
    inputs: &mut BTreeMap<K, i64>,
    deltas: Option<BTreeMap<K, i128>>,
    accept: impl FnOnce(&BTreeMap<K, i64>) -> bool,
) -> bool {
    let Some(deltas) = deltas else { return false; };
    let mut undo = Vec::new();
    for (key, delta) in deltas {
        if delta == 0 { continue; }
        let prior = inputs.get(&key).copied();
        let Ok(next) = next_count(prior.unwrap_or_default(), delta) else {
            restore(inputs, undo);
            return false;
        };
        if next == 0 {
            inputs.remove(&key);
        } else {
            inputs.insert(key.clone(), next);
        }
        undo.push((key, prior));
    }
    if accept(inputs) { return true; }
    restore(inputs, undo);
    false
}

fn restore<K: Ord>(inputs: &mut BTreeMap<K, i64>, undo: Vec<(K, Option<i64>)>) {
    for (key, prior) in undo {
        if let Some(rows) = prior {
            inputs.insert(key, rows);
        } else {
            inputs.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::patch_counts;
    use std::collections::BTreeMap;

    #[test]
    fn replacement_keeps_the_new_dependencies_even_when_the_count_is_quiet() {
        let mut inputs = BTreeMap::from([(1, 2), (3, 1)]);
        assert!(patch_counts(&mut inputs, Some([(1, -2), (2, 2), (3, 0)].into()), |next| {
            next.values().sum::<i64>() == 3
        }));
        assert_eq!(inputs, [(2, 2), (3, 1)].into());
        assert!(patch_counts(&mut inputs, Some([(2, -1)].into()), |_| true));
        assert_eq!(inputs, [(2, 1), (3, 1)].into());
    }

    #[test]
    fn a_gap_never_certifies_silence_and_a_failed_patch_leaves_the_seed() {
        let seed = BTreeMap::from([(1, 1), (4, 1)]);
        let mut inputs = seed.clone();
        assert!(!patch_counts(&mut inputs, None, |_| panic!()));
        assert!(patch_counts(&mut inputs, Some(BTreeMap::new()), |next| next == &seed));
        for delta in [-2, i128::MAX, i128::from(i64::MAX)] {
            assert!(!patch_counts(&mut inputs, Some([(1, -1), (2, 1), (4, delta)].into()), |_| panic!()));
            assert_eq!(inputs, seed);
        }
        assert!(!patch_counts(&mut inputs, Some([(1, -1), (2, 1), (4, 1)].into()), |_| false));
        assert_eq!(inputs, seed);
    }
}
