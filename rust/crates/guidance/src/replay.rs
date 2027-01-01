//! Fleet replay selection and generic sequence reduction for failing deterministic scenarios.

/// Spread adjacent seeds across the unit interval independently of worker and chunk boundaries.
pub fn sampled(seed: u64) -> bool {
    let Ok(rate) = std::env::var("RTDB_DST_REPLAY_RATE") else { return false };
    selected(seed, rate.parse().expect("fleet replay rate"))
}

fn selected(seed: u64, rate: f64) -> bool {
    // For integral samples, x < threshold iff x < ceil(threshold).
    // The saturating cast maps negative rates and NaN to zero.
    let cutoff = (rate * ((1_u64 << 53) as f64)).ceil() as u64;
    replay_step::replay_selected(seed, cutoff)
}

#[test]
fn replay_selection_matches_the_strict_float_threshold() {
    for seed in [0_u64, 1, 2, 7, u64::MAX] {
        let fraction = (seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 11) as f64;
        let scale = (1_u64 << 53) as f64;
        let boundary = fraction / scale;
        for rate in [
            -1.0, 0.0, f64::from_bits(1), boundary, boundary.next_up(), 1.0, f64::INFINITY, f64::NAN,
        ] {
            assert_eq!(selected(seed, rate), fraction < rate * scale);
        }
    }
}

#[test]
fn replay_sample_is_stable_across_sweep_ranges() {
    for seed in [0, 1, 7, u64::MAX] {
        assert!(!selected(seed, 0.0));
        assert!(selected(seed, 1.0));
    }
    assert_eq!((1..=8).filter(|&seed| selected(seed, 0.5)).collect::<Vec<_>>(), [2, 4, 5, 7]);
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replay_step;

#[allow(clippy::indexing_slicing, reason = "Verus proves `ddmin_boundary` stays within `plan.len()`.")]
fn try_chunks<Step, Error>(
    plan: &mut Vec<Step>,
    parts: usize,
    reproduces: &mut impl FnMut(&[Step]) -> std::result::Result<bool, Error>,
) -> std::result::Result<bool, Error> {
    let len = plan.len();
    for i in 0..parts {
        let start = replay_step::ddmin_boundary(len, parts, i);
        let end = replay_step::ddmin_boundary(len, parts, i + 1);
        if reproduces(&plan[start..end])? {
            plan.truncate(end);
            plan.drain(..start);
            return Ok(true);
        }
    }
    Ok(false)
}

#[allow(clippy::indexing_slicing, reason = "Verus proves `ddmin_boundary` stays within `plan.len()`.")]
fn try_complements<Step, Error>(
    plan: &mut Vec<Step>,
    parts: usize,
    reproduces: &mut impl FnMut(&[Step]) -> std::result::Result<bool, Error>,
) -> std::result::Result<bool, Error> {
    let len = plan.len();
    for i in 0..parts {
        let start = replay_step::ddmin_boundary(len, parts, i);
        let end = replay_step::ddmin_boundary(len, parts, i + 1);
        let kept = len - (end - start);
        plan[start..].rotate_left(end - start);
        if reproduces(&plan[..kept])? {
            plan.truncate(kept);
            return Ok(true);
        }
        plan[start..].rotate_right(end - start);
    }
    Ok(false)
}

fn reduce_step<Step, Error>(
    plan: &mut Vec<Step>,
    parts: &mut usize,
    reproduces: &mut impl FnMut(&[Step]) -> std::result::Result<bool, Error>,
) -> std::result::Result<bool, Error> {
    if try_chunks(plan, *parts, reproduces)? {
        *parts = 2;
        return Ok(true);
    }
    let reduced = if *parts > 2 { try_complements(plan, *parts, reproduces)? } else { false };
    if reduced {
        *parts -= 1;
        return Ok(true);
    }
    let more = replay_step::can_refine(*parts, plan.len());
    *parts = replay_step::ddmin_next_parts(*parts, plan.len());
    Ok(more)
}

/// Zeller's ddmin, preserving order and returning a 1-minimal reproducer of `first_failure`.
/// A single isolated cause takes logarithmically many trials, though arbitrary predicates can be quadratic.
pub fn reduce<Step, Failure: PartialEq, Error>(
    mut plan: Vec<Step>,
    first_failure: &Failure,
    mut replay: impl FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
) -> std::result::Result<Vec<Step>, Error> {
    let mut reproduces = |steps: &[Step]| -> std::result::Result<bool, Error> {
        Ok(replay(steps)?.as_ref() == Some(first_failure))
    };
    if plan.is_empty() || reproduces(&[])? {
        return Ok(Vec::new());
    }
    let mut parts = 2;
    while plan.len() > 1 && reduce_step(&mut plan, &mut parts, &mut reproduces)? {}
    Ok(plan)
}

struct HierarchicalState<'a, Failure, F> {
    first_failure: &'a Failure,
    max_trials: usize,
    trials: usize,
    rejected: std::collections::BTreeSet<(usize, usize)>,
    replay: F,
}

impl<'a, Failure: PartialEq, F> HierarchicalState<'a, Failure, F> {
    #[allow(clippy::indexing_slicing, reason = "Partition widths always sum to `plan.len()`.")]
    fn discard<Step, Error>(
        &mut self,
        plan: &mut Vec<Step>,
        start: usize,
        width: usize,
    ) -> std::result::Result<Option<bool>, Error>
    where
        F: FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
    {
        if self.rejected.contains(&(start, width)) {
            return Ok(Some(false));
        }
        if replay_step::ddmin_trials_exhausted(self.max_trials, self.trials) {
            return Ok(None);
        }
        self.trials += 1;
        let kept = plan.len() - width;
        plan[start..].rotate_left(width);
        if (self.replay)(&plan[..kept])?.as_ref() == Some(self.first_failure) {
            plan.truncate(kept);
            self.rejected.clear();
            Ok(Some(true))
        } else {
            plan[start..].rotate_right(width);
            self.rejected.insert((start, width));
            Ok(Some(false))
        }
    }

    fn bisect_width<Step, Error>(
        &mut self,
        plan: &mut Vec<Step>,
        start: &mut usize,
        width: usize,
        next: &mut Vec<usize>,
    ) -> std::result::Result<bool, Error>
    where
        F: FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
    {
        if width == 1 {
            next.push(1);
            *start += 1;
            return Ok(true);
        }
        let (left, right) = replay_step::ddmin_bisect(width);
        let Some(drop_right) = self.discard(plan, *start + left, right)? else { return Ok(false) };
        if drop_right {
            next.push(left);
            *start += left;
            return Ok(true);
        }
        self.try_left(plan, start, left, right, next)
    }

    fn try_left<Step, Error>(
        &mut self, plan: &mut Vec<Step>, start: &mut usize, left: usize, right: usize, next: &mut Vec<usize>,
    ) -> std::result::Result<bool, Error>
    where
        F: FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
    {
        let Some(drop_left) = self.discard(plan, *start, left)? else { return Ok(false) };
        if !drop_left {
            next.push(left);
            *start += left;
        }
        next.push(right);
        *start += right;
        Ok(true)
    }

    fn bisect_rounds<Step, Error>(
        &mut self,
        plan: &mut Vec<Step>,
        widths: &mut Vec<usize>,
        rounds: u32,
    ) -> std::result::Result<bool, Error>
    where
        F: FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
    {
        for _ in 0..rounds {
            if !replay_step::can_refine(widths.len(), plan.len()) { break; }
            if !self.bisect_round(plan, widths)? { return Ok(false); }
        }
        Ok(true)
    }

    fn bisect_round<Step, Error>(
        &mut self, plan: &mut Vec<Step>, widths: &mut Vec<usize>,
    ) -> std::result::Result<bool, Error>
    where
        F: FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
    {
        let mut next = Vec::new();
        let mut start = 0;
        for &width in widths.iter() {
            if !self.bisect_width(plan, &mut start, width, &mut next)? { return Ok(false); }
        }
        *widths = next;
        Ok(true)
    }

    fn sweep_stage<Step, Error>(
        &mut self,
        plan: &mut Vec<Step>,
        widths: &mut Vec<usize>,
    ) -> std::result::Result<bool, Error>
    where
        F: FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
    {
        let mut index = 0;
        let mut start = 0;
        while let Some(width) = replay_step::sweep_width(widths.len(), widths.get(index).copied()) {
            match self.discard(plan, start, width)? {
                None => return Ok(false),
                Some(true) => {
                    widths.remove(index);
                    index = 0;
                    start = 0;
                }
                Some(false) => {
                    start += width;
                    index += 1;
                }
            }
        }
        Ok(true)
    }
}

/// Two-stage, complement-first ddmin for an ordered plan known to reproduce `first_failure`.
/// First minimize up to eight contiguous buckets, then refine only survivors down to steps.
/// Zero allows unlimited trials and yields a 1-minimal plan for deterministic replays.
/// A positive cap counts every replay, including the empty plan, and returns the smallest
/// reproducing plan found so far, which may still contain removable steps.
pub fn reduce_hierarchical<Step, Failure: PartialEq, Error>(
    mut plan: Vec<Step>,
    first_failure: &Failure,
    max_trials: usize,
    mut replay: impl FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
) -> std::result::Result<Vec<Step>, Error> {
    let len = plan.len();
    if len == 0 || replay(&[])?.as_ref() == Some(first_failure) {
        return Ok(Vec::new());
    }
    let mut state = HierarchicalState {
        first_failure,
        max_trials,
        trials: 1,
        rejected: std::collections::BTreeSet::new(),
        replay,
    };
    let mut widths = vec![len];
    state.minimize(&mut plan, &mut widths)?;
    Ok(plan)
}

impl<'a, Failure: PartialEq, F> HierarchicalState<'a, Failure, F> {
    fn minimize<Step, Error>(&mut self, plan: &mut Vec<Step>, widths: &mut Vec<usize>) -> std::result::Result<(), Error>
    where
        F: FnMut(&[Step]) -> std::result::Result<Option<Failure>, Error>,
    {
        for rounds in [3, usize::BITS] {
            if !self.bisect_rounds(plan, widths, rounds)? { break; }
            if !self.sweep_stage(plan, widths)? { break; }
            if !replay_step::can_refine(widths.len(), plan.len()) { break; }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_reduce_shrinks_any_step_type_to_minimal_reproducer() {
        let plan = vec!["a", "b", "c", "d", "e"];
        let reduced = reduce::<&str, &'static str, ()>(plan, &"boom", |steps| {
            if steps.contains(&"b") && steps.contains(&"d") {
                Ok(Some("boom"))
            } else {
                Ok(None)
            }
        })
        .unwrap();
        assert_eq!(reduced, vec!["b", "d"]);
    }

    #[test]
    fn replay_reduce_bisects_non_clone_steps_and_rejects_other_failures() {
        struct Step(usize);
        let mut trials = 0;
        let reduced = reduce((0..1024).map(Step).collect(), &true, |steps| {
            trials += 1;
            Ok::<_, ()>(Some(steps.iter().any(|step| step.0 == 1023)))
        })
        .unwrap();
        assert_eq!(reduced.len(), 1);
        assert_eq!(reduced[0].0, 1023);
        assert!(trials <= 21);
    }

    #[test]
    fn replay_reduce_restores_order_between_complements_and_propagates_errors() {
        let plan: Vec<_> = (0..11).collect();
        let reduced = reduce(plan.clone(), &(), |steps| {
            assert!(steps.windows(2).all(|pair| pair[0] < pair[1]));
            Ok::<_, ()>((steps.contains(&0) && steps.contains(&10)).then_some(()))
        })
        .unwrap();
        assert_eq!(reduced, [0, 10]);
        let error = reduce(plan, &(), |steps| {
            if steps.len() == 8 { Err("replay") } else { Ok(None) }
        });
        assert_eq!(error, Err("replay"));
    }

    #[test]
    fn replay_reduce_handles_empty_and_singleton_reproducers() {
        for plan in [vec![], vec![1], vec![1, 2]] {
            let reduced = reduce(plan, &(), |_| Ok::<_, ()>(Some(()))).unwrap();
            assert!(reduced.is_empty());
        }
        assert_eq!(reduce(vec![1], &(), |_| Ok::<_, ()>(None)), Ok(vec![1]));
    }

    #[test]
    fn hierarchical_ddmin_isolates_two_distant_steps_in_under_25_trials() {
        let plan: Vec<_> = (0..128).collect();
        let failure = |ids: &[usize]| {
            Ok::<_, ()>((ids.contains(&19) && ids.contains(&100)).then_some(()))
        };
        let mut flat_trials = 0;
        let flat = reduce(plan.clone(), &(), |ids| {
            flat_trials += 1;
            failure(ids)
        })
        .unwrap();
        let mut trials = 0;
        let reduced = reduce_hierarchical(plan, &(), 0, |ids| {
            trials += 1;
            assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
            failure(ids)
        })
        .unwrap();
        assert_eq!(reduced, [19, 100]);
        assert_eq!(reduced, flat);
        assert!(trials < 25 && trials < flat_trials, "{trials} hierarchical, {flat_trials} flat");
    }

    #[test]
    fn hierarchical_ddmin_shares_one_budget_and_keeps_the_last_matching_plan() {
        for (limit, expected) in [(1, 128), (2, 64), (4, 16), (5, 8), (6, 8)] {
            let mut trials = 0;
            let reduced = reduce_hierarchical((0..128).collect(), &true, limit, |ids| {
                trials += 1;
                Ok::<_, ()>(Some(ids.contains(&7)))
            })
            .unwrap();
            assert_eq!(trials, limit);
            assert_eq!(reduced, (0..expected).collect::<Vec<_>>());
        }
    }

    #[test]
    fn hierarchical_ddmin_revisits_rejected_deletions_after_the_context_changes() {
        let reduced = reduce_hierarchical(vec![0, 1, 2, 3], &(), 0, |ids| {
            Ok::<_, ()>(matches!(ids, [0, 1, 2, 3] | [0, 1, 2] | [1, 2]).then_some(()))
        })
        .unwrap();
        assert_eq!(reduced, [1, 2]);
    }

    #[test]
    fn hierarchical_ddmin_handles_empty_reproducers_and_propagates_errors() {
        for plan in [vec![], vec![1], vec![1, 2]] {
            let reduced = reduce_hierarchical(plan, &(), 1, |_| Ok::<_, ()>(Some(()))).unwrap();
            assert!(reduced.is_empty());
        }
        let error = reduce_hierarchical(vec![0, 1, 2], &(), 2, |ids| {
            if ids.is_empty() { Ok(None) } else { Err("replay") }
        });
        assert_eq!(error, Err("replay"));
    }
}
