//! Physical choices over already admitted inputs. No plan is part of a logical cursor.

/// Build direction for a binary equality probe. Both indexed paths restore left-major
/// order in a mask per left slot before exposing matches to the page operator.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JoinStrategy {
    Nested,
    IndexLeft,
    IndexRight,
}

/// Workspace for 64 original ordinals and 64 right-match masks.
pub const JOIN_SCRATCH_BYTES: usize = 64 * (size_of::<usize>() + size_of::<u64>());

/// Compare an all-pairs scan with sorting one side and locating equal runs on it.
/// Inputs are the exact lengths after admission, including duplicates and nulls.
/// Emitting matches costs up to left * right for every strategy, independently
/// of the search cost. Never reserve output from a uniform-key assumption.
pub fn join_strategy(left: usize, right: usize, scratch_bytes: usize) -> JoinStrategy {
    if left == 0 || right == 0 || left > 64 || right > 64 || scratch_bytes < JOIN_SCRATCH_BYTES {
        return JoinStrategy::Nested;
    }
    let (build, probe, indexed) = if left < right {
        (left, right, JoinStrategy::IndexLeft)
    } else {
        (right, left, JoinStrategy::IndexRight)
    };
    // One sort and two partition points per probe. This models comparisons,
    // not a CPU ceiling. The enclosing operator caps both inputs separately.
    let depth = (usize::BITS - build.leading_zeros()) as usize;
    if (build + 2 * probe) * depth < left * right { indexed } else { JoinStrategy::Nested }
}

/// A request-local probe over admitted slots. Null never equals null.
/// A direct probe borrows its inputs and needs no index workspace.
pub struct JoinMatches<'a, K> {
    left: &'a [Option<K>],
    right: &'a [Option<K>],
    masks: Option<Vec<u64>>,
    strategy: JoinStrategy,
    workspace_bytes: usize,
}

impl<'a, K: Ord> JoinMatches<'a, K> {
    pub fn new(left: &'a [Option<K>], right: &'a [Option<K>], scratch_bytes: usize) -> Self {
        let strategy = join_strategy(left.len(), right.len(), scratch_bytes);
        let (build, probe) = match strategy {
            JoinStrategy::Nested => return Self { left, right, masks: None, strategy, workspace_bytes: 0 },
            JoinStrategy::IndexLeft => (left, right),
            JoinStrategy::IndexRight => (right, left),
        };
        // The ordinals and masks allocated here, never the pair output.
        let workspace_bytes = build.len() * size_of::<usize>() + left.len() * size_of::<u64>();
        let mut order: Vec<_> = (0..build.len()).collect();
        order.sort_unstable_by_key(|&slot| &build[slot]);
        let mut masks = vec![0u64; left.len()];
        for (slot, key) in probe.iter().enumerate() {
            if key.is_none() { continue; }
            let start = order.partition_point(|&i| &build[i] < key);
            let end = order.partition_point(|&i| &build[i] <= key);
            for &hit in &order[start..end] {
                let (l, r) = if strategy == JoinStrategy::IndexLeft { (hit, slot) } else { (slot, hit) };
                masks[l] |= 1u64 << r;
            }
        }
        Self { left, right, masks: Some(masks), strategy, workspace_bytes }
    }

    /// The build direction this request actually used.
    pub fn strategy(&self) -> JoinStrategy { self.strategy }

    /// Index workspace allocated for this request. Zero for a direct probe.
    pub fn workspace_bytes(&self) -> usize { self.workspace_bytes }

    pub fn matches(&self, left_ordinal: usize) -> impl Iterator<Item = usize> + '_ {
        let key = self.left.get(left_ordinal).and_then(Option::as_ref);
        let mut mask = self.masks.as_ref().map(|masks| masks.get(left_ordinal).copied().unwrap_or_default());
        let mut direct = self.right.iter().enumerate();
        std::iter::from_fn(move || {
            let key = key?;
            if let Some(bits) = &mut mask {
                if *bits == 0 { return None; }
                let slot = bits.trailing_zeros() as usize;
                *bits &= *bits - 1;
                Some(slot)
            } else {
                direct.find_map(|(slot, other)| (other.as_ref() == Some(key)).then_some(slot))
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{JOIN_SCRATCH_BYTES, JoinMatches, JoinStrategy, join_strategy};

    #[test]
    fn switching_build_direction_or_workspace_preserves_duplicate_and_null_slots() {
        let mut keys = [Some("hot"); 64];
        keys[1] = None;
        keys[4] = Some("cold");
        for (left, right) in [(16, 64), (64, 16), (64, 64)] {
            let pairs = |bytes| {
                let plan = JoinMatches::new(&keys[..left], &keys[..right], bytes);
                (0..left).flat_map(|l| plan.matches(l).map(move |r| (l, r))).collect::<Vec<_>>()
            };
            let direct = pairs(0);
            let indexed = pairs(JOIN_SCRATCH_BYTES);
            let plan = JoinMatches::new(&keys[..left], &keys[..right], JOIN_SCRATCH_BYTES);
            assert_ne!(plan.strategy(), JoinStrategy::Nested);
            assert!(plan.workspace_bytes() <= JOIN_SCRATCH_BYTES);
            assert_eq!(JoinMatches::new(&keys[..left], &keys[..right], 0).workspace_bytes(), 0);
            assert_eq!(direct.len(), (left - 2) * (right - 2) + 1);
            assert_eq!(direct.last(), Some(&(left - 1, right - 1)));
            assert_eq!(direct[..7], indexed[..7]);
            assert_eq!(indexed[7..], direct[7..]);
        }
    }

    #[test]
    fn search_cost_and_scratch_choose_only_admissible_builds() {
        let bytes = JOIN_SCRATCH_BYTES;
        assert_eq!(join_strategy(0, 64, bytes), JoinStrategy::Nested);
        assert_eq!(join_strategy(2, 64, bytes), JoinStrategy::Nested);
        assert_eq!(join_strategy(16, 64, bytes), JoinStrategy::IndexLeft);
        assert_eq!(join_strategy(64, 16, bytes), JoinStrategy::IndexRight);
        assert_eq!(join_strategy(64, 64, bytes), JoinStrategy::IndexRight);
        assert_eq!(join_strategy(64, 64, bytes - 1), JoinStrategy::Nested);
        assert_eq!(join_strategy(usize::MAX, 64, bytes), JoinStrategy::Nested);
    }
}
