//! Passive equality join over two ordered vectors from admitted reads.
//! The caller retains both reads (including misses), binds their cut and
//! order to the continuation and projects only the selected row ordinals.
use crate::{errors::INVALID_PREDICATE, planning::{JoinMatches, JoinStrategy}};
use rtdb_value::error::{Anomaly, Result};

pub const SIDE_LIMIT: usize = 64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mode {
    Inner,
    Left,
    Semi,
    Anti,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Pair {
    pub left: usize,
    pub right: Option<usize>,
}

#[derive(Debug)]
pub struct Page {
    pub pairs: Vec<Pair>,
    /// Number of emitted pairs in this left window, independent of plan.
    pub resume: Option<usize>,
    pub receipt: Receipt,
}

/// What this request did, for diagnostics only. Every field is a function of
/// the two admitted vectors, the offset and the workspace. No estimate, no
/// row outside either input and no part of the logical position.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Receipt {
    pub strategy: JoinStrategy,
    /// Index workspace actually allocated. Excludes the pair output.
    pub workspace_bytes: usize,
    /// Pairs visited, including a replayed prefix and the pair that stopped the page.
    pub enumerated: usize,
    /// Pairs recomputed before the offset and not emitted again.
    pub replayed: usize,
}

/// Only the physical probes lose duplicates. Null and absent fields have
/// no equality range. A nonempty range must be observed even on a miss.
pub fn probes<'a>(left: &[Option<&'a str>]) -> Result<Vec<&'a str>> {
    if left.len() > SIDE_LIMIT {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "Too many equality keys"));
    }
    let mut keys: Vec<_> = left.iter().flatten().copied().collect();
    keys.sort_unstable();
    keys.dedup();
    Ok(keys)
}

/// Every pair of the join in left-major, right-ascending order, whatever the
/// physical strategy. Unmatched left rows of left and anti joins, and each
/// matched left row of a semi join, carry no right partner.
fn pairs<'m>(mode: Mode, index: &'m JoinMatches<'m, &'m str>, left: usize) -> impl Iterator<Item = Pair> + 'm {
    (0..left).flat_map(move |ordinal| {
        let mut matches = index.matches(ordinal).peekable();
        let found = matches.peek().is_some();
        let emit_left_only = match mode {
            Mode::Inner => false,
            Mode::Left | Mode::Anti => !found,
            Mode::Semi => found,
        };
        let emit_matches = matches!(mode, Mode::Inner | Mode::Left);
        matches.take(if emit_matches { SIDE_LIMIT } else { 0 }).map(Some)
            .chain(emit_left_only.then_some(None))
            .map(move |right| Pair { left: ordinal, right })
    })
}

pub fn page(
    mode: Mode, left: &[Option<&str>], right: &[Option<&str>],
    skip: usize, limit: usize, scratch_bytes: usize,
) -> Result<Page> {
    if left.len() > SIDE_LIMIT || right.len() > SIDE_LIMIT || !(1..=SIDE_LIMIT).contains(&limit) {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "Invalid equality join window"));
    }
    let index = JoinMatches::new(left, right, scratch_bytes);
    let mut pairs = Vec::with_capacity(limit);
    let mut seen = 0;
    let receipt = |seen: usize| Receipt {
        strategy: index.strategy(), workspace_bytes: index.workspace_bytes(), enumerated: seen, replayed: seen.min(skip),
    };
    for pair in self::pairs(mode, &index, left.len()) {
        if pairs.len() == limit {
            return Ok(Page { pairs, resume: Some(seen), receipt: receipt(seen + 1) });
        }
        if seen >= skip {
            pairs.push(pair);
        }
        seen += 1;
    }
    if skip != 0 && pairs.is_empty() {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "Stale equality join offset"));
    }
    Ok(Page { pairs, resume: None, receipt: receipt(seen) })
}

#[cfg(test)]
mod tests {
    use super::{Mode, Pair, page, probes};
    use crate::planning::JoinStrategy;

    #[test]
    fn duplicate_product_preserves_left_and_right_order() {
        let left = [Some("a"), None, Some("a"), Some("b")];
        let right = [Some("a"), None, Some("a")];
        assert_eq!(probes(&left).unwrap(), ["a", "b"]);
        for (mode, expected) in [
            (Mode::Inner, vec![(0, Some(0)), (0, Some(2)), (2, Some(0)), (2, Some(2))]),
            (Mode::Left, vec![(0, Some(0)), (0, Some(2)), (1, None), (2, Some(0)), (2, Some(2)), (3, None)]),
            (Mode::Semi, vec![(0, None), (2, None)]),
            (Mode::Anti, vec![(1, None), (3, None)]),
        ] {
            let first = page(mode, &left, &right, 0, 1, 0).unwrap();
            let rest = page(mode, &left, &right, first.resume.unwrap(), 64, 65536).unwrap();
            assert_eq!(rest.resume, None);
            assert_eq!(first.pairs.into_iter().chain(rest.pairs).collect::<Vec<_>>(),
                expected.into_iter().map(|(left, right)| Pair { left, right }).collect::<Vec<_>>());
        }
    }

    #[test]
    fn changing_strategy_inside_a_dense_product() {
        let keys = [Some("a"); 64];
        let first = page(Mode::Inner, &keys, &keys, 0, 63, 0).unwrap();
        let next = page(Mode::Inner, &keys, &keys, first.resume.unwrap(), 2, 65536).unwrap();
        assert_eq!(next.pairs, [Pair { left: 0, right: Some(63) }, Pair { left: 1, right: Some(0) }]);
        assert_eq!(next.resume, Some(65));
        assert_eq!(first.receipt.strategy, JoinStrategy::Nested);
        assert_eq!((first.receipt.enumerated, first.receipt.replayed, first.receipt.workspace_bytes), (64, 0, 0));
        assert_eq!(next.receipt.strategy, JoinStrategy::IndexRight);
        assert_eq!((next.receipt.enumerated, next.receipt.replayed), (66, 63));
        assert!(next.receipt.workspace_bytes > 0);
    }

    #[test]
    fn removed_last_match_changes_scoped_absence() {
        let left = [Some("x")];
        assert!(page(Mode::Anti, &left, &left, 0, 1, 0).unwrap().pairs.is_empty());
        assert_eq!(page(Mode::Anti, &left, &[], 0, 1, 0).unwrap().pairs.len(), 1);
        assert!(page(Mode::Inner, &left, &[], 1, 1, 0).is_err());
        assert!(page(Mode::Left, &left, &[None; 65], 0, 1, 0).is_err());
    }
}
