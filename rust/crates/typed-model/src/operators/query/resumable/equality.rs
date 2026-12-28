//! Passive delivery of one left window. Only Position survives a page.
//! B holds the caller's admitted rows and their charges, C its opaque seek.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod equality_step;

use crate::{planning::ProbeAccess, query::equijoin::{shows_right, Mode}};
use super::{MAX_SEEK_EMPTY_WINDOWS, PrefixChain, ResumeStrategy, RunSplitAnchor, invalid};
use crate::operators::{
    planning::{probe_access, JOIN_SCRATCH_BYTES, ProbeInputs},
    query::{
        equijoin::{emissions, page, probes, Pair, Receipt, Resume, SIDE_LIMIT},
        join_frontier::{before_last_key, holds_partners, Frontier}, join_traversal::validate_batch_keys,
        pair_page::slots_without_pair,
    },
};
use equality_step::RunReply;
use rtdb_value::error::Result;

#[derive(Clone, Debug)]
pub struct Position<C> {
    pub ordinal: usize,
    pub split: RunSplitAnchor,
    pub run: Option<C>,
}

impl<C> Position<C> {
    pub fn at(ordinal: usize) -> Self {
        Self { ordinal, split: RunSplitAnchor::fresh(), run: None }
    }

    pub fn validate(&self, slots: usize) -> Result<()> {
        let s = self.split;
        let chains = (s.run_behind == PrefixChain::empty(), s.run_behind == s.behind);
        if !equality_step::is_anchored((self.ordinal, slots), s.run_skip, s.emitted, SIDE_LIMIT, self.run.is_some(), chains) {
            return Err(invalid("Invalid equality resume anchor"));
        }
        Ok(())
    }
}

pub enum Request<'a, K, C> {
    Batch { members: Vec<Option<&'a K>>, existence: bool },
    Run { key: &'a K, after: Option<C>, limit: usize, replay: bool },
    Offer,
    Done,
}

struct Window<'a, K, B> {
    from: &'a K,
    below: Option<K>,
    keys: Vec<Option<K>>,
    rows: B,
}

impl<K: Ord, B> Window<'_, K, B> {
    fn settles(&self, key: &K) -> bool {
        holds_partners(Some(self.from), self.below.as_ref(), key)
    }
}

enum Source<B, C> {
    Batch { slot: usize, resume: Resume, receipt: Receipt },
    Run { rows: B, next: Option<C> },
    Null,
}

impl<B, C> Source<B, C> {
    /// Where a batch resumes behind its pairs, and whether a run goes on behind its rows.
    fn behind(&self) -> (Option<usize>, bool) {
        match self {
            Self::Batch { resume, .. } => (Some(resume.left), false),
            Self::Run { next, .. } => (None, next.is_some()),
            Self::Null => (None, false),
        }
    }
}

/// The evidence of a prefix after the rows at `rights`, and how many they are.
fn extended<B>(
    mut chain: PrefixChain, rows: &B, rights: impl Iterator<Item = usize>, digest: &mut impl FnMut(&B, usize) -> Option<[u8; 32]>,
) -> Result<(PrefixChain, usize)> {
    let mut taken = 0;
    for right in rights {
        chain = chain.extend_digest(&digest(rows, right).ok_or_else(|| invalid("Missing right digest"))?);
        taken += 1;
    }
    Ok((chain, taken))
}

enum Pending<'a, K, B, C> {
    Ready,
    Batch { slot: usize, probes: Vec<&'a K> },
    Run { limit: usize },
    Offer { pairs: Vec<Pair>, source: Source<B, C> },
    Done,
    Failed,
}

pub struct Offer<'a, B> {
    pub pairs: &'a [Pair],
    pub rows: Option<&'a B>,
    pub receipt: Option<Receipt>,
}

pub struct Traversal<'a, K, B, C> {
    left: &'a [Option<K>],
    mode: Mode,
    at: Position<C>,
    plan: ProbeInputs,
    frontier: Frontier<K>,
    windows: [Option<Window<'a, K, B>>; 2],
    pending: Pending<'a, K, B, C>,
    empty: usize,
    accepted: usize,
    omitted: usize,
    strategy: Option<ResumeStrategy>,
    resuming: bool,
}

impl<'a, K: Ord + Clone, B, C: Clone + Eq> Traversal<'a, K, B, C> {
    pub fn open(left: &'a [Option<K>], mode: Mode, at: Position<C>, limit: usize) -> Result<Self> {
        let resuming = equality_step::is_resuming(at.run.is_some(), at.split.emitted);
        let keyed = left.get(at.ordinal).and_then(Option::as_ref).is_some();
        if !equality_step::opens(left.len(), limit, SIDE_LIMIT, resuming, keyed, at.split.emitted, shows_right(mode)) {
            return Err(invalid("Invalid equality traversal"));
        }
        if !left.is_empty() || at.ordinal != 0 {
            at.validate(left.len())?;
        }
        Ok(Self {
            left, mode, at, plan: ProbeInputs::fresh(0, limit), frontier: Frontier::All,
            windows: [None, None], pending: Pending::Ready, empty: 0, accepted: 0, omitted: 0,
            strategy: None, resuming,
        })
    }

    fn strategy(&mut self, strategy: ResumeStrategy) {
        if self.resuming {
            self.strategy.get_or_insert(strategy);
        }
    }

    /// Drive until I/O or prefix feedback is needed. A batch that settles
    /// nothing excludes its least key from subsequent batches.
    pub fn request(&mut self, mut digest: impl FnMut(&B, usize) -> Option<[u8; 32]>) -> Result<Request<'a, K, C>> {
        if let Some(standing) = self.standing()? { return Ok(standing); }
        let start = self.at.ordinal;
        let (Some(key), 1..) = (self.left.get(start), self.plan.room) else {
            self.pending = Pending::Done;
            return Ok(Request::Done);
        };
        let Some(key) = key.as_ref() else {
            self.pending = Pending::Offer {
                pairs: vec![Pair { left: start, right: None }; emissions(self.mode, 0)],
                source: Source::Null,
            };
            return Ok(Request::Offer);
        };
        if self.at.run.is_none() {
            if self.offer_window(key, &mut digest)? { return Ok(Request::Offer); }
            if let Some(batch) = self.ask_batch(key)? { return Ok(batch); }
        }
        Ok(self.ask_run(key))
    }

    /// What stands before the next request: an offer to accept, or the end.
    fn standing(&self) -> Result<Option<Request<'a, K, C>>> {
        match self.pending {
            Pending::Offer { .. } => Ok(Some(Request::Offer)),
            Pending::Done => Ok(Some(Request::Done)),
            Pending::Failed => Err(invalid("Failed equality traversal")),
            Pending::Ready => Ok(None),
            Pending::Run { .. } | Pending::Batch { .. } => Err(invalid("Missing equality reply")),
        }
    }

    /// The first slot from `start` on whose key the window does not settle.
    fn window_end(&self, start: usize, window: &Window<'_, K, B>) -> usize {
        self.left.iter().enumerate().skip(start)
            .find(|(_, slot)| slot.as_ref().is_some_and(|k| !window.settles(k)))
            .map_or(self.left.len(), |(i, _)| i)
    }

    /// Offers the pairs of the held window that settles `key`, if one does.
    fn offer_window(&mut self, key: &K, digest: &mut impl FnMut(&B, usize) -> Option<[u8; 32]>) -> Result<bool> {
        let held = self.windows.iter().enumerate()
            .find_map(|(i, w)| w.as_ref().filter(|w| w.settles(key)).map(|w| (i, w)));
        let Some((slot, window)) = held else { return Ok(false) };
        let from = Resume { left: self.at.ordinal, emitted: self.at.split.emitted };
        let end = self.window_end(from.left, window);
        let left = self.left.get(..end).ok_or_else(|| invalid("Missing equality window"))?;
        let result = page(self.mode, left, &window.keys, from, self.plan.room, JOIN_SCRATCH_BYTES)?;
        if from.emitted != 0 {
            let partners = window.keys.iter().enumerate().filter(|(_, k)| k.as_ref() == Some(key)).map(|(i, _)| i);
            let (chain, _) = extended(PrefixChain::empty(), &window.rows, partners.take(from.emitted), digest)?;
            self.at.split.verify_skip(chain)?;
        }
        self.strategy(ResumeStrategy::BatchRunResume);
        let resume = result.resume.unwrap_or(Resume { left: end, emitted: 0 });
        self.pending = Pending::Offer { pairs: result.pairs, source: Source::Batch { slot, resume, receipt: result.receipt } };
        Ok(true)
    }

    /// Asks for the next batched window, where one may settle `key` for less than its run.
    fn ask_batch(&mut self, key: &K) -> Result<Option<Request<'a, K, C>>> {
        let first = self.windows.iter().all(Option::is_none) && self.plan.runs == 0;
        if !equality_step::may_batch(first, self.at.split.emitted, self.frontier.admits(Some(key))) { return Ok(None); }
        let members: Vec<_> = self.left.iter().skip(self.at.ordinal)
            .map(|s| s.as_ref().filter(|k| self.frontier.admits(Some(*k)))).collect();
        let probes = probes(&members)?;
        self.plan.unsettled = probes.len();
        if !first && probe_access(self.plan) != ProbeAccess::Batch { return Ok(None); }
        let slot = equality_step::window_slot(first);
        *self.windows.get_mut(slot).ok_or_else(|| invalid("Missing equality window"))? = None;
        self.pending = Pending::Batch { slot, probes };
        Ok(Some(Request::Batch { members, existence: !shows_right(self.mode) }))
    }

    fn ask_run(&mut self, key: &'a K) -> Request<'a, K, C> {
        let skip = self.at.split.run_skip;
        let replay = skip != 0;
        let limit = equality_step::run_limit(skip, !shows_right(self.mode), self.plan.room);
        self.strategy(if replay { ResumeStrategy::RunSplitResume } else { ResumeStrategy::RunCursorSeek });
        self.pending = Pending::Run { limit };
        Request::Run { key, after: self.at.run.clone(), limit, replay }
    }

    pub fn batch(&mut self, keys: Vec<Option<K>>, below: Option<K>, rows: B) -> Result<()> {
        let Pending::Batch { slot, probes } = std::mem::replace(&mut self.pending, Pending::Failed) else {
            return Err(invalid("Unexpected equality batch"));
        };
        let from = *probes.first().ok_or_else(|| invalid("Missing equality probes"))?;
        validate_batch_keys(&probes, &keys, below.as_ref())?;
        let (settled, frontier) = Frontier::opened(from.clone(), below.clone());
        self.plan.batched(settled);
        self.frontier = frontier;
        *self.windows.get_mut(slot).ok_or_else(|| invalid("Missing equality window"))? = Some(Window { from, below, keys, rows });
        self.pending = Pending::Ready;
        Ok(())
    }

    pub fn run(&mut self, rows: B, count: usize, next: Option<C>,
        mut digest: impl FnMut(&B, usize) -> Option<[u8; 32]>,
    ) -> Result<()> {
        let Pending::Run { limit } = std::mem::replace(&mut self.pending, Pending::Failed) else {
            return Err(invalid("Unexpected equality run"));
        };
        if equality_step::refuses_run(count, limit, next.is_some() && self.at.run == next) {
            return Err(invalid("Invalid equality run progress"));
        }
        match equality_step::run_reply(count, next.is_some(), self.at.split.run_skip) {
            RunReply::Empty => self.pass_empty(next),
            RunReply::Replay => self.replay(&rows, count, next, &mut digest)?,
            RunReply::Offer => self.offer_run(rows, count, next),
        }
        Ok(())
    }

    /// Goes on behind a reply without a row, or ends the request after too many of them.
    fn pass_empty(&mut self, next: Option<C>) {
        self.at.run = next;
        self.empty += 1;
        if !equality_step::gives_up(self.empty, MAX_SEEK_EMPTY_WINDOWS) {
            self.pending = Pending::Ready;
            return;
        }
        self.pending = Pending::Done;
        if self.accepted == 0 {
            self.strategy = Some(ResumeStrategy::SeekProgressEmpty);
        }
    }

    /// Proves the emitted prefix by the rows of a reply. The last of them settles the evidence.
    fn replay(
        &mut self, rows: &B, count: usize, next: Option<C>, digest: &mut impl FnMut(&B, usize) -> Option<[u8; 32]>,
    ) -> Result<()> {
        let split = &mut self.at.split;
        (split.run_behind, _) = extended(split.run_behind, rows, 0..count, digest)?;
        split.run_skip = equality_step::still_skipped(split.run_skip, count);
        if split.run_skip == 0 {
            *split = split.verify_skip(split.run_behind)?;
        }
        self.at.run = Some(next.ok_or_else(|| invalid("Short equality replay"))?);
        self.pending = Pending::Ready;
        Ok(())
    }

    fn offer_run(&mut self, rows: B, count: usize, next: Option<C>) {
        let left = self.at.ordinal;
        let shown = count > 0 && shows_right(self.mode);
        let n = equality_step::offered_pairs(count, self.at.split.emitted, emissions(self.mode, count));
        let pairs = (0..n).map(|i| Pair { left, right: shown.then_some(i) }).collect();
        self.pending = Pending::Offer { pairs, source: Source::Run { rows, next } };
    }

    pub fn offer(&self) -> Result<Offer<'_, B>> {
        let Pending::Offer { pairs, source } = &self.pending else {
            return Err(invalid("Missing equality offer"));
        };
        let (rows, receipt) = match source {
            Source::Batch { slot, receipt, .. } => (self.windows.get(*slot).and_then(Option::as_ref).map(|w| &w.rows), Some(*receipt)),
            Source::Run { rows, .. } => (Some(rows), None),
            Source::Null => (None, None),
        };
        Ok(Offer { pairs, rows, receipt })
    }

    /// Commit only the accepted prefix. A rejected first pair is legal
    /// after a previous window contributed output to the caller's page.
    pub fn accept(&mut self, count: usize, mut digest: impl FnMut(&B, usize) -> Option<[u8; 32]>) -> Result<()> {
        let Pending::Offer { pairs, source } = std::mem::replace(&mut self.pending, Pending::Failed) else {
            return Err(invalid("Unexpected equality feedback"));
        };
        let accepted = pairs.get(..count).ok_or_else(|| invalid("Invalid equality prefix"))?;
        let stop = pairs.get(count).map(|pair| pair.left);
        let start = self.at.ordinal;
        let (resume, goes_on) = source.behind();
        let end = equality_step::accepted_end(stop, resume, goes_on && shows_right(self.mode), start);
        self.settle_slots(accepted, end);
        match source {
            Source::Batch { slot, .. } => self.split_batch(slot, accepted, &mut digest)?,
            Source::Run { rows, next } if end == start => self.split_run(&rows, next, accepted, stop.is_some(), &mut digest)?,
            Source::Run { .. } => self.plan.ran(),
            Source::Null => {},
        }
        self.pending = if stop.is_none() { Pending::Ready } else { Pending::Done };
        Ok(())
    }

    /// Counts what an accepted prefix gives and leaves out, and moves to the slot where it ends.
    fn settle_slots(&mut self, accepted: &[Pair], end: usize) {
        let start = self.at.ordinal;
        self.omitted += slots_without_pair(accepted, start, self.at.split.emitted > 0, end);
        self.accepted += accepted.len();
        self.plan.room -= accepted.len();
        if end != start { self.at = Position::at(end); }
    }

    /// Anchors the pairs of the last slot that a prefix of a batched window gave.
    fn split_batch(&mut self, slot: usize, accepted: &[Pair], digest: &mut impl FnMut(&B, usize) -> Option<[u8; 32]>) -> Result<()> {
        let window = self.windows.get(slot).and_then(Option::as_ref).ok_or_else(|| invalid("Missing equality window"))?;
        let end = self.at.ordinal;
        let rights = accepted.iter().filter(|p| p.left == end).filter_map(|p| p.right);
        let (behind, n) = extended(self.at.split.behind, &window.rows, rights, digest)?;
        self.at.split = self.at.split.split_in_batch(n, behind)?;
        Ok(())
    }

    /// Anchors the pairs that a prefix of a run gave. `stopped`: the reply had more of them.
    fn split_run(
        &mut self, rows: &B, next: Option<C>, accepted: &[Pair], stopped: bool,
        digest: &mut impl FnMut(&B, usize) -> Option<[u8; 32]>,
    ) -> Result<()> {
        let (behind, _) = extended(self.at.split.behind, rows, accepted.iter().filter_map(|p| p.right), digest)?;
        self.at.split = if stopped {
            self.at.split.split_after_anchor(accepted.len(), behind)?
        } else {
            self.at.run = next;
            self.at.split.advance_anchored(accepted.len(), behind)?
        };
        Ok(())
    }

    pub fn finish(self) -> Result<(Position<C>, usize, Option<ResumeStrategy>)> {
        if !matches!(self.pending, Pending::Done) {
            return Err(invalid("Unfinished equality traversal"));
        }
        Ok((self.at, self.omitted, self.strategy))
    }
}

/// An unfinished scan proves existence only with an admitted witness.
pub fn settled(existence: bool, rows: usize, done: bool) -> bool {
    equality_step::is_settled(existence, rows, done)
}

/// The final run of an unfinished ordered batch may straddle its boundary.
pub fn batch_bound<K: Ord + Clone>(keys: &[Option<K>], least: &K, done: bool) -> Result<(usize, Option<K>)> {
    if !keys.is_sorted() || keys.first().is_some_and(Option::is_none) {
        return Err(invalid("Invalid equality batch order"));
    }
    if done { return Ok((keys.len(), None)); }
    let last = keys.last().and_then(Option::as_ref).unwrap_or(least);
    Ok((before_last_key(keys), Some(last.clone())))
}

#[cfg(test)]
mod tests {
    use crate::{model::Value, query::equijoin::{JoinKey, Mode}};
    use super::{batch_bound, settled, MAX_SEEK_EMPTY_WINDOWS, Position, Request, ResumeStrategy, Traversal};
    use crate::operators::query::equijoin::{composite_batch, composite_group, composite_run};
    use rtdb_value::error::Result;

    type Walk<'a> = Traversal<'a, u8, Vec<u8>, usize>;

    fn digest(rows: &Vec<u8>, i: usize) -> Option<[u8; 32]> {
        rows.get(i).map(|&v| [v; 32])
    }

    #[test]
    fn only_successful_feedback_can_finish_a_split() -> Result<()> {
        let left = [Some(2), Some(1)];
        let mut bad = Walk::open(&left, Mode::Inner, Position::at(0), 3)?;
        bad.request(digest)?;
        assert!(bad.batch(vec![Some(2), Some(1)], None, vec![7, 8]).is_err());
        assert!(bad.request(digest).is_err());
        assert!(bad.finish().is_err());

        let mut at = Position::at(0);
        at.run = Some(8);
        let mut run = Walk::open(&left, Mode::Inner, at, 3)?;
        run.request(digest)?;
        assert!(run.run(vec![], 0, Some(8), digest).is_err());
        assert!(run.finish().is_err());

        for accepted in [1, 4] {
            let mut walk = Walk::open(&left, Mode::Inner, Position::at(0), 3)?;
            walk.request(digest)?;
            walk.batch(vec![Some(2); 3], None, vec![7, 8, 9])?;
            walk.request(digest)?;
            assert_eq!(walk.offer()?.pairs.len(), 3);
            if accepted == 4 {
                assert!(walk.accept(accepted, digest).is_err());
                assert!(walk.finish().is_err());
            } else {
                walk.accept(accepted, digest)?;
                let (at, omitted, _) = walk.finish()?;
                assert_eq!((at.ordinal, at.split.emitted, omitted), (0, 1, 0));
                let mut tail = Walk::open(&left, Mode::Inner, at, 3)?;
                tail.request(digest)?;
                tail.batch(vec![Some(2); 3], None, vec![7, 8, 9])?;
                tail.request(digest)?;
                let indices: Vec<_> = tail.offer()?.pairs.iter().map(|p| p.right).collect();
                assert_eq!(indices, [Some(1), Some(2)]);
                tail.accept(2, digest)?;
                assert!(matches!(tail.request(digest)?, Request::Done));
                assert_eq!(tail.finish()?.1, 1);
            }
        }
        Ok(())
    }

    #[test]
    fn splits_replay_only_the_unanchored_suffix_across_filtered_gaps() -> Result<()> {
        for mode in [Mode::Inner, Mode::Left] {
            let left = [Some(1), Some(2), Some(3)];
            let mut first = Walk::open(&left, mode, Position::at(0), 6)?;
            assert!(matches!(first.request(digest)?, Request::Batch { .. }));
            first.batch(vec![Some(1); 5], None, vec![1, 2, 3, 4, 5])?;
            assert!(matches!(first.request(digest)?, Request::Offer));
            first.accept(2, digest)?;
            let (at, omitted, _) = first.finish()?;
            assert_eq!((at.split.run_skip, omitted), (2, 0));
            let mut changed = Walk::open(&left, mode, at.clone(), 1)?;
            changed.request(digest)?;
            changed.batch(vec![Some(1); 5], None, vec![2, 1, 3, 4, 5])?;
            assert!(changed.request(digest).is_err());

            let mut small = Walk::open(&left, mode, at, 4)?;
            small.request(digest)?;
            small.batch(vec![], Some(1), vec![])?;
            assert!(matches!(small.request(digest)?, Request::Run { limit: 2, replay: true, .. }));
            small.run(vec![1], 1, Some(1), digest)?;
            for i in 1..=MAX_SEEK_EMPTY_WINDOWS {
                assert!(matches!(small.request(digest)?, Request::Run { after: Some(cursor), limit: 1, .. } if cursor == i));
                small.run(vec![], 0, Some(i + 1), digest)?;
            }
            let (partial, omitted, strategy) = small.finish()?;
            assert_eq!((partial.split.run_skip, omitted, strategy), (1, 0, Some(ResumeStrategy::SeekProgressEmpty)));
            for (row, next) in [(9, Some(11)), (2, None)] {
                let mut bad = Walk::open(&left, mode, partial.clone(), 4)?;
                bad.request(digest)?;
                assert!(bad.run(vec![row], 1, next, digest).is_err());
            }
            let mut second = Walk::open(&left, mode, partial, 4)?;
            second.request(digest)?;
            second.run(vec![], 0, Some(10), digest)?;
            second.request(digest)?;
            second.run(vec![2], 1, Some(11), digest)?;
            assert!(matches!(second.request(digest)?, Request::Run { replay: false, .. }));
            second.run(vec![3, 4, 5], 3, None, digest)?;
            second.accept(1, digest)?;
            let (at, _, _) = second.finish()?;
            assert_eq!((at.run, at.split.emitted, at.split.run_skip), (Some(11), 3, 1));
            let mut last = Walk::open(&left, mode, at, 5)?;
            assert!(matches!(last.request(digest)?, Request::Run { after: Some(11), limit: 1, .. }));
            last.run(vec![3], 1, Some(12), digest)?;
            last.request(digest)?;
            last.run(vec![4, 5], 2, Some(13), digest)?;
            last.accept(2, digest)?;
            last.request(digest)?;
            last.run(vec![], 0, None, digest)?;
            assert!(last.offer()?.pairs.is_empty());
            last.accept(0, digest)?;
            assert!(matches!(last.request(digest)?, Request::Batch { members, .. } if members == [Some(&2), Some(&3)]));
            last.batch(vec![Some(3)], None, vec![6])?;
            last.request(digest)?;
            let pairs = last.offer()?.pairs;
            assert_eq!(pairs.last().unwrap().left, 2);
            let n = pairs.len();
            last.accept(n, digest)?;
            assert!(matches!(last.request(digest)?, Request::Done));
            assert_eq!(last.finish()?.1, usize::from(mode == Mode::Inner));
        }
        Ok(())
    }

    #[test]
    fn null_misses_and_filtered_runs_settle_once_in_all_modes() -> Result<()> {
        assert!(!settled(true, 0, false));
        assert_eq!(batch_bound(&[Some(1), Some(2), Some(2)], &1, false)?, (1, Some(2)));
        for mode in [Mode::Inner, Mode::Left, Mode::Semi, Mode::Anti] {
            let left = [None, Some(1)];
            let mut walk = Walk::open(&left, mode, Position::at(0), 3)?;
            walk.request(digest)?;
            let null = usize::from(matches!(mode, Mode::Left | Mode::Anti));
            assert_eq!(walk.offer()?.pairs.len(), null);
            walk.accept(null, digest)?;
            walk.request(digest)?;
            walk.batch(vec![], Some(1), vec![])?;
            for i in 0..MAX_SEEK_EMPTY_WINDOWS {
                assert!(matches!(walk.request(digest)?, Request::Run { .. }));
                walk.run(vec![], 0, Some(i + 1), digest)?;
            }
            let (at, omitted, _) = walk.finish()?;
            assert_eq!((at.ordinal, omitted), (1, 1 - null));
            let mut tail = Walk::open(&left, mode, at, 1)?;
            tail.request(digest)?;
            tail.run(vec![7], 1, None, digest)?;
            let n = usize::from(mode != Mode::Anti);
            assert_eq!(tail.offer()?.pairs.len(), n);
            if n > 0 {
                assert_eq!(tail.offer()?.pairs[0].right, (mode != Mode::Semi).then_some(0));
            }
            tail.accept(n, digest)?;
            tail.request(digest)?;
            assert_eq!(tail.finish()?.1, 1 - n);
        }
        Ok(())
    }

    #[test]
    fn refusing_first_pair_leaves_its_ordinal_and_counts_only_prior_misses() -> Result<()> {
        let left = [Some(1), Some(2)];
        let mut walk = Walk::open(&left, Mode::Inner, Position::at(0), 2)?;
        walk.request(digest)?;
        walk.batch(vec![Some(2)], None, vec![4])?;
        walk.request(digest)?;
        walk.accept(0, digest)?;
        let (at, omitted, _) = walk.finish()?;
        assert_eq!((at.ordinal, at.split.emitted, omitted), (1, 0, 1));
        Ok(())
    }

    #[test]
    fn partial_index_preserves_ties_and_discards_the_entire_last_prefix() -> Result<()> {
        let key = |x, y| JoinKey::new(vec![Value::Int64(x), Value::Int64(y)]).unwrap();
        let (a, b, c) = (key(1, 1), key(1, 2), key(2, 1));
        let probes = [&a, &b, &c];
        assert_eq!(composite_group(&probes, 1, false)?, 3);
        assert_eq!(composite_group(&probes, 2, false)?, 2);
        let keys = [b.clone(), a.clone(), key(1, 3), b.clone(), c.clone()].into_iter().map(Some).collect();
        let (_, rows, below) = composite_batch(&probes, 1, false, keys, vec![1, 2, 3, 4, 5])?;
        assert_eq!(rows, [2, 1, 4]);
        assert_eq!(below.as_ref(), Some(&c));
        assert_eq!(composite_run(&a, 1, false, vec![Some(b)], vec![1])?, (vec![], false));
        assert_eq!(composite_run(&a, 1, false, vec![Some(c)], vec![1])?, (vec![], true));
        Ok(())
    }
}
