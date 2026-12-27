//! Closure evidence stays private to the custodian. The source must retain
//! the publication hold through the entire synchronous consumer call.
use std::{collections::{BTreeSet, VecDeque}, sync::Arc};

use rtdb_history::archive::{Digest, Refusal, SourceTip};
use rtdb_typed_model::replication::observation::{
    CLOSURE_PAGE_UNITS, ClosureBasis, ClosureCursor, ClosurePage, Observation, PublicationSource, Request,
};
use sha2::{Digest as _, Sha256};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod closure_w40_step;

use closure_w40_step::{self as step, Follows, PageEnd};

type Issuer = [u8; 16];

/// A suffix of first insertions into append-only issuer sets. This cache
/// grants no authority. Eviction or a cold reopen may cost another pass.
#[derive(Clone, Default)]
pub struct Recent(Arc<VecDeque<(Issuer, Digest)>>);

impl Recent {
    pub fn inserted(&mut self, issuer: Issuer, unit: Digest) {
        let changes = Arc::make_mut(&mut self.0);
        if step::evicts(changes.len(), CLOSURE_PAGE_UNITS) { changes.pop_front(); }
        changes.push_back((issuer, unit));
    }

    pub fn restrict(&self, keep: impl Fn(Issuer) -> bool) -> Self {
        Self(Arc::new(self.0.iter().copied().filter(|(issuer, _)| keep(*issuer)).collect()))
    }
}

/// A private, immutable erasure lookup. The revision is stable for the
/// same closure set within a source birth and changes on linked closure.
/// This snapshot can drive denials. It never grants publication rights.
pub struct Index {
    lineage: Vec<(Issuer, u64)>,
    recent: Recent,
    revision: Digest,
    count: u64,
    contains: Box<dyn Fn(&Digest) -> bool + Send + Sync>,
}

fn revision(lineage: &[(Issuer, u64)]) -> Digest {
    let mut hash = Sha256::new_with_prefix(b"rtdb/closure/lineage/v1");
    for (issuer, count) in lineage {
        hash.update(issuer);
        hash.update(count.to_be_bytes());
    }
    hash.finalize().into()
}

/// The decision only applies after every denial in this page is durable.
/// A changed prefix still allows all remaining pages to issue denials.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum End {
    Next(ClosureCursor),
    Revisit,
    Complete,
}

#[non_exhaustive]
pub struct Window {
    /// Updated proof of the prefix *before* this page, for an interrupted visit.
    pub prefix: Option<ClosureCursor>,
    pub closed: BTreeSet<Digest>,
    pub end: End,
}

impl Window {
    fn new(
        prefix: Option<ClosureCursor>, revision: Digest, lineage_count: Option<u64>,
        terminal: bool, units: &BTreeSet<Digest>, closed: BTreeSet<Digest>,
        unchanged: bool,
    ) -> Result<Self, Refusal> {
        let follows = prefix.map(|p| Follows {
            same_kind: p.lineage_count.is_some() == lineage_count.is_some(),
            past: units.first().is_some_and(|first| *first > p.through),
        });
        if !step::page_stands(follows, units.len(), CLOSURE_PAGE_UNITS, terminal, closed.is_subset(units)) {
            return Err(Refusal::InvalidHistory);
        }
        let ordinal = step::expected_ordinal(prefix.map(|p| p.ordinal));
        let revisit = step::revisits(prefix.map(|p| p.revisit), unchanged);
        let prefix = prefix.map(|p| ClosureCursor { revision, lineage_count, revisit, ..p });
        let end = match step::page_end(terminal, revisit) {
            PageEnd::Next => End::Next(ClosureCursor {
                ordinal: step::next_ordinal(ordinal).ok_or(Refusal::TooLarge)?,
                through: *units.last().ok_or(Refusal::InvalidHistory)?,
                revision, lineage_count, revisit,
            }),
            PageEnd::Revisit => End::Revisit,
            PageEnd::Complete => End::Complete,
        };
        Ok(Self { prefix, closed, end })
    }

    /// The caller authenticates the manifest page and its ledger cursor.
    pub fn observed(
        prefix: Option<ClosureCursor>, page: &ClosurePage, revision: Digest, closed: BTreeSet<Digest>,
    ) -> Result<Self, Refusal> {
        if page.ordinal != step::expected_ordinal(prefix.map(|p| p.ordinal)) { return Err(Refusal::InvalidHistory); }
        page.validate()?;
        Self::new(prefix, revision, None, page.terminal, &page.dependencies, closed,
            prefix.is_none_or(|p| p.revision == revision))
    }
}

impl Index {
    /// Lineage and the suffix must be sampled under the same writer guard.
    pub fn new(
        lineage: Vec<(Issuer, u64)>, recent: Recent,
        contains: impl Fn(&Digest) -> bool + Send + Sync + 'static,
    ) -> Self {
        let count = lineage.iter().map(|(_, count)| *count).sum();
        Self { revision: revision(&lineage), lineage, count, recent, contains: Box::new(contains) }
    }

    pub fn revision(&self) -> Digest { self.revision }

    /// Reconstruct the prior revision from at most one suffix. Distinct
    /// issuers can close the same unit. Count their insertions separately.
    /// Missing history always owes another walk.
    fn unchanged(&self, prior: Digest, count: u64, selected: impl Fn(&Digest) -> bool) -> bool {
        if self.revision == prior { return self.count == count; }
        let Some(mut left) = step::owed(self.count, count, self.recent.0.len()) else { return false };
        let mut lineage = self.lineage.clone();
        for (issuer, unit) in self.recent.0.iter().rev() {
            let Some((_, held)) = lineage.iter_mut().find(|(id, _)| id == issuer) else { continue };
            let Some(before) = step::undone(selected(unit), *held) else { return false };
            *held = before;
            left -= 1;
            if left == 0 { return revision(&lineage) == prior; }
        }
        false
    }

    /// Recheck a finished selection after the provider's final effects.
    pub fn covers(&self, previous: &Self, dependencies: &BTreeSet<Digest>) -> bool {
        self.unchanged(previous.revision, previous.count, |id| dependencies.contains(id))
    }

    /// Recheck a finished inventory without reopening its full manifest.
    pub fn covers_inventory(&self, previous: &Self, basis: &ClosureBasis) -> bool {
        self.unchanged(previous.revision, previous.count, |id| basis.scope().contains(id))
    }

    /// The caller authenticates the page including its inventory scope.
    pub fn inventory_page(&self, page: &ClosurePage, prefix: Option<ClosureCursor>) -> Result<Window, Refusal> {
        if page.ordinal != step::expected_ordinal(prefix.map(|p| p.ordinal)) { return Err(Refusal::InvalidHistory); }
        page.validate()?;
        let unchanged = prefix.is_none_or(|p| p.lineage_count.is_some_and(|count|
            self.unchanged(p.revision, count, |id| *id <= p.through && page.basis.scope().contains(id))));
        Window::new(prefix, self.revision, Some(self.count), page.terminal,
            &page.dependencies, self.affected(&page.dependencies), unchanged)
    }

    pub fn affected(&self, dependencies: &BTreeSet<Digest>) -> BTreeSet<Digest> {
        dependencies.iter().filter(|id| (self.contains)(id)).copied().collect()
    }

    /// Advance by the last inspected dependency, even for an empty match.
    pub fn page(&self, dependencies: &BTreeSet<Digest>, prefix: Option<ClosureCursor>) -> Result<Window, Refusal> {
        use std::ops::Bound::{Excluded, Unbounded};
        let lower = prefix.map_or(Unbounded, |p| Excluded(p.through));
        let mut ids = dependencies.range((lower, Unbounded));
        let units = ids.by_ref().take(CLOSURE_PAGE_UNITS).copied().collect();
        let closed = self.affected(&units);
        let unchanged = prefix.is_none_or(|p| p.lineage_count.is_some_and(|count|
            self.unchanged(p.revision, count, |id| *id <= p.through && dependencies.contains(id))));
        Window::new(prefix, self.revision, Some(self.count), ids.next().is_none(), &units, closed, unchanged)
    }
}

/// A source that can lend an authoritative observation synchronously.
/// Only an admitted database or family member with a synchronous answer
/// guard can lend this capability. A remote capture alone cannot stand in
/// for the owner's loan when checkpointing or disclosing a result.
pub trait Source: PublicationSource {
    /// Lend the live writer for a journal with no predecessor.
    fn with_standing<T>(&self, publish: impl FnOnce() -> T) -> Result<T, Refusal>;

    fn with_closure_index<T>(
        &self, prior: &SourceTip, publish: impl FnOnce(u64, Index) -> T,
    ) -> Result<T, Refusal>;

    fn with_closures<T>(
        &self, prior: &SourceTip, publish: impl FnOnce(u64, BTreeSet<Digest>) -> T,
    ) -> Result<T, Refusal>;
}

/// Observe one authenticated page of an independently signed dependency
/// inventory. The answer commits to its manifest, ordinal and terminal bit.
/// The custodian seals the returned continuation only after finishing this page.
pub async fn observed_page<T>(
    source: &(impl PublicationSource + ?Sized), prefix: Option<ClosureCursor>, page: ClosurePage,
    publish: impl FnOnce(u64, Digest, Window) -> T,
) -> Result<T, Refusal> {
    let request = Request::ReconcilePage(page);
    source.with_capture(request.clone(), |capture| {
        capture.check(&request)?;
        let Observation::ReconciledPage { revision, coverage, closed, .. } = capture.observation else {
            return Err(Refusal::Corrupt);
        };
        let Request::ReconcilePage(page) = request else { return Err(Refusal::Corrupt) };
        let window = Window::observed(prefix, &page, coverage, closed)?;
        Ok(publish(capture.head.basis.position(), revision, window))
    }).await?
}

/// Issue one authenticated request without exposing a detached release
/// capability. Even a stationary position may have newly closed units.
pub async fn observed<T>(
    source: &(impl PublicationSource + ?Sized), prior: &SourceTip,
    publish: impl FnOnce(u64, BTreeSet<Digest>) -> T,
) -> Result<T, Refusal> {
    let request = Request::Reconcile { prior: prior.clone() };
    source.with_capture(request.clone(), |capture| {
        capture.check(&request)?;
        let Observation::Reconciled { position, closed } = capture.observation else {
            return Err(Refusal::Corrupt);
        };
        Ok(publish(position, closed))
    }).await?
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn unit(i: u64) -> Digest {
        let mut id = [0; 32];
        id[..8].copy_from_slice(&i.to_be_bytes());
        id
    }

    #[test]
    fn empty_pages_advance_without_a_terminal_recount() -> Result<(), Refusal> {
        let ids = (0..513u64).map(unit).collect();
        let reads = Arc::new(AtomicUsize::new(0));
        let meter = reads.clone();
        let index = Index::new(vec![([1; 16], 1)], Recent::default(), move |id| {
            meter.fetch_add(1, Ordering::Relaxed);
            *id == unit(512)
        });
        let mut prefix = None;
        for ordinal in 1..=2 {
            let page = index.page(&ids, prefix)?;
            assert!(page.closed.is_empty());
            let End::Next(next) = page.end else { panic!("missed continuation") };
            assert_eq!(next.ordinal, ordinal);
            assert_eq!(next.through, unit(ordinal * 256 - 1));
            assert_eq!(reads.swap(0, Ordering::Relaxed), CLOSURE_PAGE_UNITS);
            prefix = Some(next);
        }
        let last = index.page(&ids, prefix)?;
        assert_eq!(last.closed, BTreeSet::from([unit(512)]));
        assert_eq!(last.end, End::Complete);
        assert!(index.covers(&index, &ids));
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        Ok(())
    }

    #[test]
    fn only_a_proven_unchanged_prefix_survives_movement() -> Result<(), Refusal> {
        let ids = (0..257u64).map(unit).collect();
        let source = [1; 16];
        let ancestor = [2; 16];
        let prior = Index::new(vec![(source, 0), (ancestor, 0)], Recent::default(), |_| false);
        let End::Next(first) = prior.page(&ids, None)?.end else { panic!("missing first page") };
        let mut recent = Recent::default();
        recent.inserted(ancestor, unit(999));
        recent.inserted([9; 16], unit(3)); // outside this lineage
        let now = Index::new(vec![(source, 0), (ancestor, 1)], recent.clone(), |id| *id == unit(999));
        assert!(now.covers(&prior, &ids));
        assert_eq!(now.page(&ids, Some(first))?.end, End::Complete);

        recent.inserted(source, unit(256)); // the current page can process it
        let late = Index::new(vec![(source, 1), (ancestor, 1)], recent.clone(),
            |id| *id == unit(999) || *id == unit(256));
        let page = late.page(&ids, Some(first))?;
        assert_eq!(page.closed, BTreeSet::from([unit(256)]));
        assert_eq!(page.end, End::Complete);
        assert!(!late.covers(&now, &ids));

        recent.inserted(ancestor, unit(1)); // already visited
        let changed = Index::new(vec![(source, 1), (ancestor, 2)], recent,
            |id| *id == unit(999) || *id == unit(256) || *id == unit(1));
        let moved = changed.page(&ids, page.prefix)?;
        assert_eq!(moved.end, End::Revisit);
        assert_eq!(changed.page(&ids, moved.prefix)?.end, End::Revisit);
        assert!(!changed.covers(&late, &ids));
        Ok(())
    }

    #[test]
    fn missing_delta_or_changed_lineage_cannot_acknowledge() -> Result<(), Refusal> {
        let ids = (0..257u64).map(unit).collect();
        let prior = Index::new(vec![([1; 16], 0)], Recent::default(), |_| false);
        let End::Next(first) = prior.page(&ids, None)?.end else { panic!("missing first page") };
        let mut tail = Recent::default();
        for n in 0..=CLOSURE_PAGE_UNITS { tail.inserted([1; 16], unit(500 + n as u64)); }
        for current in [
            Index::new(vec![([1; 16], 257)], tail, |id| *id >= unit(500)),
            Index::new(vec![([1; 16], 1)], Recent::default(), |id| *id == unit(777)),
            Index::new(vec![([2; 16], 0)], Recent::default(), |_| false),
        ] {
            assert_eq!(current.page(&ids, Some(first))?.end, End::Revisit);
            assert!(!current.covers(&prior, &ids));
        }
        Ok(())
    }
}
