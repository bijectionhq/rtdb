//! Closure evidence stays private to the custodian. The source must retain
//! the publication hold through the entire synchronous consumer call.
use std::collections::BTreeSet;

use rtdb_history::archive::{Digest, Refusal, SourceTip};
use rtdb_typed::replication::observation::{CLOSURE_PAGE_UNITS, ClosurePage, Observation, PublicationSource, Request};

/// A private, immutable erasure lookup. The revision is stable for the
/// same closure set within a source birth and changes on linked closure.
/// This snapshot can drive denials. It never grants publication rights.
pub struct Index {
    revision: Digest,
    contains: Box<dyn Fn(&Digest) -> bool + Send + Sync>,
}

impl Index {
    pub fn new(revision: Digest, contains: impl Fn(&Digest) -> bool + Send + Sync + 'static) -> Self {
        Self { revision, contains: Box::new(contains) }
    }

    pub fn revision(&self) -> Digest { self.revision }

    /// Append-only within a source birth. This counts the exact selection
    /// without materializing another set at the end of a multi-page census.
    pub fn affected_count(&self, dependencies: &BTreeSet<Digest>) -> usize {
        dependencies.iter().filter(|id| (self.contains)(id)).count()
    }

    pub fn affected(&self, dependencies: &BTreeSet<Digest>) -> BTreeSet<Digest> {
        dependencies.iter().filter(|id| (self.contains)(id)).copied().collect()
    }

    /// Page by the last *examined* dependency, including when none were
    /// closed. The signed caller cursor binds the revision and selection.
    pub fn page(&self, dependencies: &BTreeSet<Digest>, after: Option<Digest>)
        -> (Vec<Digest>, Option<Digest>) {
        use std::ops::Bound::{Excluded, Unbounded};
        let lower = after.map_or(Unbounded, Excluded);
        let mut ids = dependencies.range((lower, Unbounded));
        let mut page = Vec::new();
        let mut last = None;
        for id in ids.by_ref().take(CLOSURE_PAGE_UNITS) {
            last = Some(*id);
            if (self.contains)(id) { page.push(*id); }
        }
        (page, if ids.next().is_some() { last } else { None })
    }
}

/// A source that can lend an authoritative observation synchronously.
/// Only an admitted database or family member with a synchronous answer
/// guard can lend this capability. A remote capture alone cannot stand in
/// for the owner's loan when checkpointing or disclosing a result.
pub trait Source: PublicationSource {
    fn with_closure_index<T>(
        &self, prior: &SourceTip, publish: impl FnOnce(u64, Index) -> T,
    ) -> Result<T, Refusal>;

    fn with_closures<T>(
        &self, prior: &SourceTip, publish: impl FnOnce(u64, BTreeSet<Digest>) -> T,
    ) -> Result<T, Refusal>;
}

/// Observe one authenticated page of an independently signed dependency
/// inventory. The answer commits to its manifest, ordinal and terminal bit.
/// The custodian must retain the first revision until completing the walk.
pub async fn observed_page<T>(
    source: &(impl PublicationSource + ?Sized), page: ClosurePage,
    publish: impl FnOnce(u64, Digest, BTreeSet<Digest>) -> T,
) -> Result<T, Refusal> {
    let request = Request::ReconcilePage(page);
    source.with_capture(request.clone(), |capture| {
        capture.check(&request)?;
        let Observation::ReconciledPage { revision, closed, .. } = capture.observation else {
            return Err(Refusal::Corrupt);
        };
        Ok(publish(capture.head.basis.position(), revision, closed))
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
#[test]
fn empty_page_advances_by_inspected_dependency() {
    let ids = (0..513u64).map(|i| {
        let mut id = [0; 32];
        id[..8].copy_from_slice(&i.to_be_bytes());
        id
    }).collect::<BTreeSet<_>>();
    let last = *ids.last().unwrap();
    let index = Index::new([1; 32], move |id| id == &last);
    let (page, next) = index.page(&ids, None);
    assert!(page.is_empty() && next.is_some());
    let (page, more) = index.page(&ids, next);
    assert!(page.is_empty() && more > next);
    assert_eq!(index.page(&ids, more), (vec![last], None));
}
