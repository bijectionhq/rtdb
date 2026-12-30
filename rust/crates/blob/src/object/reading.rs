//! Protections read from the store, with the place at which each reading began.
//!
//! A deletion rests on lists that name nothing: no claim, no birth, no root. An absence is evidence only in a whole list,
//! and only in one that was read after the candidate's admission was observed. [`Listing`] is made by a reader that saw
//! the last page, and [`ReadSince::follows`] compares two places instead of trusting the order of the calls.

#[path = "reading_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reading_step;

use std::{future::Future, ops::Deref, sync::atomic::{AtomicU64, Ordering}};

pub use super::gathering::{Observed, ReadSince};
use super::{ListContinuation, ListPage, ListingWalk, gathering::{self, Page, Progress, after_page, is_whole}};
use rtdb_unit_contract::{error::{Error, Result}, key::ObjectKey};
use reading_step::{Span, began, ended, narrowed, spanned};

/// One order for the readings and probes of a process. It is no clock, so two draws never tie, and no value outlives the
/// process: a retry observes and reads again.
static ORDER: AtomicU64 = AtomicU64::new(1);

fn draw() -> u64 { ORDER.fetch_add(1, Ordering::SeqCst) }

impl Observed {
    pub fn now() -> Self { Self(draw()) }
}

/// A value read after its place was drawn.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Dated<T> { span: Span, value: T }

impl<T> Dated<T> {
    /// Awaits `read`. A future sends nothing before it is polled, so every request that it makes follows the place.
    pub async fn read<E>(read: impl Future<Output = std::result::Result<T, E>>) -> std::result::Result<Self, E> {
        let since = ReadSince(draw());
        let value = read.await?;
        Ok(Self { span: spanned(since, Observed::now()), value })
    }

    pub fn since(&self) -> ReadSince { began(self.span) }

    /// The place at which the reading had ended. A list to which this value's protections can move is read after it.
    pub fn answered(&self) -> Observed { ended(self.span) }

    pub fn into_value(self) -> T { self.value }

    /// What follows from this value and from requests made since. It keeps the place.
    pub fn map<U>(self, derive: impl FnOnce(T) -> U) -> Dated<U> {
        Dated { span: self.span, value: derive(self.value) }
    }

    /// The value, holding only from the earlier of its own place and `other`.
    #[must_use]
    pub fn joined(self, other: ReadSince) -> Self {
        Self { span: narrowed(self.span, other), value: self.value }
    }
}

impl<T> Deref for Dated<T> {
    type Target = T;
    fn deref(&self) -> &T { &self.value }
}

/// A list of which every page was read. What it does not name was not there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listing<T>(Dated<T>);

impl<T> Listing<T> {
    pub fn into_value(self) -> T { self.0.into_value() }

    /// What follows from the whole list and from requests made since.
    pub fn map<U>(self, derive: impl FnOnce(T) -> U) -> Listing<U> { Listing(self.0.map(derive)) }

    /// [`Self::map`] from a list that the caller keeps.
    pub fn with<U>(&self, value: U) -> Listing<U> { Listing(Dated { span: self.0.span, value }) }

    #[must_use]
    pub fn joined(self, other: ReadSince) -> Self { Self(self.0.joined(other)) }
}

impl<T> Deref for Listing<T> {
    type Target = Dated<T>;
    fn deref(&self) -> &Dated<T> { &self.0 }
}

/// A listing under way. It takes the provider's answer for each page, a refusal included.
pub struct Gathering<T> { since: ReadSince, walk: ListingWalk, progress: Progress, held: T }

impl<T> Gathering<T> {
    pub fn begin(held: T) -> Self {
        Self { since: ReadSince(draw()), walk: ListingWalk::begin(), progress: Progress::Open, held }
    }

    /// The place to ask for a page from ([`ListingWalk::asks`]). `None` once the last page was taken.
    pub fn asks(&self) -> Option<Option<&ListContinuation>> { self.walk.asks() }

    /// Takes the answer to one page request. A refused page, or a continuation that repeats, breaks the listing for good.
    pub fn take(&mut self, page: Result<ListPage>, prefix: Option<&ObjectKey>) -> Result<ListPage> {
        let page = page.and_then(|page| {
            self.walk.advance(page.next.clone(), prefix)?;
            Ok(page)
        });
        self.progress = after_page(self.progress, match &page {
            Err(_) => Page::Refused,
            Ok(page) if page.next.is_some() => Page::More,
            Ok(_) => Page::Last,
        });
        page
    }

    pub fn held(&mut self) -> &mut T { &mut self.held }

    /// The list, once its last page was taken. An unfinished or broken one is refused.
    pub fn finish(self, prefix: Option<&ObjectKey>) -> Result<Listing<T>> {
        if !is_whole(self.progress) {
            return Err(Error::InvalidInventory { key: prefix.map_or_else(|| "/".into(), ToString::to_string) });
        }
        Ok(Listing(Dated { span: spanned(self.since, Observed::now()), value: self.held }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn page(next: Option<&str>) -> Result<ListPage> {
        Ok(ListPage { entries: Vec::new(), next: next.map(ListContinuation::new) })
    }

    fn refused() -> Result<ListPage> {
        Err(Error::Remote { key: "claims".into(), message: "slow down".into() })
    }

    #[test]
    fn only_a_listing_with_its_last_page_is_whole() {
        let mut whole = Gathering::begin(7);
        whole.take(page(Some("a")), None).unwrap();
        whole.take(page(None), None).unwrap();
        assert_eq!(whole.finish(None).unwrap().into_value(), 7);
    }

    #[test]
    fn a_truncated_listing_is_refused() {
        let mut truncated = Gathering::begin(());
        assert!(Gathering::begin(()).finish(None).is_err());
        truncated.take(page(Some("a")), None).unwrap();
        assert!(truncated.finish(None).is_err());
    }

    #[test]
    fn a_failed_page_never_reads_as_an_empty_one() {
        let mut failed = Gathering::begin(());
        assert!(failed.take(refused(), None).is_err());
        failed.take(page(None), None).unwrap();
        assert!(failed.finish(None).is_err());
        let mut repeated = Gathering::begin(());
        repeated.take(page(Some("a")), None).unwrap();
        assert!(repeated.take(page(Some("a")), None).is_err());
        repeated.take(page(None), None).unwrap();
        assert!(repeated.finish(None).is_err());
    }

    #[test]
    fn a_reading_that_began_before_the_probe_does_not_follow_it() {
        let whole = || {
            let mut listing = Gathering::begin(());
            listing.take(page(None), None).unwrap();
            listing.finish(None).unwrap()
        };
        let before = whole();
        // The place is that of the first request, so an answer after the probe does not help.
        let mut across = Gathering::begin(());
        let probe = Observed::now();
        across.take(page(None), None).unwrap();
        let after = whole();
        assert!(!before.since().follows(probe));
        assert!(!across.finish(None).unwrap().since().follows(probe));
        assert!(after.since().follows(probe));
        assert!(!after.joined(before.since()).since().follows(probe));
    }
}
