//! One reader of several selections, who reads again when one of them changes.
use std::{collections::BTreeSet, future::pending, sync::Arc, time::Duration};

use bijection_effects::{Monotonic, Tick};
use futures::{FutureExt, future::select_all};
use rtdb_client_api::CursorEnd;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::Anomaly;

use super::{Followed, FollowedPage, Follower};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod subscription_step;

/// Why a reader reads again.
#[derive(Clone, Debug, PartialEq)]
pub enum Wake {
    Touched(Touched),
    /// Everything that was read is read again. After a restore the subscription goes on from its `at` by itself, so a read at that
    /// version or later misses nothing. After an expiry it needs [`Subscription::rearm`], and says the same until then.
    Ended(CursorEnd),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Touched {
    /// A read at this cut or later shows every change that is told here.
    pub at: rtdb_client_api::Cut,
    /// The selections that changed, by their place in the order in which they were given.
    pub selections: BTreeSet<usize>,
}

impl Touched {
    fn add(&mut self, selection: usize, page: &FollowedPage) {
        self.move_to(page.through);
        self.selections.insert(selection);
    }

    fn merge(&mut self, later: Self) {
        self.move_to(later.at);
        self.selections.extend(later.selections);
    }

    fn move_to(&mut self, told: rtdb_client_api::Cut) {
        if subscription_step::moves_cut(self.at.basis.version().0, told.basis.version().0) { self.at = told; }
    }
}

pub struct Subscription {
    legs: Vec<Follower>,
    clock: Arc<dyn Monotonic>,
    /// A wake that waits for company, and until when.
    held: Option<(Touched, Tick)>,
}

impl Subscription {
    pub(super) fn new(legs: Vec<Follower>, clock: Arc<dyn Monotonic>) -> Self { Self { legs, clock, held: None } }

    /// Waits until one of the selections changes. Dropping the wait loses nothing.
    pub async fn wake(&mut self) -> Result<Wake, Anomaly> {
        if let Some((touched, _)) = self.held.take() { return Ok(Wake::Touched(touched)); }
        self.wait().await
    }

    async fn wait(&mut self) -> Result<Wake, Anomaly> {
        if self.legs.is_empty() { return pending().await; }
        let ((first, told), ..) = select_all(self.legs.iter_mut().enumerate().map(|(at, leg)| leg.next().map(move |told| (at, told)).boxed())).await;
        self.woken(first, told?)
    }

    /// Like [`Self::wake`], and gathers what else changes within `window` of the first change.
    pub async fn wake_within(&mut self, window: Duration) -> Result<Wake, Anomaly> {
        let clock = Arc::clone(&self.clock);
        loop {
            let Some(due) = self.held.as_ref().map(|(_, due)| *due) else {
                match self.wake().await? {
                    Wake::Touched(touched) => self.held = Some((touched, clock.now() + window)),
                    ended => return Ok(ended),
                }
                continue;
            };
            let woken = tokio::select! {
                biased;
                () = clock.sleep_until(due) => None,
                woken = self.wait() => Some(woken),
            };
            match woken {
                Some(Ok(Wake::Touched(later))) => if let Some((touched, _)) = &mut self.held { touched.merge(later); },
                // A read of everything answers the changes that were held too.
                Some(Ok(ended)) => {
                    self.held = None;
                    return Ok(ended);
                }
                // An error is told by the next wait, if it is still one.
                Some(Err(_)) | None => if let Some((touched, _)) = self.held.take() { return Ok(Wake::Touched(touched)); },
            }
        }
    }

    /// Waits until every change up to `version` is known. `None` says that there was none.
    pub async fn through(&mut self, version: Version) -> Result<Option<Wake>, Anomaly> {
        if let Some((touched, _)) = self.held.take() { return Ok(Some(Wake::Touched(touched))); }
        for at in 0..self.legs.len() {
            let Some(leg) = self.legs.get_mut(at) else { continue };
            if let Some(told) = leg.through(version).await? { return self.woken(at, told).map(Some); }
        }
        Ok(None)
    }

    /// The version up to which every change of every selection is known to the caller. None without a selection.
    pub fn covered_through(&self) -> Option<Version> {
        self.legs.iter().fold(None, |known, leg| Some(subscription_step::least_known(known, leg.covered_through().0))).map(Version)
    }

    /// Goes on from the version of a new read of everything.
    pub fn rearm(&mut self, basis: Version) {
        self.held = None;
        for leg in &mut self.legs { leg.resume(basis); }
    }

    /// Adds what the other selections already have to what the first one told, so that one read answers all of it.
    fn woken(&mut self, first: usize, told: Followed) -> Result<Wake, Anomaly> {
        let page = match told {
            Followed::Page(page) => page,
            Followed::Ended(end) => {
                if let CursorEnd::Restored(restore) = end { self.rearm(restore.at); }
                return Ok(Wake::Ended(end));
            }
        };
        Ok(Wake::Touched(self.gathered(first, &page)))
    }

    fn gathered(&mut self, first: usize, page: &FollowedPage) -> Touched {
        let mut touched = Touched { at: page.through, selections: BTreeSet::from([first]) };
        for (at, leg) in self.legs.iter_mut().enumerate() {
            if let Some(page) = leg.ready() { touched.add(at, &page); }
        }
        touched
    }
}
