use std::{ops::Range, sync::{Arc, atomic::{AtomicBool, AtomicUsize, Ordering}}};

use rtdb_columnar::MemoryReservation;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::{Error, Result, RetainedBytes};

pub(super) struct Fetch {
    pub blocks: Range<u64>,
    pub idle: CancellationToken,
    subscribers: AtomicUsize,
    demand: AtomicBool,
    result: watch::Receiver<Option<Result<RetainedBytes>>>,
    _charge: Arc<MemoryReservation>,
}

pub(super) struct Subscription(Arc<Fetch>);
pub(super) struct Completion(watch::Sender<Option<Result<RetainedBytes>>>);

impl Completion {
    pub fn finish(self, result: Result<RetainedBytes>) { self.0.send_replace(Some(result)); }
}

impl Fetch {
    pub fn new(blocks: Range<u64>, charge: Arc<MemoryReservation>, idle: CancellationToken) -> (Arc<Self>, Subscription, Completion) {
        let (completion, result) = watch::channel(None);
        let fetch = Arc::new(Self {
            blocks, idle, subscribers: AtomicUsize::new(1),
            demand: AtomicBool::new(false), result, _charge: charge,
        });
        (Arc::clone(&fetch), Subscription(fetch), Completion(completion))
    }

    pub fn subscribe(self: &Arc<Self>) -> Option<Subscription> {
        self.subscribers.fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
            (count != 0).then(|| count.checked_add(1)).flatten()
        }).ok()?;
        Some(Subscription(Arc::clone(self)))
    }

    pub fn prioritize(&self) { self.demand.store(true, Ordering::Relaxed); }
    pub fn is_demand(&self) -> bool { self.demand.load(Ordering::Relaxed) }

    pub async fn read(&self) -> Result<RetainedBytes> {
        self.prioritize();
        let mut result = self.result.clone();
        let ready = result.wait_for(Option::is_some).await
            .map_err(|_| Error::Closed("cache fetch was dropped".into()))?;
        match ready.as_ref().expect("the fetch settled") {
            Ok(bytes) => Ok(bytes.share()),
            Err(error) => Err(error.clone()),
        }
    }
}

impl Subscription {
    pub fn prioritize(&self) { self.0.prioritize(); }
    pub fn blocks(&self) -> &Range<u64> { &self.0.blocks }
    pub async fn read(&self) -> Result<RetainedBytes> { self.0.read().await }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if self.0.subscribers.fetch_sub(1, Ordering::AcqRel) == 1 { self.0.idle.cancel(); }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_columnar::MemoryBudget;
    use tokio_util::sync::CancellationToken;

    use super::Fetch;
    use crate::Error;

    #[tokio::test]
    async fn dropping_the_completion_owner_wakes_subscribers() {
        let charge = MemoryBudget::new(1024).reserve(1).unwrap();
        let (fetch, first, completion) = Fetch::new(0..1, charge, CancellationToken::new());
        let second = fetch.subscribe().unwrap();
        drop(completion);
        for subscription in [first, second] {
            assert!(matches!(subscription.read().await, Err(Error::Closed(_))));
        }
    }
}
