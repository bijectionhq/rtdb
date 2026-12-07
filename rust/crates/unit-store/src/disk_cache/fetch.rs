use std::{ops::Range, sync::{Arc, atomic::{AtomicBool, AtomicUsize, Ordering}}};

use rtdb_budget::{credit::{BudgetAlloc, Credit, FundedVec, try_reserve}, memory::MemoryReservation};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use rtdb_blob::error::{Error, Result};
use crate::{ReadPriority, RetainedBytes};

pub(super) struct Fetch {
    pub range: Range<u64>,
    pub idle: CancellationToken,
    subscribers: AtomicUsize,
    interactive: AtomicUsize,
    demand: AtomicBool,
    result: watch::Receiver<Progress>,
    credit: Credit,
    _charge: Arc<MemoryReservation>,
}

pub(super) struct Subscription {
    fetch: Arc<Fetch>,
    priority: ReadPriority,
}

struct Progress {
    next: u64,
    end: u64,
    chunks: FundedVec<(u64, RetainedBytes)>,
    terminal: Option<Result<()>>,
}

impl Progress {
    fn chunk_at(&self, offset: u64) -> Option<&(u64, RetainedBytes)> {
        let next = self.chunks.partition_point(|(start, _)| *start <= offset);
        self.chunks.get(next.checked_sub(1)?).filter(|(start, bytes)| offset - start < bytes.len() as u64)
    }

    fn readable_at(&self, offset: u64) -> Option<&(u64, RetainedBytes)> {
        self.chunk_at(offset).filter(|(start, bytes)| {
            start + (bytes.len() as u64) < self.end || matches!(&self.terminal, Some(Ok(())))
        })
    }
}

#[derive(Clone)]
pub(super) struct Completion(watch::Sender<Progress>);

impl Completion {
    pub fn publish(&self, range: Range<u64>, bytes: RetainedBytes) -> Result<()> {
        let mut allocation_error = None;
        let accepted = self.0.send_if_modified(|progress| {
            if range.start != progress.next || range.end > progress.end
                || range.end.checked_sub(range.start) != Some(bytes.len() as u64) || bytes.is_empty()
            {
                return false;
            }
            if try_reserve(&mut progress.chunks, 1).is_err() {
                let memory = progress.chunks.allocator().budget();
                allocation_error = Some(Error::MemoryLimit {
                    requested: std::mem::size_of::<(u64, RetainedBytes)>(),
                    limit: memory.limit_bytes(),
                    retained: memory.used_bytes(),
                });
                return false;
            }
            progress.chunks.push((range.start, bytes));
            progress.next = range.end;
            true
        });
        if let Some(error) = allocation_error { return Err(error); }
        if accepted { Ok(()) } else { Err(Error::Task("Provider returned an invalid scan chunk".into())) }
    }

    pub fn finish(self, result: Result<()>) {
        self.0.send_modify(|progress| {
            progress.terminal = Some(result.and_then(|()| {
                if progress.next == progress.end { Ok(()) } else { Err(Error::Task("Provider left incomplete scan coverage".into())) }
            }));
        });
    }
}

impl Fetch {
    pub fn state_bytes() -> usize {
        std::mem::size_of::<Self>() + std::mem::size_of::<Progress>()
    }

    pub fn allocator(&self) -> BudgetAlloc { self.credit.allocator() }

    pub fn new(range: Range<u64>, charge: Arc<MemoryReservation>, idle: CancellationToken, priority: ReadPriority) -> (Arc<Self>, Subscription, Completion) {
        let credit = Credit::new(charge.budget());
        let (completion, result) = watch::channel(Progress {
            next: range.start, end: range.end, chunks: FundedVec::new_in(credit.allocator()), terminal: None,
        });
        let fetch = Arc::new(Self {
            range, idle, subscribers: AtomicUsize::new(1),
            interactive: AtomicUsize::new(usize::from(priority == ReadPriority::Interactive)),
            demand: AtomicBool::new(false), result, credit, _charge: charge,
        });
        (Arc::clone(&fetch), Subscription { fetch, priority }, Completion(completion))
    }

    pub fn subscribe(self: &Arc<Self>, priority: ReadPriority) -> Option<Subscription> {
        let mut count = self.subscribers.load(Ordering::Acquire);
        loop {
            if count == 0 { return None; }
            let next = count.checked_add(1)?;
            match self.subscribers.compare_exchange_weak(count, next, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => break,
                Err(current) => count = current,
            }
        }
        if priority == ReadPriority::Interactive { self.interactive.fetch_add(1, Ordering::Release); }
        Some(Subscription { fetch: Arc::clone(self), priority })
    }

    pub(crate) fn prioritize(&self) { self.demand.store(true, Ordering::Relaxed); }
    pub(crate) fn is_demand(&self) -> bool { self.demand.load(Ordering::Relaxed) }
    pub(crate) fn is_interactive(&self) -> bool { self.interactive.load(Ordering::Acquire) != 0 }

    pub fn covered(&self, range: Range<u64>) -> Option<RetainedBytes> {
        let progress = self.result.borrow();
        let (start, bytes) = progress.chunk_at(range.start)?;
        let end = usize::try_from(range.end - start).ok()?;
        (end <= bytes.len()).then(|| bytes.slice((range.start - start) as usize..end))
    }
}

impl Subscription {
    pub(crate) fn prioritize(&self) { self.fetch.prioritize(); }

    pub async fn read(&self) -> Result<()> {
        self.prioritize();
        let mut result = self.fetch.result.clone();
        let ready = result.wait_for(|progress| progress.terminal.is_some()).await
            .map_err(|_| Error::Closed("cache fetch was dropped".into()))?;
        ready.terminal.as_ref().expect("the fetch settled").clone()
    }

    pub async fn read_at(&self, offset: u64) -> Result<(u64, RetainedBytes)> {
        self.prioritize();
        let mut result = self.fetch.result.clone();
        let ready = result.wait_for(|progress| progress.readable_at(offset).is_some() || progress.terminal.is_some()).await
            .map_err(|_| Error::Closed("cache fetch was dropped".into()))?;
        if let Some((start, bytes)) = ready.readable_at(offset) {
            return Ok((*start, bytes.share()));
        }
        if let Some(Err(error)) = &ready.terminal { return Err(error.clone()); }
        Err(Error::Task("Cache fetch left an uncovered scan offset".into()))
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if self.priority == ReadPriority::Interactive { self.fetch.interactive.fetch_sub(1, Ordering::Release); }
        if self.fetch.subscribers.fetch_sub(1, Ordering::AcqRel) == 1 { self.fetch.idle.cancel(); }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_budget::memory::MemoryBudget;
    use tokio_util::sync::CancellationToken;

    use super::Fetch;
    use rtdb_blob::error::Error;
    use crate::ReadPriority;

    #[test]
    fn progress_refuses_an_unfunded_chunk_before_publishing_it() {
        let memory = MemoryBudget::new(0);
        let charge = memory.reserve(0).unwrap();
        let (fetch, _first, completion) = Fetch::new(0..1, charge, CancellationToken::new(), ReadPriority::Interactive);
        let payload = crate::ReadReservation::funded(1, MemoryBudget::new(1).reserve(1).unwrap(), None);
        let bytes = payload.retain_part(bytes::Bytes::from_static(b"x")).unwrap();
        assert!(matches!(completion.publish(0..1, bytes), Err(Error::MemoryLimit { .. })));
        assert!(fetch.covered(0..1).is_none());
    }

    #[tokio::test]
    async fn dropping_the_completion_owner_wakes_subscribers() {
        let charge = MemoryBudget::new(1024).reserve(1).unwrap();
        let (fetch, first, completion) = Fetch::new(0..1, charge, CancellationToken::new(), ReadPriority::Interactive);
        let second = fetch.subscribe(ReadPriority::Interactive).unwrap();
        drop(completion);
        for subscription in [first, second] {
            assert!(matches!(subscription.read().await, Err(Error::Closed(_))));
        }
    }
}
