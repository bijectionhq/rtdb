//! Logkeeper's synchronous root fetch, bridged onto the async store through one reused worker thread.
//!
//! `RootFetch::fetch_root` is synchronous and may be called on a runtime thread, where it cannot block on a future.
//! A [`BlockingFetch`] hands each fetch to its one worker thread, which drives it on the runtime, through a bounded queue:
//! a miss never starts a thread of its own, and a full queue answers at once instead of waiting.

use std::{future::Future, sync::mpsc, time::Duration};

/// How many fetches may wait for the worker before a further one is answered `None`.
pub const QUEUE: usize = 16;

type Job = Box<dyn FnOnce() + Send>;

/// One worker thread that runs queued fetches to completion on a runtime, on behalf of synchronous callers.
/// The worker ends once the last handle is dropped.
pub struct BlockingFetch {
    runtime: tokio::runtime::Handle,
    jobs: mpsc::SyncSender<Job>,
}

impl BlockingFetch {
    /// Starts the worker, which drives every fetch it is given on `runtime`.
    pub fn start(runtime: tokio::runtime::Handle) -> std::io::Result<Self> {
        let (jobs, queued) = mpsc::sync_channel::<Job>(QUEUE);
        std::thread::Builder::new().name("rtdb-root-fetch".into()).spawn(move || {
            for job in queued {
                job();
            }
        })?;
        Ok(Self { runtime, jobs })
    }

    /// Runs `fetch` on the worker and waits at most `bound` for its answer.
    /// `None` when the queue is full, the worker has ended, or `bound` passes first; a fetch that outlives its bound
    /// still completes on the worker, and its answer is dropped.
    pub fn run<T: Send + 'static>(&self, bound: Duration, fetch: impl Future<Output = T> + Send + 'static) -> Option<T> {
        let (sent, received) = mpsc::sync_channel(1);
        let runtime = self.runtime.clone();
        let job: Job = Box::new(move || {
            let answer = runtime.block_on(fetch);
            let _ = sent.send(answer);
        });
        self.jobs.try_send(job).ok()?;
        received.recv_timeout(bound).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    /// Occupies the worker until the returned sender is dropped or sent to.
    fn occupy(fetch: &BlockingFetch) -> mpsc::SyncSender<()> {
        let (release, held) = mpsc::sync_channel::<()>(0);
        let (started, running) = mpsc::sync_channel::<()>(0);
        fetch.jobs.try_send(Box::new(move || {
            started.send(()).unwrap();
            let _ = held.recv();
        })).unwrap();
        running.recv().unwrap();
        release
    }

    #[test]
    fn every_fetch_runs_on_the_one_worker() {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let fetch = BlockingFetch::start(runtime.handle().clone()).unwrap();
        let threads = Arc::new(Mutex::new(std::collections::HashSet::new()));
        let answers: Vec<_> = (0..64).map(|n| {
            let threads = Arc::clone(&threads);
            fetch.run(Duration::from_secs(5), async move {
                threads.lock().unwrap().insert(std::thread::current().id());
                tokio::task::yield_now().await;
                n
            })
        }).collect();
        assert_eq!(answers, (0..64).map(Some).collect::<Vec<_>>());
        assert_eq!(threads.lock().unwrap().len(), 1, "one reused thread serves every miss");
    }

    #[test]
    fn a_full_queue_answers_none_at_once() {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let fetch = BlockingFetch::start(runtime.handle().clone()).unwrap();
        let release = occupy(&fetch);
        let (finished, drained) = mpsc::sync_channel(1);
        for _ in 1..QUEUE {
            fetch.jobs.try_send(Box::new(|| {})).unwrap();
        }
        fetch.jobs.try_send(Box::new(move || finished.send(()).unwrap())).unwrap();
        let asked = std::time::Instant::now();
        assert_eq!(fetch.run(Duration::from_secs(30), async { 1 }), None);
        assert!(asked.elapsed() < Duration::from_secs(5), "a full queue does not wait out the bound");
        drop(release);
        drained.recv_timeout(Duration::from_secs(30)).unwrap();
        assert_eq!(fetch.run(Duration::from_secs(30), async { 2 }), Some(2), "the worker drains its queue and serves again");
    }

    #[test]
    fn a_fetch_past_its_bound_answers_none() {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let fetch = BlockingFetch::start(runtime.handle().clone()).unwrap();
        let release = occupy(&fetch);
        assert_eq!(fetch.run(Duration::from_millis(20), async { 1 }), None);
        drop(release);
        assert_eq!(fetch.run(Duration::from_secs(30), async { 2 }), Some(2));
    }
}
