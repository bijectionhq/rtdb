//! Appends whose outcomes a test holds back.

use std::{collections::VecDeque, sync::{Arc, Mutex, atomic::{AtomicBool, AtomicUsize, Ordering}}};

use tokio::sync::{oneshot, watch};

/// Holds the outcome of each append group that a seat sent, so a test decides when the writer learns of it.
pub(crate) struct Gate {
    armed: AtomicBool,
    pub(crate) group_sizes: Mutex<Vec<usize>>,
    pub(crate) releases: Mutex<VecDeque<oneshot::Sender<()>>>,
    pub(crate) sent: watch::Sender<usize>,
    next: AtomicUsize,
}

impl Gate {
    /// A gate that holds nothing until it is armed.
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            armed: AtomicBool::new(false), group_sizes: Mutex::default(), releases: Mutex::default(), sent: watch::channel(0).0,
            next: AtomicUsize::new(0),
        })
    }

    pub(crate) fn arm(&self) { self.armed.store(true, Ordering::Release); }

    /// Holds no later group, and lets those it holds go.
    pub(crate) fn open(&self) {
        self.armed.store(false, Ordering::Release);
        for release in self.releases.lock().unwrap().drain(..) { let _ = release.send(()); }
    }

    pub(crate) fn release_oldest(&self) {
        self.releases.lock().unwrap().pop_front().expect("a pending group to release").send(()).unwrap();
    }

    /// The next group that is sent has `records`.
    pub(crate) fn note(&self, records: usize) { self.next.store(records, Ordering::Release); }

    /// Counts the group that is being sent, and answers what its outcome waits for.
    pub(crate) fn hold(&self) -> Option<oneshot::Receiver<()>> {
        if !self.armed.load(Ordering::Acquire) { return None; }
        let (release, released) = oneshot::channel();
        let count = {
            let mut sizes = self.group_sizes.lock().unwrap();
            sizes.push(self.next.load(Ordering::Acquire));
            self.releases.lock().unwrap().push_back(release);
            sizes.len()
        };
        self.sent.send_replace(count);
        Some(released)
    }
}

/// Counts the append groups whose preparation starts after it is armed, and holds the first of them until it is released.
pub(crate) struct Preparations {
    armed: AtomicBool,
    pub(crate) started: watch::Sender<usize>,
    release: tokio::sync::Notify,
}

impl Preparations {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self { armed: AtomicBool::new(false), started: watch::channel(0).0, release: tokio::sync::Notify::new() })
    }

    pub(crate) fn arm(&self) { self.armed.store(true, Ordering::Release); }

    pub(crate) fn release(&self) { self.release.notify_one(); }

    pub(crate) async fn enter(&self) {
        if !self.armed.load(Ordering::Acquire) { return; }
        let mut held = false;
        self.started.send_modify(|started| { held = *started == 0; *started += 1; });
        if held { self.release.notified().await; }
    }
}
