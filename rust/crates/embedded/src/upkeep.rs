//! The thread that keeps an open database in repair while nobody waits for it.
//!
//! An active object. It sleeps until a turn of the database tells it that there may be work, and then opens a stopped database
//! again in place and runs a checkpoint that is due. The database stays with its session, and the thread ends with that.
mod upkeep_step;

use std::{io, sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel}, thread::{Builder, JoinHandle}, time::Duration};

/// The shortest and the longest pause, in seconds.
const FIRST: u64 = 1;
const LAST: u64 = 60;

pub(crate) struct Upkeep {
    /// `None` only while this ends.
    wake: Option<SyncSender<()>>,
    worker: Option<JoinHandle<()>>,
}

impl Upkeep {
    /// `work` returns an error where something is left to do. It is then asked again, after a pause that doubles.
    pub(crate) fn start(work: impl FnMut() -> io::Result<()> + Send + 'static) -> io::Result<Self> {
        let (wake, woken) = sync_channel(1);
        let worker = Builder::new().name("rtdb-upkeep".into()).spawn(move || run(&woken, work))?;
        Ok(Self { wake: Some(wake), worker: Some(worker) })
    }

    /// Never waits. A notice that is still unread stands for this one too.
    pub(crate) fn wake(&self) {
        if let Some(wake) = &self.wake { let _ = wake.try_send(()); }
    }
}

impl Drop for Upkeep {
    /// Waits for a checkpoint that runs, so that the directory is free once the last session is gone.
    fn drop(&mut self) {
        self.wake = None;
        // A panic of the worker has nobody else to go to, and the next opening recovers what it left.
        if let Some(worker) = self.worker.take() { let _ = worker.join(); }
    }
}

fn run(woken: &Receiver<()>, mut work: impl FnMut() -> io::Result<()>) {
    let mut retry: Option<u64> = None;
    loop {
        if is_over(woken, retry) { return; }
        retry = upkeep_step::next_pause(work().is_err(), retry, FIRST, LAST);
    }
}

/// Waits for a wake, or for the pause to pass where there is one. True once nobody can wake the worker any more.
fn is_over(woken: &Receiver<()>, pause: Option<u64>) -> bool {
    match pause {
        None => woken.recv().is_err(),
        // A turn during the pause ends it early: whoever turned found the database running, so the cause may be gone.
        Some(pause) => matches!(woken.recv_timeout(Duration::from_secs(pause)), Err(RecvTimeoutError::Disconnected)),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}, mpsc};

    use super::*;

    #[test]
    fn a_wake_runs_the_work_and_the_drop_ends_the_worker() {
        let (told, seen) = mpsc::channel();
        let upkeep = Upkeep::start(move || { told.send(()).unwrap(); Ok(()) }).unwrap();
        assert!(seen.recv_timeout(Duration::from_millis(50)).is_err());
        upkeep.wake();
        seen.recv().unwrap();
        drop(upkeep);
        assert!(seen.recv().is_err());
    }

    #[test]
    fn work_that_failed_is_tried_again_without_a_wake() {
        let runs = Arc::new(AtomicUsize::new(0));
        let (told, seen) = mpsc::channel();
        let count = runs.clone();
        let upkeep = Upkeep::start(move || {
            let run = count.fetch_add(1, Ordering::SeqCst);
            told.send(()).unwrap();
            if run == 0 { Err(io::Error::other("the disk is full")) } else { Ok(()) }
        }).unwrap();
        upkeep.wake();
        seen.recv().unwrap();
        seen.recv_timeout(Duration::from_secs(LAST)).unwrap();
        drop(upkeep);
        assert_eq!(runs.load(Ordering::SeqCst), 2);
    }
}
