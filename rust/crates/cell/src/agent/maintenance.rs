//! Shares maintenance dispatch among the node's writer attachments.

use std::{
    collections::BTreeMap,
    future::pending,
    sync::{Arc, Weak},
    time::Duration,
};

use futures::{StreamExt, stream::FuturesUnordered};
use parking_lot::Mutex;
use rtdb_maintenance::jobs::JobDispatcher;
use rtdb_value::coord::DatabaseId;
use tokio::{sync::Notify, time::Instant};
use tokio_util::sync::CancellationToken;

use crate::{due_runner::Deadlines, seat::Seat};

pub(super) struct MaintenanceTarget {
    seat: Weak<Seat>,
    cancellation: CancellationToken,
    next_pass: Mutex<Option<Instant>>,
}

impl MaintenanceTarget {
    pub(super) fn new(seat: &Arc<Seat>, cancellation: CancellationToken) -> Self {
        Self {
            seat: Arc::downgrade(seat),
            cancellation,
            next_pass: Mutex::new(None),
        }
    }

    pub(super) fn cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
    }
}

enum Work {
    Pending(Option<Instant>),
    Running { demanded: bool },
}

struct Scheduled {
    target: Arc<MaintenanceTarget>,
    work: Work,
}

#[derive(Default)]
struct Schedule {
    entries: BTreeMap<DatabaseId, Scheduled>,
    deadlines: Deadlines<DatabaseId>,
}

/// The monitor retains jobs that have demand or work still outstanding.
pub(super) struct MaintenanceQueue {
    schedule: Mutex<Schedule>,
    changed: Notify,
    spacing: Duration,
    retry: Duration,
}

impl MaintenanceQueue {
    pub(super) fn new(spacing: Duration, retry: Duration) -> Self {
        Self {
            schedule: Mutex::default(),
            changed: Notify::new(),
            spacing,
            retry,
        }
    }

    pub(super) fn demand(
        &self,
        database: DatabaseId,
        target: &Arc<MaintenanceTarget>,
        now: Instant,
    ) {
        let mut schedule = self.schedule.lock();
        if target.cancellation.is_cancelled() {
            return;
        }
        let Schedule { entries, deadlines } = &mut *schedule;
        let entry = entries.entry(database).or_insert_with(|| Scheduled {
            target: Arc::clone(target),
            work: Work::Pending(None),
        });
        if !Arc::ptr_eq(target, &entry.target) {
            Self::unschedule(deadlines, database, entry);
            *entry = Scheduled {
                target: Arc::clone(target),
                work: Work::Pending(None),
            };
        }
        match &mut entry.work {
            Work::Pending(at) => {
                let ready = target.next_pass.lock().map_or(now, |next| next.max(now));
                if deadlines.schedule(database, at, ready) {
                    self.changed.notify_one();
                }
            }
            Work::Running { demanded } => *demanded = true,
        }
    }

    pub(super) fn cancel(&self, database: DatabaseId, target: &Arc<MaintenanceTarget>) {
        target.cancellation.cancel();
        let mut schedule = self.schedule.lock();
        if schedule
            .entries
            .get(&database)
            .is_some_and(|entry| Arc::ptr_eq(target, &entry.target))
            && let Some(mut entry) = schedule.entries.remove(&database)
        {
            Self::unschedule(&mut schedule.deadlines, database, &mut entry);
            self.changed.notify_one();
        }
    }

    fn unschedule(
        deadlines: &mut Deadlines<DatabaseId>,
        database: DatabaseId,
        entry: &mut Scheduled,
    ) {
        if let Work::Pending(at) = &mut entry.work {
            deadlines.unschedule(database, at);
        }
    }

    fn next(&self) -> Option<Instant> {
        self.schedule.lock().deadlines.next()
    }

    fn take_due(&self, now: Instant) -> Vec<(DatabaseId, Arc<MaintenanceTarget>)> {
        let mut schedule = self.schedule.lock();
        schedule
            .deadlines
            .take_due(now)
            .into_iter()
            .filter_map(|database| {
                let entry = schedule
                    .entries
                    .get_mut(&database)
                    .expect("a queued deadline names its job");
                if entry.target.cancellation.is_cancelled() {
                    schedule.entries.remove(&database);
                    return None;
                }
                entry.work = Work::Running { demanded: false };
                Some((database, Arc::clone(&entry.target)))
            })
            .collect()
    }

    fn complete(
        &self,
        database: DatabaseId,
        target: Arc<MaintenanceTarget>,
        outstanding: bool,
        now: Instant,
    ) {
        let mut schedule = self.schedule.lock();
        let Schedule { entries, deadlines } = &mut *schedule;
        let Some(entry) = entries
            .get_mut(&database)
            .filter(|entry| Arc::ptr_eq(&target, &entry.target))
        else {
            return;
        };
        let Work::Running { demanded } = entry.work else {
            unreachable!("only a running pass can complete")
        };
        let next = now + self.spacing;
        *target.next_pass.lock() = Some(next);
        if target.cancellation.is_cancelled() || (!demanded && !outstanding) {
            entries.remove(&database);
            return;
        }
        let mut at = None;
        deadlines.schedule(
            database,
            &mut at,
            if demanded {
                next
            } else {
                next.max(now + self.retry)
            },
        );
        entry.work = Work::Pending(at);
    }

    fn stop(&self) {
        let mut schedule = self.schedule.lock();
        for entry in schedule.entries.values() {
            entry.target.cancellation.cancel();
        }
        *schedule = Schedule::default();
    }
}

/// The node drives ready passes and one timer for outstanding work.
pub(super) async fn run(
    queue: &MaintenanceQueue,
    jobs: &JobDispatcher,
    monotonic: &dyn rtdb_effects::Monotonic,
    cancellation: CancellationToken,
    exit: CancellationToken,
) {
    let now = || monotonic.now().into_tokio();
    let mut active = FuturesUnordered::new();
    loop {
        let until = async {
            match queue.next() {
                Some(at) => tokio::time::sleep_until(at).await,
                None => pending().await,
            }
        };
        tokio::select! {
            _ = cancellation.cancelled() => break,
            _ = exit.cancelled() => break,
            () = queue.changed.notified() => {}
            Some((database, target, outstanding)) = active.next(), if !active.is_empty() => {
                queue.complete(database, target, outstanding, now());
            }
            () = until => {
                for (database, target) in queue.take_due(now()) {
                    active.push(async move {
                        let outstanding = if let Some(seat) = target.seat.upgrade()
                            && !target.cancellation.is_cancelled()
                        {
                            jobs.pass(database.uuid(), seat.writer(), &target.cancellation).await.unwrap_or_else(|error| {
                                tracing::warn!(%database, code = %error.code.name, "A job pass failed");
                                true
                            })
                        } else { false };
                        (database, target, outstanding)
                    });
                }
            }
        }
    }
    queue.stop();
    while active.next().await.is_some() {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_demand_and_outstanding_work_schedule_another_pass() {
        let queue = MaintenanceQueue::new(Duration::from_secs(30), Duration::from_secs(600));
        let target = Arc::new(MaintenanceTarget {
            seat: Weak::new(),
            cancellation: CancellationToken::new(),
            next_pass: Mutex::new(None),
        });
        let db = DatabaseId::from_log_number(1);
        let start = Instant::now();

        assert_eq!(queue.next(), None);
        queue.demand(db, &target, start);
        assert_eq!(queue.take_due(start).len(), 1);
        assert_eq!(queue.next(), None);

        queue.complete(db, Arc::clone(&target), true, start);
        assert_eq!(queue.next(), Some(start + Duration::from_secs(600)));
        queue.demand(db, &target, start);
        let second = start + Duration::from_secs(30);
        assert_eq!(queue.next(), Some(second));
        assert_eq!(queue.take_due(second).len(), 1);
        queue.demand(db, &target, second);
        queue.demand(db, &target, second);

        queue.complete(db, Arc::clone(&target), false, second);
        let third = second + Duration::from_secs(30);
        assert_eq!(queue.next(), Some(third));
        assert_eq!(queue.take_due(third).len(), 1);
        queue.complete(db, Arc::clone(&target), false, third);
        assert_eq!(queue.next(), None);

        queue.demand(db, &target, third);
        queue.cancel(db, &target);
        assert_eq!(queue.next(), None);
    }
}
