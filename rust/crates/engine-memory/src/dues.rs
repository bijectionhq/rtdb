//! What the database in memory still owes, and when. The writer reports here what a pool's timers would hold.
//!
//! An invitation stands until it is taken, also where a later report no longer names it: every duty reads again what is owed,
//! so one too many costs a look and one too few would leave erased rows behind.

use std::{pin::Pin, sync::Arc, time::Duration};

use logkeeper_effects::WallClock;
use parking_lot::Mutex;
use rtdb_budget::memory::MemoryBudget;
use rtdb_log::{DatabaseLog, deadline::{CopyBasis, EndedCopies, ReviewedCopies}};
use rtdb_row_deadline_store::{ErasedPlaces, ErasedRows};
use rtdb_domain::typed_tables::IndexStageExpiry;
use rtdb_value::error::{Anomaly, Result};
use rtdb_dues::{DueReporter, HeadRead, HeldDeadlines, RowDeadlineDue};
use rtdb_erase_ledger::settled::NamedDeadlines;
use rtdb_attachment::due::{AfterErase, DuePurpose, DueSet, ReportPosition, ScopeJobDue};
use tokio::sync::Notify;
use uuid::Uuid;

type Reported<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// Due at once.
pub(super) const NOW: i64 = 0;

/// The least time between two runs of one duty, so that two duties that invite each other do not spin.
const REST: Duration = Duration::from_secs(1);

/// The longest wait without a look at the wall clock, which can jump.
const LONGEST_WAIT: Duration = Duration::from_secs(60);

/// One thing the database does beside its commits.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Duty {
    /// Removes what the erases of the database reach.
    Erase,
    /// Deletes what no root needs.
    Collect,
    /// One round of compaction and derived files.
    Pass,
    /// Has the writer finish an erase, or remove the copies of one that never closed.
    FinishErase,
    /// Looks whether the writer swept its expired rows.
    RowExpiry,
    /// Settles what an erase left in the family's hold.
    HoldClose,
    AfterErase(AfterErase),
    IndexStage(IndexStageExpiry),
}

/// A duty that is due at `at`, in microseconds of the wall clock, after `failures` runs in a row that failed.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Invitation {
    pub(super) at: i64,
    pub(super) failures: u32,
    pub(super) duty: Duty,
}

#[derive(Default)]
struct Standing {
    invitations: Vec<Invitation>,
    /// The duties that ran less than [`REST`] ago, and until when they rest.
    resting: Vec<(Duty, i64)>,
}

impl Standing {
    fn ready_at(&self, invitation: &Invitation, now: i64) -> i64 {
        // A wall clock that was set back keeps no duty at rest for longer than the rest lasts.
        let latest = now.saturating_add(micros(REST));
        let rested = self.resting.iter().filter(|(duty, _)| *duty == invitation.duty).map(|(_, until)| (*until).min(latest)).max();
        rested.map_or(invitation.at, |until| invitation.at.max(until))
    }

    fn next(&self, now: i64) -> Option<(i64, usize)> {
        self.invitations.iter().enumerate().map(|(index, invitation)| (self.ready_at(invitation, now), index)).min()
    }
}

/// Monitor: the invitations that stand, which the duty runner waits on.
pub(super) struct Dues {
    wall: Arc<dyn WallClock>,
    standing: Mutex<Standing>,
    changed: Notify,
}

fn micros(duration: Duration) -> i64 { i64::try_from(duration.as_micros()).unwrap_or(i64::MAX) }

impl Dues {
    pub(super) fn new(wall: Arc<dyn WallClock>) -> Self {
        Self { wall, standing: Mutex::default(), changed: Notify::new() }
    }

    pub(super) fn now(&self) -> i64 { self.wall.now().as_micros() }

    pub(super) fn after(&self, wait: Duration) -> i64 { self.now().saturating_add(micros(wait)) }

    pub(super) fn arm(&self, duty: Duty, at: i64) { self.invite(Invitation { at, failures: 0, duty }); }

    pub(super) fn invite(&self, invitation: Invitation) {
        {
            let mut standing = self.standing.lock();
            if standing.invitations.iter().any(|stands| stands.at == invitation.at && stands.duty == invitation.duty) { return; }
            standing.invitations.push(invitation);
        }
        self.changed.notify_one();
    }

    /// Arms `duty` for `at`, unless it is due by then already.
    pub(super) fn arm_by(&self, duty: Duty, at: i64) {
        let stands = self.standing.lock().invitations.iter().any(|stands| stands.at <= at && stands.duty == duty);
        if !stands { self.arm(duty, at); }
    }

    /// Takes the first duty that is due, with every other invitation to it that is due too.
    /// One that arrives after this stands for the next run.
    pub(super) fn take(&self) -> Option<Invitation> {
        let now = self.now();
        let mut standing = self.standing.lock();
        let (at, index) = standing.next(now)?;
        if at > now { return None; }
        let mut taken = standing.invitations.swap_remove(index);
        standing.invitations.retain(|other| {
            let with_it = other.duty == taken.duty && other.at <= now;
            if with_it { taken.failures = taken.failures.max(other.failures); }
            !with_it
        });
        Some(taken)
    }

    /// Lets `duty`, which just ran, rest.
    pub(super) fn ran(&self, duty: &Duty) {
        let now = self.now();
        let mut standing = self.standing.lock();
        standing.resting.retain(|(resting, until)| resting != duty && *until > now);
        standing.resting.push((duty.clone(), now.saturating_add(micros(REST))));
    }

    /// How long to wait before the next look, unless [`Self::changed`] ends first.
    pub(super) fn wait(&self) -> Duration {
        let now = self.now();
        let next = self.standing.lock().next(now);
        next.map_or(LONGEST_WAIT, |(at, _)| {
            Duration::from_micros(u64::try_from(at.saturating_sub(now)).unwrap_or(0)).min(LONGEST_WAIT)
        })
    }

    pub(super) async fn changed(&self) { self.changed.notified().await }
}

/// The duty that `purpose` asks for and when, or a refusal of one that a database outside a cell cannot owe.
fn duty_of(purpose: &DuePurpose) -> Result<(Duty, i64)> {
    Ok(match purpose {
        DuePurpose::Erase { due_at_micros } => (Duty::Erase, due_at_micros.unwrap_or(NOW)),
        DuePurpose::Collect { due_at_micros } => (Duty::Collect, due_at_micros.unwrap_or(NOW)),
        DuePurpose::PinExpiry { at_micros } | DuePurpose::ReceiptReclamation { at_micros } => (Duty::Pass, *at_micros),
        DuePurpose::RowExpiry { at_micros } => (Duty::RowExpiry, *at_micros),
        DuePurpose::FinishErase => (Duty::FinishErase, NOW),
        DuePurpose::AfterErase(after) => (Duty::AfterErase(after.clone()), NOW),
        DuePurpose::ScopeJob { due: ScopeJobDue::HoldFenceClose(_), at_micros } => (Duty::HoldClose, *at_micros),
        DuePurpose::RowDeadline(_) | DuePurpose::App(_) | DuePurpose::Unbound { .. } | DuePurpose::Fork { .. }
        | DuePurpose::ForkEdge { .. } | DuePurpose::LateBirth { .. } | DuePurpose::ForkStaging { .. } | DuePurpose::Dispose { .. }
        | DuePurpose::Awake { .. } => return Err(Anomaly::from_code(
            rtdb_dues::errors::ROW_DEADLINE_TIMER, format!("A database in memory has no duty for {:?}", purpose.key()),
        )),
    })
}

impl rtdb_row_deadline_store::review::DeadlineReviews for Dues {
    fn clear_ended_row_deadlines<'a>(
        &'a self, _cell: &'a str, _database: Uuid, _log: Option<&'a DatabaseLog>, _basis: CopyBasis<&'a ErasedPlaces>,
        _memory: &'a Arc<MemoryBudget>,
    ) -> Reported<'a, ReviewedCopies> {
        Box::pin(std::future::ready(Ok(ReviewedCopies { left: EndedCopies::Cleared, damaged: Default::default() })))
    }

    fn holds_deadline_of<'a>(
        &'a self, _cell: &'a str, _log: &'a DatabaseLog, _erased: &'a ErasedRows, _memory: &'a Arc<MemoryBudget>,
    ) -> Reported<'a, NamedDeadlines> {
        Box::pin(std::future::ready(Ok(NamedDeadlines::Free)))
    }
}

impl DueReporter for Dues {
    fn report<'a>(&'a self, _database: Uuid, _position: ReportPosition, set: &'a DueSet) -> Reported<'a, ()> {
        Box::pin(async move {
            let duties = set.entries.iter().map(duty_of).collect::<Result<Vec<_>>>()?;
            for (duty, at) in duties { self.arm(duty, at); }
            Ok(())
        })
    }

    fn arm_index_stage_expiry(&self, _database: Uuid, expiry: IndexStageExpiry) -> Reported<'_, ()> {
        Box::pin(async move {
            let at = expiry.expires_at_micros;
            self.arm(Duty::IndexStage(expiry), at);
            Ok(())
        })
    }

    // The writer has no store for row deadlines (`PoolPorts::row_deadline_store`), so none is ever armed and no copy stands.

    fn record_fired_row_deadline<'a>(&'a self, _database: Uuid, _row: &'a RowDeadlineDue) -> Reported<'a, ()> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn reconcile_row_deadlines<'a>(&'a self, _database: Uuid, _slots: HeadRead<'a, HeldDeadlines>) -> Reported<'a, ()> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn row_deadlines_ended<'a>(
        &'a self, _database: Uuid, _ended: &'a [RowDeadlineDue], _named: HeadRead<'a, std::collections::BTreeSet<Uuid>>,
    ) -> Reported<'a, ()> {
        Box::pin(std::future::ready(Ok(())))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use logkeeper_effects::WallTime;

    use super::*;

    struct Wall(AtomicI64);

    impl WallClock for Wall {
        fn now(&self) -> WallTime { WallTime::from_micros(self.0.load(Ordering::SeqCst)) }
    }

    const START: i64 = 1_000_000_000;

    fn dues() -> (Arc<Wall>, Dues) {
        let wall = Arc::new(Wall(AtomicI64::new(START)));
        (Arc::clone(&wall), Dues::new(wall))
    }

    #[test]
    fn a_duty_is_taken_once_when_it_is_due_and_not_before() {
        let (wall, dues) = dues();
        dues.arm(Duty::Collect, START + 10);
        dues.arm(Duty::Collect, START + 20);
        assert_eq!(dues.take(), None);
        assert_eq!(dues.wait(), Duration::from_micros(10));
        wall.0.store(START + 20, Ordering::SeqCst);
        assert_eq!(dues.take().map(|taken| taken.duty), Some(Duty::Collect));
        assert_eq!(dues.take(), None, "one run serves every invitation that was due");
        assert_eq!(dues.wait(), LONGEST_WAIT);
    }

    #[test]
    fn an_invitation_during_a_run_stands_until_the_duty_has_rested() {
        let (wall, dues) = dues();
        dues.arm(Duty::Pass, NOW);
        assert!(dues.take().is_some());
        dues.arm(Duty::Pass, NOW);
        dues.ran(&Duty::Pass);
        dues.arm(Duty::Erase, NOW);
        assert_eq!(dues.take().map(|taken| taken.duty), Some(Duty::Erase), "another duty does not wait for the rest");
        assert_eq!(dues.take(), None);
        wall.0.store(START + micros(REST), Ordering::SeqCst);
        assert_eq!(dues.take().map(|taken| taken.duty), Some(Duty::Pass));
    }

    #[test]
    fn a_wall_clock_set_back_does_not_lengthen_a_rest() {
        let (wall, dues) = dues();
        dues.arm(Duty::Pass, NOW);
        dues.ran(&Duty::Pass);
        wall.0.store(START / 2, Ordering::SeqCst);
        assert_eq!(dues.wait(), REST);
    }

    #[test]
    fn arming_by_a_time_adds_nothing_to_an_earlier_invitation() {
        let (_, dues) = dues();
        dues.arm_by(Duty::Pass, START + 10);
        dues.arm_by(Duty::Pass, START + 50);
        assert_eq!(dues.standing.lock().invitations.len(), 1);
        dues.arm_by(Duty::Pass, START + 5);
        assert_eq!(dues.wait(), Duration::from_micros(5));
    }

    #[test]
    fn a_duty_of_a_cell_is_refused() {
        assert_eq!(duty_of(&DuePurpose::Awake { at_micros: 0 }).unwrap_err().code, rtdb_dues::errors::ROW_DEADLINE_TIMER);
        assert_eq!(duty_of(&DuePurpose::Erase { due_at_micros: None }).unwrap(), (Duty::Erase, NOW));
    }
}
