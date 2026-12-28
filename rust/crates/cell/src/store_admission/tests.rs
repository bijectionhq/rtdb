use std::sync::atomic::{AtomicU64, Ordering};

use bijection_effects::{Pause, Tick};
use rtdb_cell_registers::records::StoreAdmissionEdit;
use rtdb_domain::revision::RevisionSet;
use rtdb_domain::time::TimeWindow;
use rtdb_store::register::RegisterStore;

use super::*;

const NOW: i64 = 1_800_000_000_000_000;

fn commit(digit: char) -> String {
    String::from(digit).repeat(40)
}

/// A host whose suspends the test adds: they move only the clock that counts them, if it has one.
struct SuspendClock {
    clock: Arc<dyn Monotonic>,
    start: Tick,
    suspended_us: Option<AtomicU64>,
}

impl SuspendClock {
    fn blind() -> Self {
        Self { suspended_us: None, ..Self::default() }
    }

    fn suspend(&self, duration: Duration) {
        self.suspended_us.as_ref().unwrap().fetch_add(duration.as_micros() as u64, Ordering::SeqCst);
    }
}

impl Default for SuspendClock {
    fn default() -> Self {
        let clock = rtdb_effects::system::monotonic();
        Self { start: clock.now(), clock, suspended_us: Some(AtomicU64::new(0)) }
    }
}

impl Monotonic for SuspendClock {
    fn now(&self) -> Tick { self.clock.now() }
    fn sleep_until(&self, deadline: Tick) -> Pause<'_> { self.clock.sleep_until(deadline) }
    fn yield_now(&self) -> Pause<'_> { self.clock.yield_now() }
    fn cooperate(&self) -> Pause<'_> { self.clock.cooperate() }

    fn through_suspend(&self) -> Option<Duration> {
        let suspended = Duration::from_micros(self.suspended_us.as_ref()?.load(Ordering::SeqCst));
        Some(self.now().saturating_duration_since(self.start) + suspended)
    }
}

struct Clock(AtomicU64);

impl TimeOracle for Clock {
    fn time_window(&self) -> BoxFuture<'_, Result<TimeWindow>> {
        Box::pin(async { Ok(TimeWindow::from_bound(self.0.load(Ordering::SeqCst), 100).unwrap()) })
    }
}

struct Fixture {
    records: ControlRecords,
    time: Clock,
    cell: CellName,
}

impl Fixture {
    fn new() -> Self {
        Self {
            records: ControlRecords::on(RegisterStore::in_memory()),
            time: Clock(AtomicU64::new(NOW as u64)),
            cell: CellName::try_from("cell".to_owned()).unwrap(),
        }
    }

    fn build(&self, revision: &str, enrollment: Option<Arc<dyn CellWriteFence>>) -> StoreAdmission {
        StoreAdmission::new(self.records.clone(), Cell::new("cell"), revision.into(), rtdb_effects::system::monotonic(), enrollment)
    }

    async fn admit(&self, expected: u64, revisions: &[char]) {
        let revisions = RevisionSet::new(revisions.iter().copied().map(commit)).unwrap();
        let edit = self.records.set_store_admission(&Cell::new("cell"), expected, revisions).await.unwrap();
        assert!(matches!(edit, StoreAdmissionEdit::Recorded(_)));
    }
}

#[tokio::test]
async fn work_admitted_under_an_older_generation_meets_the_current_one_and_a_rollback_admits_again() {
    let fixture = Fixture::new();
    let (a, unstated) = (fixture.build(&commit('a'), None), fixture.build("", None));
    assert_eq!(a.check(&fixture.cell).await, Err(WriteRefusal::Unwitnessed));

    for build in [&a, &unstated] {
        build.observe(&fixture.time).await.unwrap();
        assert_eq!(build.check(&fixture.cell).await, Ok(()));
    }
    fixture.admit(0, &['a', 'b']).await;
    a.observe(&fixture.time).await.unwrap();
    unstated.observe(&fixture.time).await.unwrap();
    assert_eq!(a.check(&fixture.cell).await, Ok(()));
    assert_eq!(unstated.check(&fixture.cell).await, Err(WriteRefusal::Fenced));

    fixture.admit(1, &['b']).await;
    a.observe(&fixture.time).await.unwrap();
    assert!(!*a.admitted().borrow());
    assert_eq!(a.check(&fixture.cell).await, Err(WriteRefusal::Fenced));

    fixture.admit(2, &['a']).await;
    a.observe(&fixture.time).await.unwrap();
    assert_eq!(a.check(&fixture.cell).await, Ok(()));
    assert_eq!(a.check(&CellName::try_from("other".to_owned()).unwrap()).await, Err(WriteRefusal::Fenced));
}

#[tokio::test]
async fn an_observation_serves_no_check_past_its_term_even_across_a_suspend() {
    let fixture = Fixture::new();
    let clock = Arc::new(SuspendClock::default());
    let a = StoreAdmission::new(fixture.records.clone(), Cell::new("cell"), commit('a'), Arc::clone(&clock) as _, None);
    a.observe(&fixture.time).await.unwrap();
    assert_eq!(a.check(&fixture.cell).await, Ok(()));
    clock.suspend(Duration::from_micros(STORE_ADMISSION_TERM_MICROS as u64));
    assert_eq!(a.check(&fixture.cell).await, Err(WriteRefusal::Unwitnessed));

    fixture.time.0.store((NOW + STORE_ADMISSION_TERM_MICROS) as u64, Ordering::SeqCst);
    a.observe(&fixture.time).await.unwrap();
    assert_eq!(a.check(&fixture.cell).await, Ok(()));
}

#[tokio::test]
async fn the_width_of_the_keeper_round_shortens_the_life_of_an_observation() {
    let fixture = Fixture::new();
    let a = fixture.build(&commit('a'), None);
    a.observe(&fixture.time).await.unwrap();
    let round = fixture.time.time_window().await.unwrap();
    assert!(round.lower().timestamp() < round.upper());
    let lives = a.observed.borrow().as_ref().unwrap().lives_us;
    assert!(lives > 0 && lives < STORE_ADMISSION_TERM_MICROS as u64);
    assert_eq!(step::lives_us(5, 5 + STORE_ADMISSION_TERM_MICROS, STORE_ADMISSION_TERM_MICROS), 0);
}

#[tokio::test]
async fn a_host_without_a_suspend_counting_clock_writes_nothing() {
    let fixture = Fixture::new();
    let clock = Arc::new(SuspendClock::blind());
    let a = StoreAdmission::new(fixture.records.clone(), Cell::new("cell"), commit('a'), clock as _, None);
    a.observe(&fixture.time).await.unwrap();
    assert_eq!(a.check(&fixture.cell).await, Err(WriteRefusal::Unwitnessed));
}

#[tokio::test]
async fn the_region_loss_enrollment_must_hold_as_well() {
    use rtdb_domain::region_answer::RegionAnswer;
    use rtdb_domain::write_fence::RegionCoverage;

    struct Lost;

    impl CellWriteFence for Lost {
        fn check(&self, _: &CellName) -> BoxFuture<'_, std::result::Result<(), WriteRefusal>> {
            Box::pin(async { Err(WriteRefusal::Fenced) })
        }

        fn region(&self) -> Option<RegionAnswer> { Some(RegionAnswer::Replaced) }

        fn coverage(&self, _: uuid::Uuid) -> Option<RegionCoverage> {
            Some(RegionCoverage { covered: Some(7), open_erase: None, census_us: Some(1), limit: None })
        }
    }

    let fixture = Fixture::new();
    let (alone, enrolled) = (fixture.build(&commit('a'), None), fixture.build(&commit('a'), Some(Arc::new(Lost))));
    enrolled.observe(&fixture.time).await.unwrap();
    assert_eq!(enrolled.check(&fixture.cell).await, Err(WriteRefusal::Fenced));
    assert!(*enrolled.admitted().borrow(), "a lost region does not make the node drain as an excluded build");
    assert_eq!(enrolled.region(), Some(RegionAnswer::Replaced));
    assert_eq!(alone.region(), None);
    assert_eq!(enrolled.coverage(uuid::Uuid::nil()).and_then(|coverage| coverage.covered), Some(7));
    assert_eq!(alone.coverage(uuid::Uuid::nil()), None);
}
