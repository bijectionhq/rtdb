use rtdb_cell_records::records::StoreAdmissionEdit;
use rtdb_domain::revision::RevisionSet;
use rtdb_log::memory::KeeperCell;
use rtdb_store::register::RegisterStore;

use super::*;

const NOW: i64 = 1_800_000_000_000_000;

fn commit(digit: char) -> String {
    String::from(digit).repeat(40)
}

struct Fixture {
    keepers: KeeperCell,
    records: ControlRecords,
    time: KeeperTime,
    cell: CellId,
}

impl Fixture {
    fn new() -> Self {
        let keepers = KeeperCell::new(Duration::from_millis(100), Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).unwrap();
        keepers.set_time(NOW);
        let cell = CellId::new("cell").unwrap();
        let scope = logkeeper_contract::Scope { cell: cell.clone(), pool: logkeeper_testkit::test_pool("pool") };
        let log = rtdb_log::DatabaseLog::over(
            rtdb_effects::system::monotonic(), Arc::new(keepers.handle(1, Arc::new(logkeeper_contract::NoRoots))),
            keepers.segment_keys(), keepers.verifier(), rtdb_log::CellLimits::TEST_DEFAULT, &scope, uuid::Uuid::nil(),
        );
        Self { keepers, records: ControlRecords::on(RegisterStore::in_memory()), time: KeeperTime::new(&log), cell }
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
    assert_eq!(a.check(&fixture.cell).await, Err(Refusal::Unreachable));
    assert_eq!(a.append_ceiling(), Some(i64::MIN));

    for build in [&a, &unstated] {
        build.observe(&fixture.time).await.unwrap();
        assert_eq!(build.check(&fixture.cell).await, Ok(()));
    }
    fixture.admit(0, &['a', 'b']).await;
    a.observe(&fixture.time).await.unwrap();
    unstated.observe(&fixture.time).await.unwrap();
    assert_eq!(a.check(&fixture.cell).await, Ok(()));
    assert_eq!(unstated.check(&fixture.cell).await, Err(Refusal::Fenced));

    fixture.admit(1, &['b']).await;
    a.observe(&fixture.time).await.unwrap();
    assert!(!*a.admitted().borrow());
    assert_eq!(a.check(&fixture.cell).await, Err(Refusal::Fenced));

    fixture.admit(2, &['a']).await;
    a.observe(&fixture.time).await.unwrap();
    assert_eq!(a.check(&fixture.cell).await, Ok(()));
    assert_eq!(a.check(&CellId::new("other").unwrap()).await, Err(Refusal::Fenced));
}

#[tokio::test]
async fn an_excluding_observation_never_extends_an_append_an_earlier_check_allowed() {
    let fixture = Fixture::new();
    fixture.admit(0, &['a']).await;
    let a = fixture.build(&commit('a'), None);
    a.observe(&fixture.time).await.unwrap();
    assert_eq!(a.check(&fixture.cell).await, Ok(()));
    let allowed = a.append_ceiling().unwrap();
    assert!(allowed <= NOW + STORE_ADMISSION_TERM_MICROS);

    fixture.admit(1, &['b']).await;
    fixture.keepers.set_time(NOW + 10 * STORE_ADMISSION_TERM_MICROS);
    a.observe(&fixture.time).await.unwrap();
    assert!(a.append_ceiling().unwrap() <= allowed);
}

#[tokio::test]
async fn an_observation_serves_no_check_past_its_life() {
    let fixture = Fixture::new();
    let a = fixture.build(&commit('a'), None);
    a.observe(&fixture.time).await.unwrap();
    a.observed.send_modify(|observed| {
        let observed = observed.as_mut().unwrap();
        observed.begun = observed.begun.checked_sub(OBSERVATION_LIVES).unwrap();
    });
    assert_eq!(a.check(&fixture.cell).await, Err(Refusal::Unreachable));
}

#[tokio::test]
async fn the_region_loss_enrollment_must_hold_as_well() {
    use rtdb_log::{database_scope::RegionCoverage, region_answer::RegionAnswer};

    struct Lost;

    impl CellWriteFence for Lost {
        fn check(&self, _: &CellId) -> BoxFuture<'_, ReadResult<()>> {
            Box::pin(async { Err(Refusal::Fenced) })
        }

        fn region(&self) -> Option<RegionAnswer> { Some(RegionAnswer::Replaced) }

        fn coverage(&self, _: uuid::Uuid) -> Option<RegionCoverage> {
            Some(RegionCoverage { covered: Some(7), open_erase: None, census_us: Some(1), limit: None })
        }
    }

    let fixture = Fixture::new();
    let (alone, enrolled) = (fixture.build(&commit('a'), None), fixture.build(&commit('a'), Some(Arc::new(Lost))));
    enrolled.observe(&fixture.time).await.unwrap();
    assert_eq!(enrolled.check(&fixture.cell).await, Err(Refusal::Fenced));
    assert!(*enrolled.admitted().borrow(), "a lost region does not make the node drain as an excluded build");
    assert_eq!(enrolled.region(), Some(RegionAnswer::Replaced));
    assert_eq!(alone.region(), None);
    assert_eq!(enrolled.coverage(uuid::Uuid::nil()).and_then(|coverage| coverage.covered), Some(7));
    assert_eq!(alone.coverage(uuid::Uuid::nil()), None);
}
