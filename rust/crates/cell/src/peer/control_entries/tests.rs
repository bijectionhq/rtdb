use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use bijection_effects::{Pause, Tick};
use rtdb_cell_registers::records::{MemberRecord, MemberRole};
use rtdb_identity_records::{PoolAddress, PoolRole};
use rtdb_store::register::{Pool, RegisterStore};
use uuid::Uuid;

use super::*;

/// The process's clock, which a test sets ahead.
struct Ahead(Arc<dyn Monotonic>, AtomicU64);

impl Monotonic for Ahead {
    fn now(&self) -> Tick { self.0.now().saturating_add(Duration::from_secs(self.1.load(Ordering::SeqCst))) }
    fn sleep_until(&self, until: Tick) -> Pause<'_> { self.0.sleep_until(until) }
    fn yield_now(&self) -> Pause<'_> { self.0.yield_now() }
    fn cooperate(&self) -> Pause<'_> { self.0.cooperate() }
}

struct Fixture {
    records: ControlRecords,
    peer: Certified,
    micros: Arc<AtomicI64>,
    wall: Arc<dyn WallClock>,
    clock: Arc<Ahead>,
    entries: ControlEntries,
}

impl Fixture {
    fn new() -> Self {
        let micros = Arc::new(AtomicI64::new(1_000_000));
        let clock = Arc::new(Ahead(rtdb_effects::system::monotonic(), AtomicU64::new(0)));
        let records = ControlRecords::on(RegisterStore::in_memory());
        let wall = rtdb_effects::manual::SharedWall::over(Arc::clone(&micros));
        Self {
            peer: Certified {
                node: rtdb_domain::names::NodeId::new(Uuid::from_u128(1)).unwrap(), scope: PoolAddress::control("cell").unwrap(),
                role: PoolRole::Control, placement: None, key: [1; 32],
                not_after: std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(3_600),
            },
            entries: ControlEntries::new(records.clone(), Cell::new("cell"), Arc::clone(&wall), clock.clone()),
            records, micros, wall, clock,
        }
    }

    /// Enters the process in the roster with a lease of 15 seconds from the time that the wall clock shows.
    async fn enter(&self) -> rtdb_cell_registers::records::MemberTag {
        let node = NodeId::new(self.peer.node.to_string());
        let now = wall_millis(self.wall.as_ref());
        let member = MemberRecord {
            node: node.clone(), instance: Uuid::from_u128(2), revision: None, zone: "control".into(),
            role: MemberRole::Control { addr: "[::1]:7000".into() }, expires_at_millis: now + 15_000, utilization: 0.0,
            writer_append_capacity: None, placement_load: None, evidence: None,
        };
        let pool = Pool::new(rtdb_identity_records::CONTROL_POOL);
        self.records.member_standing(&pool, &node).cas(None, &member, now).await.unwrap().applied().unwrap()
    }

    async fn leave(&self, entry: &rtdb_cell_registers::records::MemberTag) {
        let (pool, node) = (Pool::new(rtdb_identity_records::CONTROL_POOL), NodeId::new(self.peer.node.to_string()));
        assert!(self.records.member_standing(&pool, &node).withdraw(entry, wall_millis(self.wall.as_ref())).await.unwrap());
    }

    /// A read of Control.
    async fn require(&self, peer: &Certified) -> Result<()> { self.entries.require(peer, Seen::Kept).await }
}

fn assert_retryable(refused: Result<()>) {
    let error = refused.unwrap_err();
    assert_eq!(error.code, rtdb_cell_registers::errors::CONTROL_UNSEEN);
    assert_ne!(error.retry(), rtdb_value::error::Retry::Never);
    assert_eq!(error.effect(), rtdb_value::error::OutcomeEffect::NotApplied);
}

#[tokio::test]
async fn a_control_certificate_reads_only_with_a_live_entry_and_until_its_lease_ends() {
    let fixture = Fixture::new();
    assert_retryable(fixture.require(&fixture.peer).await);
    let entry = fixture.enter().await;
    fixture.require(&fixture.peer).await.unwrap();

    // The process has left the roster. The node still holds the entry that it read.
    fixture.leave(&entry).await;
    fixture.micros.store(15_999_000, Ordering::SeqCst);
    fixture.require(&fixture.peer).await.unwrap();
    fixture.micros.store(16_000_000, Ordering::SeqCst);
    assert_retryable(fixture.require(&fixture.peer).await);
}

#[tokio::test]
async fn a_control_process_that_left_the_roster_orders_nothing_though_its_entry_is_still_held() {
    let fixture = Fixture::new();
    let entry = fixture.enter().await;
    fixture.require(&fixture.peer).await.unwrap();
    fixture.entries.require(&fixture.peer, Seen::Now).await.unwrap();
    fixture.leave(&entry).await;
    assert_retryable(fixture.entries.require(&fixture.peer, Seen::Now).await);
    fixture.require(&fixture.peer).await.unwrap();
}

#[tokio::test]
async fn a_wall_clock_that_is_set_back_lengthens_no_entry() {
    let fixture = Fixture::new();
    let entry = fixture.enter().await;
    fixture.require(&fixture.peer).await.unwrap();
    fixture.leave(&entry).await;
    fixture.clock.1.store(16, Ordering::SeqCst);
    assert_retryable(fixture.require(&fixture.peer).await);
}

#[tokio::test]
async fn a_held_entry_admits_no_other_certificate() {
    let fixture = Fixture::new();
    fixture.enter().await;
    fixture.require(&fixture.peer).await.unwrap();
    for other in [
        Certified { scope: PoolAddress::control("other").unwrap(), ..fixture.peer.clone() },
        Certified { scope: PoolAddress::new("cell", "pool").unwrap(), role: PoolRole::Member, ..fixture.peer.clone() },
    ] {
        assert_eq!(fixture.require(&other).await.unwrap_err().code, super::super::unauthenticated().code);
    }
    let another = Certified { node: rtdb_domain::names::NodeId::new(Uuid::from_u128(9)).unwrap(), ..fixture.peer.clone() };
    assert_retryable(fixture.require(&another).await);
}

#[test]
fn roster_reads_clip_wall_time_and_exclude_the_exact_deadline() {
    assert_eq!(remaining_millis(i64::MAX, i64::MIN), i64::MAX as u64);
    assert_eq!(remaining_millis(i64::MIN, i64::MAX), 0);
    assert_eq!(remaining_millis(5, 5), 0);
    let left = Duration::from_millis(remaining_millis(5, 4));
    assert!(within_lifetime(999_999, left.as_nanos()));
    assert!(!within_lifetime(1_000_000, left.as_nanos()));
    assert!(!permits_cache(Seen::Now));
    assert!(permits_cache(Seen::Kept));
}
