use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use logkeeper_contract::effects::Pause;
use rtdb_keys::family_head::recovery::cell::{AdmittedLoss, RegionLoss, WriterFence};
use rtdb_value::timestamp::Timestamp;

use super::*;

const ONE: NonZeroU64 = NonZeroU64::MIN;

fn fence() -> WriterFence {
    WriterFence {
        loss: RegionLoss {
            operation: uuid::Uuid::from_u128(1), source_cell: "cell".into(), replacement_cell: "replacement".into(),
            partner_region: "eu-west-1".into(), manifest_digest: [7; 32], expected_writer_generation: ONE,
        },
        generation: ONE.checked_add(1).unwrap(),
        reader_expires_at: Timestamp(1),
    }
}

/// The witness as one node reaches it: no answer while cut off.
struct Witness(Mutex<Option<WriterGeneration>>);

impl Witness {
    fn serving() -> Arc<Self> {
        Arc::new(Self(Mutex::new(Some(WriterGeneration::Serving { generation: ONE, admitted_loss: None }))))
    }

    fn set(&self, generation: Option<WriterGeneration>) { *self.0.lock() = generation; }
}

#[async_trait]
impl WriterJournal for Witness {
    async fn read_generation(&self, _: &str) -> Result<WriterGeneration> {
        self.0.lock().clone().ok_or_else(|| Anomaly::from_code(rtdb_keys::errors::KEY_HOME, "The witness cannot be reached"))
    }

    async fn admit_loss(&self, _: &AdmittedLoss) -> Result<()> { unreachable!("a node declares no loss") }

    async fn compare_and_retire(&self, _: &WriterFence) -> Result<()> { unreachable!("a node retires no cell") }
}

/// A host whose suspends the test adds: they move only the clock that counts them.
struct Suspending {
    clock: Arc<dyn Monotonic>,
    start: Tick,
    suspended_secs: AtomicU64,
}

impl Suspending {
    fn new() -> Arc<Self> {
        let clock = rtdb_effects::system::monotonic();
        Arc::new(Self { start: clock.now(), clock, suspended_secs: AtomicU64::new(0) })
    }

    fn suspend(&self, duration: Duration) { self.suspended_secs.fetch_add(duration.as_secs(), Ordering::SeqCst); }
}

impl Monotonic for Suspending {
    fn now(&self) -> Tick { self.clock.now() }
    fn sleep_until(&self, deadline: Tick) -> Pause<'_> { self.clock.sleep_until(deadline) }
    fn yield_now(&self) -> Pause<'_> { self.clock.yield_now() }
    fn cooperate(&self) -> Pause<'_> { self.clock.cooperate() }

    fn through_suspend(&self) -> Option<Duration> {
        Some(self.now().saturating_duration_since(self.start) + Duration::from_secs(self.suspended_secs.load(Ordering::SeqCst)))
    }
}

async fn open(witness: &Arc<Witness>, clock: &Arc<Suspending>) -> Result<ObservedGeneration> {
    ObservedGeneration::open(witness.clone(), CellId::new("cell").unwrap(), clock.clone()).await
}

#[tokio::test]
async fn a_region_that_returns_answers_nothing_from_its_first_statement() {
    let witness = Witness::serving();
    witness.set(Some(WriterGeneration::Retired(fence())));
    let generation = open(&witness, &Suspending::new()).await.expect("a node of a replaced cell starts, for its maintenance");
    assert_eq!(generation.answer(), RegionAnswer::Replaced);
    assert!(!generation.read().await.unwrap(), "nor does it write");
}

#[tokio::test]
async fn a_serving_node_stops_answering_at_its_next_observation_of_the_replacement() {
    let witness = Witness::serving();
    let generation = open(&witness, &Suspending::new()).await.unwrap();
    assert_eq!(generation.answer(), RegionAnswer::Served);

    witness.set(Some(WriterGeneration::Retired(fence())));
    generation.observe().await.unwrap();
    assert_eq!(generation.answer(), RegionAnswer::Replaced);

    witness.set(None);
    generation.observe().await.unwrap_err();
    assert_eq!(generation.answer(), RegionAnswer::Replaced, "a replaced cell stays replaced");
}

#[tokio::test]
async fn a_node_cut_off_from_the_witness_answers_for_the_life_of_its_last_observation() {
    let (witness, clock) = (Witness::serving(), Suspending::new());
    let generation = open(&witness, &clock).await.unwrap();
    witness.set(None);

    clock.suspend(OBSERVATION_LIVES / 2);
    generation.observe().await.unwrap_err();
    assert_eq!(generation.answer(), RegionAnswer::Served);

    clock.suspend(OBSERVATION_LIVES / 2);
    assert_eq!(generation.answer(), RegionAnswer::Unwitnessed);

    witness.set(Some(WriterGeneration::Serving { generation: ONE, admitted_loss: None }));
    generation.observe().await.unwrap();
    assert_eq!(generation.answer(), RegionAnswer::Served, "a healthy region answers again once the witness does");
}
