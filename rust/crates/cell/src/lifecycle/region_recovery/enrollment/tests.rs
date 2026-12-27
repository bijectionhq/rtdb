use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use bijection_effects::Pause;
use rtdb_keys::{
    family_head::recovery::{
        Bucket, ClosureLink, Generation, IssuerMark, RegionalKey, Window,
        cell::{AdmittedLoss, CellCertificate, CellManifest, CellRecoveryView, DatabaseCut, LiveBucket, ReaderGrant, RegionLoss, WriterFence},
    },
};
use rtdb_value::timestamp::Timestamp;

use super::*;

const ONE: NonZeroU64 = NonZeroU64::MIN;

fn grant() -> ReaderGrant {
    let loss = RegionLoss {
        operation: uuid::Uuid::from_u128(1), source_cell: "cell".into(), replacement_cell: "replacement".into(),
        partner_region: "eu-west-1".into(), manifest_digest: [7; 32], expected_writer_generation: ONE,
    };
    ReaderGrant { fence: WriterFence { loss, generation: ONE.checked_add(1).unwrap() }, expires_at: Timestamp(1) }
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

    async fn compare_and_retire(&self, _: &ReaderGrant) -> Result<()> { unreachable!("a node retires no cell") }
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

const DATABASE: uuid::Uuid = uuid::Uuid::from_u128(1);

fn bucket() -> Bucket {
    let generation = |number| Generation { database: DATABASE, number };
    Bucket {
        domain: "domain".into(), database: DATABASE, founder: DATABASE, class: "week".into(), epoch: ONE,
        start: Timestamp(10), expires_at: Timestamp(40),
        regional_keys: [("east", 1), ("west", 2)].map(|(region, number)| RegionalKey { region: region.into(), generation: generation(number) }),
        escrow: generation(3),
    }
}

/// The cuts as one node reads them: the covered version, the witness time and the open erase of whole rows, or no answer
/// while cut off.
struct Cuts(Mutex<Option<Option<(u64, i64, Option<u64>)>>>);

#[async_trait]
impl CellCoverageRead for Cuts {
    async fn latest(&self, cell: &str) -> Result<Option<(CellCertificate, CellRecoveryView)>> {
        let answer = self.0.lock().ok_or_else(|| Anomaly::from_code(rtdb_keys::errors::KEY_HOME, "The witness cannot be reached"))?;
        let Some((covered_version, now, open_erase)) = answer else { return Ok(None) };
        let manifest = CellManifest {
            cell: cell.into(), source_region: "east".into(), partner_region: "west".into(), prefix: "recovery/cell/19".into(),
            barrier: ONE, census: Timestamp(19),
            databases: vec![DatabaseCut {
                open_erase,
                held_rows: rtdb_keys::family_head::recovery::HeldRows::NotKnown,
                bucket: bucket(), writer_epoch: ONE, covered_position: covered_version, covered_version,
                covered_time: Timestamp(18), bucket_time: Timestamp(18),
                certificate_locator: "recovery/cell/19/1/certificate".into(), certificate_digest: [7; 32],
            }],
            behind: Default::default(),
        };
        let before = IssuerMark { issuer: uuid::Uuid::from_u128(9), position: 1, chain: [1; 32] };
        let digest = manifest.digest()?;
        let view = CellRecoveryView {
            cell: cell.into(), head: ClosureLink { before, position: 2, effect: digest }.after()?, now: Timestamp(now), latest: Some(digest),
            live_buckets: vec![LiveBucket {
                bucket: bucket(),
                window: Window { width_micros: NonZeroU64::new(10).unwrap(), window_micros: NonZeroU64::new(30).unwrap() },
                restorable_floor: rtdb_value::coord::Version(0),
            }],
            writer: WriterGeneration::Serving { generation: ONE, admitted_loss: None },
        };
        Ok(Some((CellCertificate { manifest, before, successors: Vec::new() }, view)))
    }
}

struct SupersededCuts(Arc<Cuts>);

#[async_trait]
impl CellCoverageRead for SupersededCuts {
    async fn latest(&self, cell: &str) -> Result<Option<(CellCertificate, CellRecoveryView)>> {
        let mut latest = self.0.latest(cell).await?;
        if let Some((_, view)) = &mut latest {
            view.latest = None;
        }
        Ok(latest)
    }
}

#[tokio::test]
async fn an_absent_or_unverifiable_certificate_clears_the_previous_coverage() {
    let cuts = Arc::new(Cuts(Mutex::new(Some(Some((12, 25, None))))));
    let shipped = ShippedCuts { cuts: cuts.clone(), max_uncovered_commits: None };
    let mut coverage = ObservedCoverage::open(shipped, CellName::try_from("cell".to_owned()).unwrap()).await.unwrap();
    assert_eq!(coverage.of(DATABASE).covered, Some(12));

    *cuts.0.lock() = Some(None);
    coverage.observe().await.unwrap();
    assert_eq!(coverage.of(DATABASE).covered, None);

    *cuts.0.lock() = Some(Some((13, 25, None)));
    coverage.observe().await.unwrap();
    assert_eq!(coverage.of(DATABASE).covered, Some(13));

    coverage.shipped.cuts = Arc::new(SupersededCuts(cuts));
    coverage.observe().await.unwrap();
    let seen = coverage.of(DATABASE);
    assert_eq!((seen.covered, seen.census_us, seen.open_erase), (None, None, None));
}

#[tokio::test]
async fn a_node_knows_what_its_newest_valid_cut_covers_and_keeps_it_while_the_witness_is_away() {
    let cuts = Arc::new(Cuts(Mutex::new(Some(None))));
    let shipped = ShippedCuts { cuts: cuts.clone(), max_uncovered_commits: NonZeroU64::new(5) };
    let coverage = ObservedCoverage::open(shipped, CellName::try_from("cell".to_owned()).unwrap()).await.unwrap();
    let seen = || { let seen = coverage.of(DATABASE); (seen.covered, seen.census_us) };
    assert_eq!(seen(), (None, None), "nothing is certified yet");
    assert_eq!(coverage.of(DATABASE).limit, NonZeroU64::new(5));

    *cuts.0.lock() = Some(Some((12, 25, None)));
    coverage.observe().await.unwrap();
    assert_eq!(seen(), (Some(12), Some(19)));
    let other = coverage.of(uuid::Uuid::from_u128(2));
    assert_eq!((other.covered, other.census_us), (None, None), "the cut holds no such database");

    *cuts.0.lock() = None;
    coverage.observe().await.unwrap_err();
    assert_eq!(seen(), (Some(12), Some(19)));

    *cuts.0.lock() = Some(Some((12, 25, Some(11))));
    coverage.observe().await.unwrap();
    assert_eq!(seen(), (Some(12), Some(19)), "the limit goes on counting from the cut, so an erase stops no write");
    assert_eq!(coverage.of(DATABASE).recoverable(), (None, None), "a loss brings nothing back while the erase is open");

    *cuts.0.lock() = Some(Some((12, 41, None)));
    coverage.observe().await.unwrap();
    assert_eq!(seen(), (None, None), "an image whose bucket expired restores nothing");
}

async fn open(witness: &Arc<Witness>, clock: &Arc<Suspending>) -> Result<ObservedGeneration> {
    ObservedGeneration::open(witness.clone(), CellName::try_from("cell".to_owned()).unwrap(), clock.clone()).await
}

#[tokio::test]
async fn a_region_that_returns_answers_nothing_from_its_first_statement() {
    let witness = Witness::serving();
    witness.set(Some(WriterGeneration::Retired(grant())));
    let generation = open(&witness, &Suspending::new()).await.expect("a node of a replaced cell starts, for its maintenance");
    assert_eq!(generation.answer(), RegionAnswer::Replaced);
    assert!(!generation.read().await.unwrap(), "nor does it write");
}

#[tokio::test]
async fn a_serving_node_stops_answering_at_its_next_observation_of_the_replacement() {
    let witness = Witness::serving();
    let generation = open(&witness, &Suspending::new()).await.unwrap();
    assert_eq!(generation.answer(), RegionAnswer::Served);

    witness.set(Some(WriterGeneration::Retired(grant())));
    generation.observe().await.unwrap();
    assert_eq!(generation.answer(), RegionAnswer::Replaced);

    witness.set(None);
    generation.observe().await.unwrap_err();
    assert_eq!(generation.answer(), RegionAnswer::Replaced, "a replaced cell stays replaced");

    witness.set(Some(WriterGeneration::Serving { generation: ONE, admitted_loss: None }));
    generation.observe().await.unwrap();
    assert_eq!(generation.answer(), RegionAnswer::Replaced);
}

#[test]
fn a_serving_reply_refreshes_only_an_absent_or_older_sample() {
    assert!(step::refresh_serving(true, None));
    assert!(step::refresh_serving(true, Some(true)));
    assert!(!step::refresh_serving(true, Some(false)));
    assert!(!step::refresh_serving(false, Some(true)));
    assert!(!step::refresh_serving(false, None));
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
