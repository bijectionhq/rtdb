//! One question about the whole system: once an erase has its receipt, does any stored byte still give back what was erased?
//!
//! A database with every kind of table and index holds a marker of its own in each key and value of one unit. Each schedule
//! shapes its history in another way, erases the unit and waits for the receipt. Then everything that is stored is read, in
//! both regions and under the keys of either one: the objects as they lie and as far as a key opens them, the registers,
//! the heads, the records of each log, and the files of the keepers. [`scan`] searches it and knows no format.
//!
//! Two things show that the search is not blind. Before the erase it finds every marker, and after the receipt it still finds
//! the one of the row that is kept. One schedule leaves out a pass that a receipt needs, and the search finds what is left.
//! Another puts the retractions of an index section back, and the search finds them.
//!
//! Some records hold the plain digest of a unit's name where no key protects it, for as long as they stand. [`GUESSED`] names
//! them, and the test over it fails for a record that the list lacks and for one that is repaired.
//!
//! What it cannot see:
//! - A value that is stored only in a computed form: a quantised vector, a sum, a sketch, a filter, a bit-packed or delta
//!   coded column, a piece of a key that is shorter than the window of the search. `dev/architecture/erasure.md`, "Values in
//!   a computed form", says what an erase does with each.
//! - A keyed digest, and a plain digest over more than the marker, except the address of a unit, which it knows.
//! - A record in the files of a keeper, which is sealed. The log is read as far as its feed serves it.
//! - The copies of row deadlines outside the database, which the cell crate clears, and the lease space of a real provider.
//! - The memory of a process, its caches, spilled files, metrics and messages.
//! - An answer that the server holds for a client: no session runs here. The host test
//!   `a_held_answer_names_its_units_and_places_under_a_key_alone` looks at one.
//! - A row that the unit filter of its file leaves out, which stays until a merge reads the file.
//! - What a client, a backup or a provider that keeps old versions has.

mod scan;

use std::collections::BTreeMap;

use rtdb_blob::{BlobStore as _, memory::MemoryBlobStore};
use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_keys::memory::ManualLeaseClock;
use rtdb_typed::{
    erase::binding::{self, BindingIntent, BindingRef, BoundUnit},
    instant::{self, Op, Sample},
    model::{ColumnDef, ColumnType, F32, F64, IndexDef, IndexKind, OnExpire, TableDef, TableName, ValidMode, Value as CellValue},
};
use rtdb_unit_store::unit_store::PlaintextTier;
use {rtdb_domain::scope::{ScopeFilter, ScopeTagColumn, WriteLabels}, rtdb_value::key_id::KeyId};

use super::*;
use crate::test_support::cell::RegionCopies;
use scan::Needles;

const DAY: i64 = 86_400_000_000;

/// The markers that are text. Each is the whole key or value that its name says, or lies in the middle of it.
const TEXTS: [&str; 18] = [
    "row.key", "row.value", "row.blob", "row.text", "row.next", "pair.key", "gone.key", "gone.value", "slice.place", "slice.key",
    "slice.value", "series.place", "series.id", "series.value", "series.label", "claim.subject", "claim.carrier", "text.place",
];
/// The markers of versions that were replaced or deleted. Compaction drops them once the window has passed.
const DROPPED: [&str; 3] = ["row.value", "gone.key", "gone.value"];
const FORK_TEXTS: [&str; 2] = ["fork.key", "fork.value"];
const NUMBERS: [&str; 3] = ["row.lon", "row.lat", "row.amount"];
/// What an erase leaves by design, and only under a key: the ledger and the closed-unit set know an erased unit by its address
/// digest. The key of a row is not here, because it is erased content (guarantee `LogicalErasure` of `spec/rtdb.allium`).
const STAYS: [&str; 2] = ["unit address", "claim.unit address"];
/// The records that hold the address digest of a unit where no key protects it, each with a part of the place where it lies.
/// Whoever reads the storage can test a guess of the unit's name there (`Open` under `LogicalErasure`). A record that is
/// repaired leaves this list and that line.
const GUESSED: [(&str, &str); 3] = [
    ("the register of a retention hold", "/fork-fence"), ("the custody of a staged payload", "collection/staged-payload/"),
    ("a root that owes an erase", OWING_ROOT),
];
const OWING_ROOT: &str = "encoded root that owes an erase";
const KEPT: &str = "kept.value";
/// In the name of a place whose bytes a key opened.
const UNDER: &str = "under the";

#[derive(Clone, Copy, Debug)]
enum ForkAt { Head, BeforeTheRewrite, ValidTime }

#[derive(Clone, Copy, Debug)]
struct Schedule {
    seed: u64,
    fork: Option<ForkAt>,
    archive: bool,
    restore: bool,
    /// The window passes and compaction drops the replaced versions before the erase, so the erase cannot name them.
    compacted: bool,
}

struct Markers { seed: u64 }

impl Markers {
    fn digest(&self, name: &str) -> [u8; 32] { Sha256::digest([&self.seed.to_be_bytes()[..], name.as_bytes()].concat()).into() }

    /// 32 letters and digits that only `name` has under this seed.
    fn text(&self, name: &str) -> String {
        self.digest(name).iter().map(|byte| char::from(b"abcdefghijklmnopqrstuvwxyz0123456789"[usize::from(byte % 36)])).collect()
    }

    fn bytes(&self, name: &str) -> Vec<u8> { self.text(name).into_bytes() }

    fn number(&self, name: &str) -> u64 { u64::from_be_bytes(*self.digest(name).first_chunk().unwrap()) }

    /// A number in `(0, limit)` that needs every bit of its fraction.
    fn degrees(&self, name: &str, limit: f64) -> f64 { (self.number(name) >> 11 | 1) as f64 / (1_u64 << 53) as f64 * limit }

    fn amount(&self) -> i64 { (self.number("row.amount") >> 5 | 1 << 58) as i64 }

    fn embedding(&self) -> Vec<f32> {
        self.digest("row.embedding")[..16].chunks_exact(4)
            .map(|part| (u32::from_be_bytes(part.try_into().unwrap()) >> 8 | 1) as f32 / (1 << 24) as f32).collect()
    }

    fn unit(&self) -> Vec<u8> { [b"unit/".as_slice(), &self.bytes("unit")].concat() }

    fn claimed_unit(&self) -> [u8; 10] { *self.digest("claim.unit").first_chunk().unwrap() }

    /// A value of several pages with its marker in the middle.
    fn blob(&self) -> Vec<u8> {
        let mut blob: Vec<u8> = (0..200_000_u32).map(|at| (at.wrapping_mul(2_654_435_761) >> 24) as u8).collect();
        blob.splice(100_000..100_000, self.bytes("row.blob"));
        blob
    }

    fn needles(&self, claimed: &BoundUnit) -> Needles {
        let mut needles = Needles::default();
        for name in TEXTS.into_iter().chain(FORK_TEXTS).chain([KEPT, "unit"]) { needles.text(name, &self.bytes(name)); }
        needles.digest("row.key digest", &Sha256::digest(adapter_key(&self.bytes("row.key"))));
        needles.digest("unit digest", &Sha256::digest(self.unit()));
        needles.text("claim.unit", &self.claimed_unit());
        needles.digest("claim.unit digest", &Sha256::digest(claimed.bytes()));
        needles.digest(STAYS[0], &KeyId::of(&self.unit()).0);
        needles.digest(STAYS[1], &KeyId::of(&claimed.bytes()).0);
        needles.number("row.lon", self.degrees("row.lon", 170.0).to_bits());
        needles.number("row.lat", self.degrees("row.lat", 80.0).to_bits());
        needles.number("row.amount", self.amount() as u64);
        needles.numbers("row.embedding", &self.embedding());
        needles
    }
}

async fn keyrings(
    first: &Arc<rtdb_keys::register_media::RegisterMedia>, second: &Arc<rtdb_keys::register_media::RegisterMedia>, kms: &Arc<keyhome::MemoryKms>, lease: &Arc<ManualLeaseClock>,
) -> Arc<UnitKeyrings> {
    let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", first.clone(), second.clone(), keyhome::KeyRuntime::host()).await.unwrap();
    let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::with_clock(Arc::new(home), kms.clone(), lease.clone()));
    Arc::new(UnitKeyrings::with_clock(lineages, lease.clone()))
}

/// A cell with a recovery region: its own bucket of keys and its own copies of the history.
struct World {
    cell: Cell,
    lease: Arc<ManualLeaseClock>,
    kms: Arc<keyhome::MemoryKms>,
    serving: Arc<rtdb_keys::register_media::RegisterMedia>,
    recovery: Arc<rtdb_keys::register_media::RegisterMedia>,
    copies: Arc<MemoryBlobStore>,
    /// The root and its forks.
    members: Vec<Uuid>,
}

impl World {
    async fn open() -> Self {
        let lease = Arc::new(ManualLeaseClock::default());
        let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::new([41; 32]), rtdb_effects::system::entropy()));
        let (serving, recovery) = (Arc::new(rtdb_keys::register_media::RegisterMedia::memory("serving")), Arc::new(rtdb_keys::register_media::RegisterMedia::memory("recovery")));
        let copies = MemoryBlobStore::new("copies");
        let keys = keyrings(&serving, &recovery, &kms, &lease).await;
        let cell = Cell::with_recovery_region(keys, lease.clone(), RegionCopies(copies.clone()));
        cell.logs.keepers().keeper_set().keep_appended();
        cell.create(DATABASE).await;
        Self { cell, lease, kms, serving, recovery, copies, members: vec![DATABASE] }
    }

    /// Everything that is stored, with the name of where it lies. A name of an object is a stored byte too.
    async fn stored(&self) -> Vec<(String, Vec<u8>)> {
        let ctx = rtdb_blob::ReadContext::foreground();
        let homes = [
            ("serving", keyrings(&self.serving, &self.recovery, &self.kms, &self.lease).await),
            ("recovery", keyrings(&self.recovery, &self.serving, &self.kms, &self.lease).await),
        ];
        let mut stored = Vec::new();
        for (region, leaf) in [("serving", &self.cell.leaf), ("recovery", &self.copies)] {
            for meta in rtdb_blob::list_all(leaf.as_ref(), None, rtdb_blob::DEFAULT_LIST_PAGE_LIMIT, &ctx).await.unwrap() {
                let place = format!("{region} object {}", meta.key);
                stored.push((format!("name of {place}"), meta.key.to_string().into_bytes()));
                stored.push((place, leaf.read(&meta.key, None, &ctx).await.unwrap().to_vec()));
            }
            for (home, keys) in &homes {
                let units = open_leaf(leaf, Arc::clone(keys), PlaintextTier::Off);
                for unit in units.list(None).await.unwrap() {
                    if !rtdb_unit_store::unit_name::is_unit(&unit.key) { continue; }
                    let place = format!("{region} unit {} {UNDER} {home} keys", unit.key);
                    stored.extend(opened(&units, &unit.key).await.into_iter().map(|part| (place.clone(), part)));
                }
            }
        }
        let marks = self.cell.marks_space();
        for meta in marks.list_all(None, &ctx).await.unwrap() {
            let Some((bytes, _)) = marks.get_tagged(&meta.key, &ctx).await.unwrap() else { continue };
            stored.push((format!("name of register {}", meta.key), meta.key.to_string().into_bytes()));
            stored.push((format!("register {}", meta.key), bytes.to_vec()));
        }
        for &member in &self.members {
            let head = self.cell.logs.keepers().head_bytes(&self.cell.logs.parent_ref(member)).await.expect("a member has a head");
            stored.push((format!("head of {member}"), head.to_vec()));
            for (home, keys) in &homes { self.log_of(member, home, keys, &mut stored).await; }
        }
        stored
    }

    /// The records that the log of `member` still serves, each as it is stored and as `keys` open it.
    async fn log_of(&self, member: Uuid, home: &str, keys: &Arc<UnitKeyrings>, stored: &mut Vec<(String, Vec<u8>)>) {
        let keys = rtdb_record_payload::RecordKeys::new(
            Arc::clone(keys), rtdb_keys::names::LineageId(DATABASE.into_bytes()), member,
        );
        for position in 1..=self.cell.committed(member).await.0 {
            let record = match self.cell.logs.record(member, Lsn(position)).await {
                Ok(Some(record)) => record,
                Ok(None) => continue,
                Err(error) if error.code.name == "rtdb.cell-logs/below-root" => continue,
                Err(error) => panic!("record {position} of {member}: {error}"),
            };
            let place = format!("record {position} of {member}");
            let frame = rtdb_log::segment_log::commitment::StoredFrame::decode(&record.bytes).unwrap();
            let header = &frame.opening.header;
            let address = header.coordinates().unwrap().address(Lsn(position)).unwrap();
            if let Some(payload) = keys.open(address, header, &record.plain_commit, frame.ciphertext).await.unwrap() {
                stored.push((format!("{place} {UNDER} {home} keys"), payload.plaintext().to_vec()));
            }
            stored.push((place, record.bytes.to_vec()));
        }
    }

    /// Where each marker is found, by its name.
    async fn found(&self, needles: &Needles) -> BTreeMap<String, BTreeSet<String>> {
        let mut found: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for (place, bytes) in self.stored().await {
            for name in needles.found_in(&bytes) { found.entry(name).or_default().insert(place.clone()); }
        }
        // A simulated disk says only whether it holds given bytes. A keeper compresses nothing itself, so what is wrapped in its
        // files came wrapped in a record: each such part of every record ever appended is looked for as it was sent.
        let keepers = self.cell.logs.keepers().keeper_set();
        for (name, places) in needles.found_by(|needle| keepers.files_holding(needle)) {
            found.entry(name).or_default().extend(places);
        }
        for record in keepers.appended() {
            for (names, piece) in needles.wrapped_in(&record) {
                let places = keepers.files_holding(piece);
                if places.is_empty() { continue; }
                for name in names { found.entry(name).or_default().extend(places.iter().cloned()); }
            }
        }
        found
    }

    /// Where a marker is found that no key protects, and which.
    async fn open_to_all(&self, needles: &Needles) -> BTreeSet<(String, String)> {
        self.found(needles).await.into_iter()
            .flat_map(|(name, places)| places.into_iter().map(move |place| (place, name.clone())))
            .filter(|(place, _)| !place.contains(UNDER)).collect()
    }

    async fn park(&self, mut writer: WriterCore) {
        let mut lifecycle = writer.seat_lifecycle();
        let parked = lifecycle.park_cold().await.unwrap();
        lifecycle.seal_parked(parked).await.unwrap();
    }

    /// Runs what a cell runs after the erase at `position` of the root, until its receipt says that the unit is purged. The
    /// databases that `without_passes` names run no erase pass of their own. Answers whether the receipt came.
    async fn settle(&self, position: u64, without_passes: &[Uuid]) -> bool {
        let cell = &self.cell;
        let marks = cell.storage.masking_marks().unwrap();
        for _ in 0..10 {
            for &db in self.members.iter().filter(|db| !without_passes.contains(db)) {
                Collector::over(&cell.passes, cell.keeper_time(db)).run_erasures(db).await.unwrap();
            }
            for &db in &self.members {
                let mut writer = cell.writer(db, 1).await;
                writer.erasure_work().hold_family_closure().await.unwrap();
                writer.forks().retained_root(None).await.unwrap();
                cell.logs.compact_all(db, &mut writer).await.unwrap();
                self.park(writer).await;
            }
            // Longer than every lease. All rounds together stay inside the history window, so that no row leaves by its age.
            cell.at(cell.time.load(Ordering::SeqCst) + 100_000_000_000);
            cell.past_lease();
            for &db in &self.members {
                Reclamation::over(&cell.passes, cell.keeper_time(db)).with_retirement(&cell.key_retirement)
                    .collect_db(&cell.logs.observer(db)).await.unwrap();
            }
            for &issuer in &self.members {
                // An erase of the root reaches every member. The entry with which a fork resolves it names the fork alone.
                let reached = if issuer == DATABASE { self.members.clone() } else { vec![issuer] };
                for at in rtdb_erase_ledger::erase_ledger::listed(cell.store.as_ref(), "test", issuer).await.unwrap() {
                    for &member in &reached {
                        let collector = Collector::over(&cell.passes, cell.keeper_time(issuer));
                        let log = cell.logs.observer(member);
                        collector.review_frames(&log, issuer, at).await.unwrap();
                        collector.review_images(&log, issuer, at).await.unwrap();
                    }
                }
            }
            let records = rtdb_erasure::settlement::ErasureRecords::new(cell.store.as_ref(), "test", DATABASE, Some(marks));
            if records.purge_landed(position).await.unwrap() { return true; }
        }
        false
    }

    /// [`Self::settle`], then what a status and the later collections do: the receipt is archived, and the review of the erases
    /// in their order raises the record to `position`.
    async fn settle_in_order(&self, position: u64) {
        assert!(Box::pin(self.settle(position, &[])).await, "no receipt: {}", self.held(position).await);
        let cell = &self.cell;
        let records = rtdb_erasure::settlement::ErasureRecords::new(cell.store.as_ref(), "test", DATABASE, cell.storage.masking_marks());
        let committed = records.committed(position).await.unwrap().unwrap();
        let erased = rtdb_value::coord::Cut::new(DATABASE.into_bytes(), position);
        let judged = records.debts(&committed).await.unwrap();
        let state = records.state(erased, &committed, |_| 0).await.unwrap();
        records.archive_settled(position, &committed, judged, state, async { Ok(()) }).await.unwrap();
        for _ in 0..4 {
            cell.at(cell.time.load(Ordering::SeqCst) + 100_000_000_000);
            cell.past_lease();
            for &db in &self.members {
                Collector::over(&cell.passes, cell.keeper_time(db)).run_erasures(db).await.unwrap();
                Reclamation::over(&cell.passes, cell.keeper_time(db)).with_retirement(&cell.key_retirement)
                    .collect_db(&cell.logs.observer(db)).await.unwrap();
            }
            let settled = rtdb_erase_ledger::settled::frontier(cell.store.as_ref(), "test", DATABASE).await.unwrap();
            if settled.is_some_and(|settled| settled.through >= position) { return; }
        }
        panic!("the erase has its receipt and never settled");
    }

    /// Retires the models that the erase at `position` of the root took, as the follow-up of an erase does in a cell.
    async fn retire_models(&self, position: u64) {
        use rtdb_erasure::progress::{EraseProgress, EraseProgressRecords};

        let cell = &self.cell;
        Collector::over(&cell.passes, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
        let writer = cell.writer(DATABASE, 1).await;
        let tag = rtdb_unit_store::publication::UploadTag::erase_job(cell.store.clone(), DATABASE, position);
        let (keys, marking) = writer.options.units.publication(tag);
        let (_, subjects) = rtdb_erase_ledger::erase_ledger::subjects(cell.store.as_ref(), "test", DATABASE, position).await.unwrap();
        let models: BTreeSet<_> = subjects.reach(&rtdb_index::generation::router_models_table()).unwrap().into_keys().collect();
        let retired = crate::WriterHandle::new(writer).retire_erased_routers(rtdb_value::coord::Version(position), models).await.unwrap();
        let progress = EraseProgressRecords::new(marking.as_ref(), "test");
        for retirement in retired {
            let at_micros = cell.time.load(Ordering::SeqCst);
            progress.write(DATABASE, position, &EraseProgress::RouterRetired { retirement, at_micros }).await.unwrap();
        }
        keys.publish().await.unwrap();
    }

    /// What still holds the erase at `position`, for the message of a test that waits for its receipt.
    async fn held(&self, position: u64) -> String {
        let mut held = String::new();
        for &member in &self.members {
            let collector = Collector::over(&self.cell.passes, self.cell.keeper_time(DATABASE));
            let log = self.cell.logs.observer(member);
            held += &format!("{member}: frames {:?}, images {:?}; ",
                collector.review_frames(&log, DATABASE, position).await, collector.review_images(&log, DATABASE, position).await);
        }
        held
    }
}

/// The parts of `unit` that its keys still open. A value can cross a page, so pages that follow each other are one part.
async fn opened(units: &UnitStore, unit: &rtdb_blob::key::ObjectKey) -> Vec<Vec<u8>> {
    use rtdb_blob::error::Error;

    // Any other error would make the search blind without a word.
    let gone = |error: &Error| matches!(error, Error::KeyPunctured { .. } | Error::UnitKeyMissing { .. } | Error::ErasedUnderView);
    let header = match units.header_of(unit).await {
        Ok(header) => header,
        Err(error) if gone(&error) => return Vec::new(),
        Err(error) => panic!("{unit}: {error}"),
    };
    let reader = units.unit_reader(unit).await.unwrap();
    let mut parts = vec![Vec::new()];
    for page in 0..header.page_count() {
        match reader.read(reader.page_range(page).unwrap()).await {
            Ok(bytes) => parts.last_mut().unwrap().extend_from_slice(&bytes),
            Err(error) if gone(&error) => parts.push(Vec::new()),
            Err(error) => panic!("page {page} of {unit}: {error}"),
        }
    }
    parts
}

fn slices() -> TableName { TableName::new("app", "slices").unwrap() }

fn samples() -> TableName { TableName::new("app", "samples").unwrap() }

/// The adapter table with a column and an index of each kind, and a total that keeps what an erase takes.
fn every_index() -> TableDef {
    let mut definition = indexed_by_value();
    let column = |name: &str, ty| ColumnDef { name: name.into(), ty, nullable: true, backfill: None };
    definition.columns.extend([
        column("blob", ColumnType::Binary), column("text", ColumnType::Utf8), column("embedding", ColumnType::Vector { dims: 4 }),
        column("spot", ColumnType::Point),
    ]);
    let index = |name: &str, kind| IndexDef { name: name.into(), kind };
    definition.indexes.extend([
        index("by_text", IndexKind::Text { column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new() }),
        index("by_embedding", IndexKind::Vector {
            column: "embedding".into(), filter_fields: Vec::new(), recall: None, model: None, router: Default::default(),
        }),
        index("by_spot", IndexKind::Spatial { column: "spot".into(), filter_fields: Vec::new() }),
        index("kept", IndexKind::Total {
            group_by: Vec::new(), sums: vec![COUNT.into()], keeps_erased: true, overflow: Default::default(),
            on_expire: OnExpire::Drop, bound: None,
        }),
    ]);
    definition
}

/// The row with a marker in every column.
fn full_row(markers: &Markers, value: &str) -> adapter::Mutation {
    let unit = markers.unit();
    let adapter::Mutation::Put { table, mut row } = put_unit(&markers.bytes("row.key"), &markers.bytes(value), &unit) else { unreachable!() };
    let spot = CellValue::Point { lon: F64(markers.degrees("row.lon", 170.0)), lat: F64(markers.degrees("row.lat", 80.0)) };
    row.columns.extend([
        (COUNT, CellValue::Int64(markers.amount())), ("blob", CellValue::Binary(markers.blob())),
        ("text", CellValue::Utf8(format!("the {} fox", markers.text("row.text")))),
        ("embedding", CellValue::Vector(markers.embedding().into_iter().map(F32).collect())), ("spot", spot),
    ].map(|(name, value)| (name.to_owned(), adapter::Term::Value(value))));
    adapter::Mutation::Put { table, row }
}

/// A row alone in its place, whose name only the text statistics of the place can hold after the row's versions are gone.
fn text_row(markers: &Markers, text: &str) -> adapter::Mutation {
    let adapter::Mutation::Put { table, mut row } = put_unit(b"text", b"text", &markers.unit()) else { unreachable!() };
    row.place = markers.bytes("text.place");
    row.columns.insert("text".into(), adapter::Term::Value(CellValue::Utf8(text.into())));
    adapter::Mutation::Put { table, row }
}

fn slice(markers: &Markers) -> adapter::Mutation {
    let adapter::Mutation::Put { mut row, .. } = put_unit(&markers.bytes("slice.key"), &markers.bytes("slice.value"), &markers.unit())
        else { unreachable!() };
    row.place = markers.bytes("slice.place");
    row.valid_from = Some(adapter::Instant::At(300));
    row.valid_to = Some(adapter::Instant::At(500));
    adapter::Mutation::Put { table: slices(), row }
}

fn sample(markers: &Markers) -> adapter::Mutation {
    let label = markers.bytes("series.label");
    adapter::Mutation::InstantSeries(instant::Edit {
        table: samples(), place: markers.bytes("series.place"), series_id: markers.bytes("series.id"), label: label.clone(), key_payload: vec![],
        op: Op::Put(Sample {
            at_micros: 300, accepted_micros: None, expires_after_micros: None, expires_micros: None, value: markers.bytes("series.value"),
            label, units: [markers.unit()].into(),
        }),
    })
}

/// A history of one schedule, up to the erase.
struct Written {
    world: World,
    needles: Needles,
    root: WriterCore,
    fork: Option<WriterCore>,
    epoch: u64,
    erased: BTreeSet<Vec<u8>>,
}

async fn applied(world: &World, writer: &mut WriterCore, epoch: u64, retry: u8, ops: Vec<adapter::Mutation>) -> Receipt {
    let request = submission(&world.cell, writer, retry, vec![], ops);
    let receipt = submit(writer, epoch, request).await;
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
    receipt
}

async fn write(schedule: Schedule) -> Written {
    let markers = Markers { seed: schedule.seed };
    let mut world = World::open().await;
    let mut root = world.cell.writer(DATABASE, 1).await;
    root.set_history_window(Duration::from_secs(90 * 86_400)).await.unwrap();
    let epoch = root.writes().adapter_writer().await.unwrap().epoch;
    let (unit, place) = (markers.unit(), ScopeTagColumn { column: "_place".into() });

    world.cell.at(10 * DAY);
    let mut valid = indexed_by_value();
    (valid.table, valid.valid_mode) = (slices(), ValidMode::Period);
    let series = TableDef {
        table: samples(), valid_mode: ValidMode::Instant, expires: true,
        columns: ["value", "label"].map(|name| ColumnDef { name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None }).into(),
        indexes: vec![], place_by: None,
    };
    applied(&world, &mut root, epoch, 1, vec![
        // The kept total sums a field of the rows with a unit, so the definition says that no unit covers it.
        adapter::Mutation::DefineWithCoverage { def: every_index(), visibility: None, uncovered_fields: [COUNT.to_owned()].into() },
        adapter::Mutation::Define(valid), adapter::Mutation::Define(series),
        adapter::Mutation::DefineGoverned { def: binding::definition(), visibility: place },
    ]).await;
    // The kept total has the sum of two rows, so that it does not repeat the number of one.
    let mut pair = put_unit(&markers.bytes("pair.key"), b"pair", &unit);
    let adapter::Mutation::Put { row, .. } = &mut pair else { unreachable!() };
    row.columns.insert(COUNT.into(), adapter::Term::Value(CellValue::Int64(1_234_567)));
    let first = applied(&world, &mut root, epoch, 2, vec![
        full_row(&markers, "row.value"), pair, put_unit(&markers.bytes("gone.key"), &markers.bytes("gone.value"), &unit),
        slice(&markers), sample(&markers), text_row(&markers, "one"), put_value(b"kept", &markers.bytes(KEPT)),
    ]).await;

    let (claim, subject) = (b"singleton".to_vec(), *markers.bytes("claim.subject").first_chunk::<32>().unwrap());
    let key = rtdb_value::place::row_key(&claim, &subject);
    let rtdb_domain::cell::Cell::At(at) = rtdb_tx::typed::placer::place_row(&root.head(), &binding::table(), &key).unwrap()
        else { panic!("a binding has a numeric cell") };
    let claimed = BoundUnit::new_dated(at, (10 * DAY / 1_000) as u64, markers.claimed_unit()).unwrap();
    let adapter::Mutation::Put { table, row } = put_value(b"carrier", &markers.bytes("claim.carrier")) else { unreachable!() };
    let bindings = vec![BindingRef { place: claim, subject, intent: BindingIntent::Propose(claimed) }];
    let blind = ScopeFilter::PublicOnly.for_decision().with_write_labels(WriteLabels::Only([b"singleton".to_vec()].into()));
    let request = submission(&world.cell, &root, 3, vec![], vec![adapter::Mutation::PutBound { table, row, bindings }]);
    let bound = root.writes().adapter_submit(epoch, PRINCIPAL, request, blind).await.unwrap();
    assert!(matches!(bound.adapter, Some(Evidence::Applied { .. })), "{bound:?}");

    world.cell.at(11 * DAY);
    applied(&world, &mut root, epoch, 4, vec![
        full_row(&markers, "row.next"), text_row(&markers, "two"), delete(&markers.bytes("gone.key")),
    ]).await;
    root.flush_writer().flush().await.unwrap().unwrap();
    world.cell.at(40 * DAY);
    applied(&world, &mut root, epoch, 5, vec![put_value(b"fresh", b"fresh")]).await;
    world.cell.at(40 * DAY + 120_000_000);
    root.flush_writer().flush().await.unwrap().unwrap();
    if schedule.archive {
        let table = adapter_table().table_ref();
        crate::pipeline::flush::publication_tests::archive_aged_runs_of(&world.cell, &mut root, &table).await;
        assert!(root.head().cold_archive(&table).is_some());
    }
    if schedule.restore {
        world.cell.reach(40 * DAY + 121_000_000);
        root.forks().restore_to(first.system_time).await.unwrap();
    }
    if schedule.compacted {
        let before = stored_with_unit(&world.cell, &root, &unit).await;
        for (key, day) in [(31, 110), (32, 111), (33, 112), (34, 113)] {
            world.cell.at(day * DAY);
            publish_root(&mut root, key).await;
            compact_except(&world.cell, &mut root, |_| false).await;
        }
        let after = stored_with_unit(&world.cell, &root, &unit).await;
        assert!((1..before).contains(&after), "compaction dropped the replaced versions alone: {before} before, {after} after");
    }
    root.forks().retained_root(None).await.unwrap();

    let mut fork = None;
    if let Some(at) = schedule.fork {
        let from = match at {
            ForkAt::Head => ForkFrom::Head,
            ForkAt::BeforeTheRewrite => ForkFrom::Position(first.basis.position()),
            ForkAt::ValidTime => ForkFrom::Bitemporal { system_time: None, position: None, valid_time: Timestamp(200) },
        };
        let (mut writer, epoch) = forked_writer(&world.cell, &mut root, CHILD, from).await;
        world.members.push(CHILD);
        applied(&world, &mut writer, epoch, 1, vec![put_unit(&markers.bytes("fork.key"), &markers.bytes("fork.value"), &unit)]).await;
        // In a file of the fork, which only a pass or a merge rewrites.
        writer.flush_writer().flush().await.unwrap().unwrap();
        writer.forks().retained_root(None).await.unwrap();
        fork = Some(writer);
    }
    Written { needles: markers.needles(&claimed), world, root, fork, epoch, erased: [unit, claimed.bytes().to_vec()].into() }
}

impl Written {
    /// Erases the unit and parks every database. Answers the position of the erase.
    async fn erase(&mut self) -> u64 {
        if let Some(fork) = &self.fork { end_idle_hold(fork).await; }
        let erase = adapter::Mutation::Erase(adapter::EraseUnits { units: self.erased.clone(), permit: [7; 32], hold: None, requested_at: None });
        applied(&self.world, &mut self.root, self.epoch, 9, vec![erase]).await;
        newest_erase(&self.root, DATABASE).await
    }
}

async fn park_all(written: Written) -> (World, Needles) {
    let Written { world, needles, root, fork, .. } = written;
    world.park(root).await;
    if let Some(fork) = fork { world.park(fork).await; }
    (world, needles)
}

async fn nothing_is_left(schedule: Schedule) {
    let mut written = Box::pin(write(schedule)).await;
    let before = Box::pin(written.world.found(&written.needles)).await;
    let expected = TEXTS.into_iter().chain(NUMBERS).chain(["row.embedding", "unit", "claim.unit", KEPT])
        .chain(FORK_TEXTS.into_iter().filter(|_| schedule.fork.is_some()))
        .filter(|name| !(schedule.compacted && DROPPED.contains(name)));
    let unseen: Vec<_> = expected.filter(|name| !before.contains_key(*name)).collect();
    assert!(unseen.is_empty(), "{schedule:?}: the search is blind for {unseen:?}");

    let position = Box::pin(written.erase()).await;
    let (world, needles) = park_all(written).await;
    let purged = Box::pin(world.settle(position, &[])).await;
    assert!(purged, "{schedule:?}: no receipt: {}", world.held(position).await);

    let mut after = Box::pin(world.found(&needles)).await;
    assert!(after.remove(KEPT).is_some(), "{schedule:?}: the row that is kept is gone, or the search is blind");
    // Whoever has the bytes and no key can test no guess of a unit: its address digest stays under a key.
    let open: BTreeSet<_> = after.iter().flat_map(|(name, places)| places.iter().map(move |place| (name, place)))
        .filter(|(_, place)| !place.contains(UNDER)).collect();
    assert!(open.is_empty(), "{schedule:?}: readable without a key: {open:#?}");
    after.retain(|name, _| !STAYS.contains(&name.strip_suffix(" digest").unwrap_or(name)));
    assert!(after.is_empty(), "{schedule:?}: left after the receipt: {after:#?}");
}

macro_rules! schedules {
    ($($name:ident: $seed:literal, $fork:expr, archive $archive:literal, restore $restore:literal, compacted $compacted:literal;)*) => {
        $(
            #[tokio::test(start_paused = true)]
            async fn $name() {
                nothing_is_left(Schedule { seed: $seed, fork: $fork, archive: $archive, restore: $restore, compacted: $compacted }).await;
            }
        )*
    };
}

schedules! {
    nothing_is_left_of_a_database: 1, None, archive false, restore false, compacted false;
    nothing_is_left_beside_an_archive: 2, None, archive true, restore false, compacted false;
    nothing_is_left_of_what_a_restore_undid: 3, None, archive false, restore true, compacted false;
    nothing_is_left_in_a_fork_at_the_head: 4, Some(ForkAt::Head), archive false, restore false, compacted false;
    nothing_is_left_in_a_fork_before_the_rewrite: 5, Some(ForkAt::BeforeTheRewrite), archive false, restore false, compacted false;
    nothing_is_left_in_a_fork_at_a_valid_time: 6, Some(ForkAt::ValidTime), archive false, restore false, compacted false;
    nothing_is_left_in_a_fork_beside_an_archive: 7, Some(ForkAt::Head), archive true, restore false, compacted false;
    nothing_is_left_in_a_fork_after_a_restore: 8, Some(ForkAt::Head), archive false, restore true, compacted false;
    nothing_is_left_after_compaction_dropped_the_replaced_versions: 11, None, archive false, restore false, compacted true;
}

/// The control. A receipt of the root waits for the passes of the entry with which a fork resolved the erase, because only they
/// rewrite what the fork wrote itself. Here they do not run. The search finds the row of the fork, and no receipt says
/// that it is gone.
#[tokio::test(start_paused = true)]
async fn without_the_passes_of_a_fork_its_own_row_is_found_and_no_receipt_comes() {
    let mut written = Box::pin(write(Schedule { seed: 9, fork: Some(ForkAt::Head), archive: false, restore: false, compacted: false })).await;
    let position = Box::pin(written.erase()).await;
    let (world, needles) = park_all(written).await;
    assert!(!Box::pin(world.settle(position, &[CHILD])).await, "the receipt would be wrong");
    let found = Box::pin(world.found(&needles)).await;
    assert!(found.contains_key("fork.value"), "the search is blind: {found:#?}");
}

/// A fork trained a vector model on a row that its parent then erased by its id. The entry of the parent names no model of the
/// fork. Without the passes of the fork the model stays, and the review of the parent's erase names the fork that has it.
#[tokio::test(start_paused = true)]
async fn the_receipt_of_an_erase_by_row_id_waits_for_a_model_that_a_fork_trained_before_it_knew() {
    use rtdb_erasure::{ImageStanding, ImagesHeld};
    use rtdb_fold_core::erasure::LedgerMark;

    let mut world = World::open().await;
    world.cell.at(10 * DAY);
    let mut root = world.cell.writer(DATABASE, 1).await;
    root.apply_transaction(&super::super::put(1, 1, "erased")).await.unwrap();
    let (at, image) = root.forks().retained_root(None).await.unwrap();
    world.cell.child(DATABASE, at, image).await;
    world.members.push(CHILD);
    let mut child = world.cell.writer(CHILD, 1).await;
    let epoch = child.writes().adapter_writer().await.unwrap().epoch;
    let stage = super::super::model_without_units(&child.head(), super::super::table(), Vec::new());
    child.writes().apply_router(epoch, &LedgerMark::empty(), rtdb_tx::request::Request::Router(stage), None).await.unwrap();
    child.forks().retained_root(None).await.unwrap();

    let position = world.cell.erase(&mut root, &super::super::erase(3, 1)).await.unwrap().basis.position();
    assert!(child.apply_lineage_masks().await.unwrap());
    world.park(child).await;
    world.park(root).await;
    assert!(!Box::pin(world.settle(position, &[CHILD])).await, "the receipt would be wrong");
    let collector = Collector::over(&world.cell.passes, world.cell.keeper_time(DATABASE));
    let standing = collector.review_images(&world.cell.logs.observer(CHILD), DATABASE, position).await.unwrap();
    assert!(matches!(standing, ImageStanding::Owed { held: ImagesHeld::Model { database, .. }, .. } if database == CHILD), "{standing:?}");

    assert!(Box::pin(world.settle(position, &[])).await, "{}", world.held(position).await);
}

/// The masks that `database` read last.
fn masks_of(database: &WriterCore) -> Arc<rtdb_fold_core::erasure::LineageErasures> {
    Arc::clone(database.erasure_reader.reading().unwrap().erasures())
}

/// Unrun. A reader and a writer that open over a settled erase leave its rows in the ledger and show the same as before. While
/// the writer stays open, a later erase is masked in memory whatever settles.
#[tokio::test(start_paused = true)]
async fn a_database_that_opens_over_a_settled_erase_shows_the_same_without_its_rows_in_memory() {
    use super::super::{erase, put, table, visible_docs, visible_docs_at};

    let world = World::open().await;
    let mut root = world.cell.writer(DATABASE, 1).await;
    root.set_history_window(Duration::from_secs(90 * 86_400)).await.unwrap();
    world.cell.at(10 * DAY);
    root.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    root.apply_transaction(&put(2, 2, "kept")).await.unwrap();
    root.forks().retained_root(None).await.unwrap();
    let before = root.head().cut();
    let position = world.cell.erase(&mut root, &erase(3, 1)).await.unwrap().basis.position();
    world.park(root).await;

    let whole = world.cell.reader(DATABASE).await;
    assert!(masks_of(&whole).left_out(None).is_empty(), "nothing is settled yet");
    assert!(masks_of(&whole).table(&table()).is_some());
    assert_eq!([visible_docs(&whole).await, visible_docs_at(&whole, before).await], [1, 1]);
    drop(whole);

    Box::pin(world.settle_in_order(position)).await;
    let left = BTreeSet::from([(DATABASE.into_bytes(), position)]);
    let reader = world.cell.reader(DATABASE).await;
    assert_eq!(masks_of(&reader).left_out(None), left);
    assert!(masks_of(&reader).named_rows(&table(), |_| true).is_err(), "it says that it lacks the rows, and not that there are none");
    assert_eq!([visible_docs(&reader).await, visible_docs_at(&reader, before).await], [1, 1], "a read before the erase hides the row too");
    drop(reader);

    let mut writer = world.cell.writer(DATABASE, 1).await;
    assert_eq!(masks_of(&writer).left_out(None), left);
    writer.apply_transaction(&put(4, 4, "later")).await.unwrap();
    assert_eq!(visible_docs(&writer).await, 2);
    world.cell.erase(&mut writer, &erase(5, 2)).await.unwrap();
    writer.erasure_work().refresh_ledgers_now().await.unwrap();
    assert_eq!(masks_of(&writer).left_out(None), left, "the later erase is not left out");
    assert!(masks_of(&writer).table(&table()).is_some());
    assert_eq!([visible_docs(&writer).await, visible_docs_at(&writer, before).await], [1, 0]);
}

/// Unrun. A fork from a cut before the erase of a model keeps the lifecycle row that names the model, and no file has the model.
/// Once the fork opens from its own root the rows of the erase stay in the ledger, but those of the model do not. Without them
/// the lifecycle row would name a model that is lost, and every read that loads the models would fail.
#[tokio::test(start_paused = true)]
async fn a_fork_from_before_a_settled_erase_of_a_model_still_loads_its_models() {
    use super::super::{erase, model_without_units, put, routed_tables, table, visible_docs};
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_core::erasure::LedgerMark;
    use rtdb_fold_persisted::router_rows::committed_vector_routers;
    use rtdb_index::generation::router_models_table;

    let mut world = World::open().await;
    let mut root = world.cell.writer(DATABASE, 1).await;
    root.set_history_window(Duration::from_secs(90 * 86_400)).await.unwrap();
    world.cell.at(10 * DAY);
    root.apply_transaction(&put(1, 1, "erased")).await.unwrap();
    root.apply_transaction(&put(2, 2, "kept")).await.unwrap();
    let epoch = root.writes().adapter_writer().await.unwrap().epoch;
    let stage = model_without_units(&root.head(), table(), Vec::new());
    root.writes().apply_router(epoch, &LedgerMark::empty(), rtdb_tx::request::Request::Router(stage), None).await.unwrap();
    root.forks().retained_root(None).await.unwrap();
    let cut = root.head().cut().basis.position();
    let position = world.cell.erase(&mut root, &erase(3, 1)).await.unwrap().basis.position();
    world.park(root).await;
    Box::pin(world.retire_models(position)).await;
    Box::pin(world.settle_in_order(position)).await;

    let mut root = world.cell.writer(DATABASE, 1).await;
    let (mut fork, _) = forked_writer(&world.cell, &mut root, CHILD, ForkFrom::Position(cut)).await;
    world.members.push(CHILD);
    assert!(masks_of(&fork).left_out(None).is_empty(), "a birth reads every row");
    fork.apply_transaction(&put(4, 4, "its own")).await.unwrap();
    world.park(fork).await;

    let fork = world.cell.reader(CHILD).await;
    assert_eq!(routed_tables(&fork).await, [BTreeSet::new(), BTreeSet::from([table()])], "a lifecycle row names a model that no file has");
    let masks = masks_of(&fork);
    assert_eq!(masks.left_out(None), [(DATABASE.into_bytes(), position)].into());
    assert!(masks.named_rows(&table(), |_| true).is_err());
    assert!(masks.named_rows(&router_models_table(), |_| true).unwrap().is_some_and(|rows| !rows.is_empty()));
    let head = fork.head();
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap().admit(0, 0).unwrap();
    let models = committed_vector_routers(&head, &fork.buffers, head.cut(), &mut admission).await.unwrap();
    assert!(models.is_empty(), "the erased model is passed by");
    assert_eq!(visible_docs(&fork).await, 2);
}

/// The control for a stored piece that a purge did not repair. The retractions of an index section, which hold the key and
/// the indexed value of versions that ended, are written back under a key that lives, after a receipt that was right.
#[tokio::test(start_paused = true)]
async fn an_index_section_that_was_not_repaired_is_found() {
    use rtdb_index::section::{Section, Sign};
    use rtdb_unit_store::{publication::UploadTag, unit_name::UnitName};

    let mut written = Box::pin(write(Schedule { seed: 10, fork: None, archive: false, restore: false, compacted: false })).await;
    let mut entries = section_entries(&written.world.cell, &written.root).await;
    entries.retain(|entry| entry.sign == Sign::Minus);
    let section = Section::new(entries).encode();
    let held = written.needles.found_in(&section);
    assert!(["row.key", "row.value"].iter().all(|name| held.contains(*name)), "the retractions hold no erased value: {held:?}");

    let position = Box::pin(written.erase()).await;
    let (world, needles) = park_all(written).await;
    assert!(Box::pin(world.settle(position, &[])).await, "no receipt: {}", world.held(position).await);
    assert!(!Box::pin(world.found(&needles)).await.contains_key("row.value"));

    let writer = world.cell.writer(DATABASE, 1).await;
    let epoch = writer.authority().unwrap().epoch;
    let (keys, sealing) = writer.options.units.publication(UploadTag::writer(world.cell.store.clone(), DATABASE, epoch));
    let object = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/{:016x}", Uuid::from_u128(7).simple(), 1)).unwrap();
    sealing.put_unit(&UnitName::new(object.clone()).unwrap(), &rtdb_value::page_layout::FIXED, Bytes::from(section)).await.unwrap();
    keys.publish().await.unwrap();
    let found = Box::pin(world.found(&needles)).await;
    for name in ["row.key", "row.value"] {
        let places = found.get(name).unwrap_or_else(|| panic!("the search is blind for {name}"));
        assert!(places.iter().any(|place| place.contains(UNDER) && place.contains(object.as_str())), "{name}: {places:?}");
    }
}

/// The name of this unit is one that a stranger can guess. Each record that lets them test the guess stands at once: a retention hold
/// that is taken, a part that is staged and a root that a replacement in another region starts from. None is left once the
/// unit is purged.
#[tokio::test(start_paused = true)]
async fn the_records_where_the_name_of_a_unit_can_be_guessed_are_known() {
    use crate::publication::PublicationAdmission;
    use rtdb_fold_persisted::durable_roots::{ColdRoot, newest_root};
    use rtdb_dr_recovery::family_head::recovery::{family_state::FamilyEraseEffect, image::AppliedClosure};
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};

    const NAME: &[u8] = b"ann.example@mail.example";

    let world = World::open().await;
    let (mut root, epoch) = writer_with_history(&world.cell).await;
    let mut needles = Needles::default();
    needles.text("unit", NAME);
    needles.digest(STAYS[0], &KeyId::of(NAME).0);
    applied(&world, &mut root, epoch, 1, vec![put_unit(b"row", b"value", NAME)]).await;
    root.forks().retained_root(None).await.unwrap();
    assert_eq!(Box::pin(world.open_to_all(&needles)).await, BTreeSet::new(), "a row that is stored lets nobody test a guess");

    let binding = root.writes().adapter_writer().await.unwrap();
    let id = PublicationId {
        database: binding.db_log, principal: PRINCIPAL, key: rtdb_domain::retry_identity::RetryIdentity::perpetual([81; 16]).unwrap(),
    };
    let part = Part::new(vec![], vec![put_unit(b"staged", b"value", NAME)], None).unwrap();
    root.stage_publication_part(
        PublicationAdmission { writer: binding, grant: None, request: None }, &id,
        PartKey { cell: PartCell::HOME, name: b"part".to_vec() }, None, part, 8192,
    ).await.unwrap();
    let hold = adapter::Mutation::Erase(adapter::EraseUnits {
        units: [NAME.to_vec()].into(), permit: [1; 32], requested_at: None,
        hold: Some(adapter::Hold { id: b"retention-hold".to_vec(), at: adapter::HoldAt::Source, on: [(NAME.to_vec(), adapter::HeldUnit::Stands)].into(), rows: [].into() }),
    });
    let hold = GuardedWrite::adapter(PRINCIPAL, submission(&world.cell, &root, 2, vec![], vec![hold]));
    let (fence, _request, _capture) = root.prepare_family_hold(&hold).await.unwrap().unwrap();
    // No image is imported here. The root owes what an import would let it owe, and production encodes it.
    let mut owing = newest_root(world.cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    owing.owed.push(AppliedClosure {
        issuer: OTHER, position: 3,
        erase: FamilyEraseEffect { t_e: Timestamp(5), erase_by: Timestamp(50), inflight_micros: 5, units: [KeyId::of(NAME).0].into() },
    });
    let owing = ColdRoot::Root(owing).encode().unwrap();

    let mut open = Box::pin(world.open_to_all(&needles)).await;
    open.extend(needles.found_in(&owing).into_iter().map(|name| (OWING_ROOT.to_owned(), name)));
    let unknown: Vec<_> = open.iter()
        .filter(|(place, name)| name != STAYS[0] || !GUESSED.iter().any(|(_, part)| place.contains(part))).collect();
    assert!(unknown.is_empty(), "a guess can be tested in a place that the list lacks: {unknown:#?}");
    let repaired: Vec<_> = GUESSED.iter().filter(|(_, part)| !open.iter().any(|(place, _)| place.contains(part)))
        .map(|(record, _)| record).collect();
    assert!(repaired.is_empty(), "no guess can be tested in {repaired:?}: take it out of the list and out of spec/rtdb.allium");

    root.close_family_hold(&fence).await.unwrap();
    applied(&world, &mut root, epoch, 3, vec![erase_unit(NAME)]).await;
    let position = newest_erase(&root, DATABASE).await;
    world.park(root).await;
    assert!(Box::pin(world.settle(position, &[])).await, "no receipt: {}", world.held(position).await);
    assert_eq!(Box::pin(world.open_to_all(&needles)).await, BTreeSet::new());
}
