use std::{collections::BTreeMap, future::Future, io, pin::pin, sync::Mutex, task::{Context, Poll, Waker}};

use rtdb_history::archive::Relation;
use rtdb_value::{coord::Cut, timestamp::Timestamp};

use super::*;

const DATABASE: [u8; 16] = [7; 16];

fn wait<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("nothing here waits"),
    }
}

fn cursor(position: u64, digest: u8, units: impl IntoIterator<Item = Digest>) -> ReplicationCursor {
    ReplicationCursor(SourceTip {
        writer: [1; 32], database: DATABASE, incarnation: Some([2; 16]), ancestry: [3; 32], dependencies: units.into_iter().collect(),
        relations: vec![Relation { table: "app.notes".into(), place: vec![5] }], position, timestamp_us: 90, digest: [digest; 32],
    })
}

/// A source at version 16 that knows which units are erased.
struct Source {
    erased: BTreeSet<Digest>,
    refuses: Option<ArchiveError>,
}

impl Source {
    fn handle(erased: impl IntoIterator<Item = Digest>) -> ArchiveHandle {
        ArchiveHandle::new(Arc::new(Self { erased: erased.into_iter().collect(), refuses: None }))
    }

    fn closed(&self, units: &BTreeSet<Digest>) -> BTreeSet<Digest> { units.intersection(&self.erased).copied().collect() }
}

#[async_trait]
impl ArchiveSource for Source {
    async fn capture(&self, request: ArchiveRequest, deliver: Delivery<'_>) -> Result<(), ArchiveError> {
        if let Some(error) = self.refuses { return Err(error); }
        let observation = match provider::request(&request) {
            Request::Reconcile { prior } => Observation::Reconciled { position: 16, closed: self.closed(&prior.dependencies) },
            _ => return Err(ArchiveError::InvalidHistory),
        };
        let head = TimedCut { basis: Cut::new(DATABASE, 16), system_time: Timestamp(100) };
        deliver(provider::admit(&request, Captured { head, observation }, [6; 32])?);
        Ok(())
    }
}

#[derive(Default)]
struct Sink {
    objects: Mutex<BTreeMap<Digest, Vec<u8>>>,
    broken: bool,
}

impl ArchiveSink for Sink {
    fn get(&self, object: Digest) -> Result<Vec<u8>, ArchiveError> {
        self.objects.lock().unwrap().get(&object).cloned().ok_or(ArchiveError::Unavailable)
    }

    fn put(&self, object: Digest, bytes: &[u8]) -> Result<(), ArchiveError> {
        if self.broken { return Err(ArchiveError::Unavailable); }
        self.objects.lock().unwrap().insert(object, bytes.to_vec());
        Ok(())
    }
}

fn put(key: u8, subject: u8, value: &[u8]) -> ArchiveEdit {
    ArchiveEdit::Put(SealedRow { key: [key; 32], subject: [subject; 32], label: vec![], value: value.to_vec() })
}

fn commit(version: u64, edits: Vec<ArchiveEdit>) -> ArchiveCommit { ArchiveCommit { version: Version(version), timestamp_us: version * 10, edits } }

fn values(restored: Restored) -> Vec<Vec<u8>> { restored.rows.into_iter().map(|row| row.value).collect() }

#[test]
fn an_archive_restores_each_version_without_what_is_erased_now() {
    let sink = Sink::default();
    let first = ArchiveCatalog::begin(Version(4), 40, vec![put(1, 1, b"a"), put(2, 2, b"b")]).unwrap().store(&sink).unwrap();
    let next = first.append(vec![commit(5, vec![put(1, 1, b"c")]), commit(6, vec![ArchiveEdit::Delete([1; 32])])]).unwrap();
    let pin = next.cut();
    let catalog = next.store(&sink).unwrap();
    let at = |version| values(catalog.restore(&sink, RestoreAt::Version(Version(version)), None, |_| false).unwrap());
    assert_eq!(at(4), [b"a".to_vec(), b"b".to_vec()]);
    assert_eq!(at(5), [b"c".to_vec(), b"b".to_vec()]);
    assert_eq!(at(6), [b"b".to_vec()]);
    assert_eq!(catalog.restore(&sink, RestoreAt::Version(Version(7)), None, |_| false).err(), Some(ArchiveError::OutsideArchive));
    let erased = |subject| subject == [2; 32];
    assert!(values(catalog.restore(&sink, RestoreAt::Version(Version(6)), Some(pin), erased).unwrap()).is_empty());

    let mut compact = catalog.checkpoint(&sink, erased).unwrap().store(&sink).unwrap();
    compact.retire_before(compact.tip().unwrap(), &[]).unwrap();
    assert_eq!(compact.objects().count(), 1);
    assert!(values(compact.restore(&sink, RestoreAt::Version(Version(6)), None, |_| false).unwrap()).is_empty());
}

#[test]
fn a_catalog_names_no_object_that_was_not_stored() {
    let sink = Sink::default();
    let catalog = ArchiveCatalog::begin(Version(4), 40, vec![]).unwrap().store(&sink).unwrap();
    let proposal = catalog.append(vec![commit(5, vec![])]).unwrap();
    assert_eq!(proposal.store(&Sink { broken: true, ..Sink::default() }).err(), Some(ArchiveError::Unavailable));
    assert_eq!(catalog.tip().unwrap().version(), Version(4));
    assert!(catalog.append(vec![commit(6, vec![])]).is_err());
}

#[derive(Default)]
struct Journal {
    image: Vec<u8>,
    generation: u64,
}

impl ArchiveJournal for Journal {
    fn incarnation(&self) -> [u8; 16] { [9; 16] }
    fn image(&self) -> io::Result<&[u8]> { Ok(&self.image) }
    fn generation(&self) -> u64 { self.generation }
    fn check(&self, _: usize) -> Result<(), JournalError> { Ok(()) }
    fn replace(&mut self, image: &[u8]) -> Result<CheckpointReceipt, JournalError> {
        self.image = image.to_vec();
        self.generation += 1;
        Ok(CheckpointReceipt { installation: [8; 16], incarnation: [9; 16], position: self.generation, digest: [0; 32] })
    }
}

#[test]
fn an_image_is_published_over_its_predecessor_and_only_while_its_units_live() {
    let (first, second) = (cursor(10, 1, [[5; 32]]), cursor(12, 2, [[5; 32], [6; 32]]));
    let mut journal = Journal::default();
    let live = Source::handle([]);
    assert!(matches!(wait(live.publish(&mut journal, None, &first, b"one")), Ok(Publication::Stored(_))));
    assert!(wait(live.publish(&mut journal, None, &second, b"two")).is_err());
    let erasing = Source::handle([[6; 32]]);
    let refused = wait(erasing.publish(&mut journal, Some(&first), &second, b"two")).unwrap();
    assert!(matches!(refused, Publication::Erased(units) if units == [[6; 32]].into()));
    let JournalState::Active { cursor, image } = inspect_journal(&mut journal).unwrap() else { panic!("an active copy") };
    assert_eq!((cursor, image.as_slice()), (first, b"one".as_slice()));
}

#[test]
fn an_erasure_ends_a_copy_that_nobody_advances() {
    let first = cursor(10, 1, [[5; 32]]);
    let mut journal = Journal::default();
    wait(Source::handle([]).publish(&mut journal, None, &first, b"private")).unwrap();
    assert_eq!(wait(Source::handle([[4; 32]]).reconcile(&mut journal)).unwrap(), None);
    let erasing = Source::handle([[5; 32]]);
    let retired = wait(erasing.reconcile(&mut journal)).unwrap().unwrap();
    assert_eq!((retired.predecessor, retired.at), (first.commitment(), Version(16)));
    assert!(!journal.image.windows(7).any(|bytes| bytes == b"private"));
    assert_eq!(wait(erasing.reconcile(&mut journal)).unwrap(), Some(retired));
    assert_eq!(wait(erasing.retire(&mut journal, &first)).unwrap(), retired);
}

#[test]
fn a_source_without_an_answer_changes_nothing() {
    let silent = ArchiveHandle::new(Arc::new(Source { erased: BTreeSet::new(), refuses: Some(ArchiveError::Unavailable) }));
    let mut journal = Journal::default();
    let refused = wait(silent.publish(&mut journal, None, &cursor(10, 1, []), b"one"));
    assert!(matches!(refused, Err(JournalError::Source(ArchiveError::Unavailable))));
    assert_eq!(journal.generation, 0);
}

#[test]
fn a_sweep_visits_every_unit_of_a_large_copy_once() {
    let units: BTreeSet<Digest> = (0..300_u64).map(|unit| observation::unit_id(&unit.to_be_bytes())).collect();
    let copy = cursor(10, 1, units.clone());
    let first = copy.page(None);
    assert_eq!((first.dependencies.len(), first.ordinal, first.terminal), (observation::CLOSURE_PAGE_UNITS, 0, false));
    let window = closure::Window::observed(None, &first, [1; 32], BTreeSet::new()).unwrap();
    let closure::End::Next(next) = window.end else { panic!("a second page") };
    let second = copy.page(Some(&SweepCursor(next)));
    assert_eq!((second.ordinal, second.terminal), (1, true));
    assert_eq!(first.dependencies.union(&second.dependencies).copied().collect::<BTreeSet<_>>(), units);
}

#[test]
fn a_copy_is_listed_until_its_receipt_is_given_back() {
    let source = cursor(10, 1, []).source().unwrap();
    let mut custody = ArchiveCustody::new(source);
    let empty = CopyRevision::new(CopyBirth([1; 32]), 0, [0; 32]);
    assert!(custody.enroll(empty, [2; 32], b"route".to_vec(), None).unwrap());
    let operation = custody.stage(empty, [3; 32], vec![[4; 32]]).unwrap();
    custody.prepare(empty, [3; 32], operation).unwrap();
    let first = CopyRevision::new(CopyBirth([1; 32]), 1, [3; 32]);
    custody.published(first, operation).unwrap();
    assert!(custody.cancel(first).is_err());

    let mut custody = ArchiveCustody::open(&custody.image().unwrap()).unwrap().unwrap();
    assert!(custody.belongs_to(source));
    custody.observe(Version(16), [7; 32]);
    let due = custody.due(Version(16), [7; 32]).unwrap();
    assert_eq!((due.id, due.route.as_slice()), (first.id(), b"route".as_slice()));
    custody.visited(first, VisitOutcome::Retired { receipt: [6; 32] }, Version(16)).unwrap();
    assert!(custody.release(first.id(), [5; 32]).is_err());
    custody.release(first.id(), [6; 32]).unwrap();
    assert!(custody.is_empty());
}
