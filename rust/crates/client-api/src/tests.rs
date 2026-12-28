use std::{collections::VecDeque, future::Future, pin::pin, sync::Mutex, task::{Context, Poll, Waker}};

use rtdb_typed_model::submit::{Refusal, Evidence, Head, HistoryWindow, WindowSide};
use rtdb_storage_encoding::coord::LogCut;
use rtdb_value::error::{NotFoundKind, OutcomeEffect, UnavailableKind};

use super::*;

pub(crate) const ID: DatabaseId = DatabaseId([7; 16]);

/// Gives the answers it was made with, in order, and keeps what was asked.
struct Scripted {
    answers: Mutex<VecDeque<Result<Decision, SubmitError>>>,
    asked: Mutex<Vec<Submit>>,
}

impl Scripted {
    fn new(answers: impl IntoIterator<Item = Result<Decision, SubmitError>>) -> Self {
        Self { answers: Mutex::new(answers.into_iter().collect()), asked: Mutex::default() }
    }

    fn asked(self) -> Vec<Submit> {
        assert!(self.answers.into_inner().unwrap().is_empty());
        self.asked.into_inner().unwrap()
    }
}

#[async_trait]
impl Database for Scripted {
    fn id(&self) -> DatabaseId { ID }
    async fn submit(&self, request: &Submit) -> Result<Decision, SubmitError> {
        self.asked.lock().unwrap().push(request.clone());
        let next = self.answers.lock().unwrap().pop_front();
        match next {
            Some(answer) => answer,
            None => std::future::pending().await,
        }
    }
    async fn read(&self, _: &ReadRequest) -> Result<ReadPage, Anomaly> { unimplemented!() }
    async fn query_join(&self, _: &JoinRequest) -> Result<JoinedPage, Anomaly> { unimplemented!() }
    async fn changes(&self, _: &Follow) -> Result<Feed, Anomaly> { unimplemented!() }
    fn history_pins(self: std::sync::Arc<Self>) -> Result<std::sync::Arc<dyn crate::PinStore>, Anomaly> { panic!("not asked") }
    async fn retained_floor(&self) -> Result<Version, Anomaly> { unimplemented!() }
    async fn raise_floor(&self, _: Version) -> Result<RaisedFloor<Cut>, Anomaly> { unimplemented!() }
    async fn witnessed_time(&self) -> Result<Timestamp, Anomaly> { unimplemented!() }
    async fn apply_schema(&self, _: &Schema) -> Result<SchemaStatus, SchemaError> { unimplemented!() }
}

pub(crate) fn wait<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("nothing here waits"),
    }
}

fn units() -> EraseUnits {
    EraseUnits { units: [b"subject".to_vec()].into(), permit: [1; 32], requested_at: None }
}

fn request() -> Submit {
    Submit {
        database_id: LogId::of(ID).bytes(), retry_key: RetryIdentity::perpetual([3; 16]).unwrap(), guards: Vec::new(),
        ops: vec![Mutation::Erase(units())], within: None, fence_lineage: None, blinding: None,
    }
}

pub(crate) fn applied() -> Evidence {
    Evidence::Applied {
        head: Head { cut: LogCut { log: LogId::of(ID), through: Version(4) }, time: Some(Timestamp(9)) },
        batch_digest: [2; 32], adds: vec![], erasures: vec![],
        fences: vec![],
    }
}

fn late() -> Refusal { Refusal::OutsideWindow(WindowSide::Late) }
fn refused(refusal: Refusal, recorded: bool) -> Result<Decision, SubmitError> { Ok(Decision::Refused { refusal: refusal.into(), recorded, receipt: None }) }
fn expired() -> Anomaly { Anomaly::from_code(Kind::NotFound(NotFoundKind::KeyExpired).code(), "expired") }
pub(crate) fn lost() -> Anomaly { Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "lost") }

#[test]
fn a_recorded_late_window_excludes_the_request_with_one_call() {
    let database = Scripted::new([refused(late(), true)]);
    assert_eq!(wait(database.settle(&request())), Ok(Settlement::Excluded));
    let asked = database.asked();
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].within, Some(HistoryWindow::Before(Timestamp(0))));
    assert_eq!((&asked[0].retry_key, &asked[0].ops), (&request().retry_key, &request().ops));
}

#[test]
fn an_original_that_was_first_gives_its_decision_back() {
    let decision = Decision::of(Ok(applied())).unwrap();
    let database = Scripted::new([refused(Refusal::KeyConflict, false), Ok(decision.clone())]);
    assert_eq!(wait(database.settle(&request())), Ok(Settlement::Decided(decision)));
    assert_eq!(database.asked()[1], request());
}

#[test]
fn a_key_that_an_earlier_settlement_closed_stays_excluded() {
    let database = Scripted::new([refused(Refusal::KeyConflict, false), refused(Refusal::KeyConflict, false)]);
    assert_eq!(wait(database.settle(&request())), Ok(Settlement::Excluded));
}

#[test]
fn an_answer_that_records_nothing_leaves_the_key_open() {
    for answer in [
        refused(late(), false), refused(Refusal::LeadsTooFar, false), Err(SubmitError::NotApplied(lost())), Err(SubmitError::Unknown(lost())),
    ] {
        let error = wait(Scripted::new([answer]).settle(&request())).unwrap_err();
        assert_eq!(error.effect(), OutcomeEffect::MayHaveApplied);
    }
    let after = Scripted::new([refused(Refusal::KeyConflict, false), refused(Refusal::LeadsTooFar, false)]);
    assert_eq!(wait(after.settle(&request())).unwrap_err().effect(), OutcomeEffect::MayHaveApplied);
}

#[test]
fn a_forgotten_key_is_final_at_either_step() {
    let forgotten = || Err(SubmitError::Forgotten(expired()));
    for answers in [vec![forgotten()], vec![refused(Refusal::KeyConflict, false), forgotten()]] {
        assert_eq!(wait(Scripted::new(answers).settle(&request())), Ok(Settlement::Forgotten(expired())));
    }
}

#[test]
fn a_scope_is_retired_by_one_erase_under_the_callers_key() {
    let database = Scripted::new([Decision::of(Ok(applied()))]);
    assert!(matches!(wait(database.retire_scope(request().retry_key, units())), Ok(Decision::Applied(_))));
    assert_eq!(database.asked(), [request()]);
}

#[test]
fn a_refusal_that_judges_nothing_is_no_decision() {
    assert!(matches!(Decision::of(Err(Refusal::EvidenceUnavailable)), Err(SubmitError::NotApplied(_))));
    assert!(matches!(Decision::of(Err(Refusal::KeyExpired)), Err(SubmitError::Forgotten(_))));
    assert!(matches!(Decision::of(Err(Refusal::RetryUnverifiable { position: Version(3) })), Err(SubmitError::Forgotten(_))));
}

#[test]
fn only_a_recorded_refusal_or_a_conflict_speaks_for_an_earlier_send() {
    assert!(Decision::of(Ok(Evidence::Refused(late()))).unwrap().settles_the_key());
    assert!(Decision::of(Err(Refusal::KeyConflict)).unwrap().settles_the_key());
    assert!(!Decision::of(Err(Refusal::LeadsTooFar)).unwrap().settles_the_key());
}

#[test]
fn only_a_decision_with_a_record_takes_a_receipt() {
    let cut = Cut { basis: rtdb_storage_encoding::coord::Cut::new(ID.0, 4), timestamp: Timestamp(9) };
    let receipt = CommitReceipt::new(cut, [5; 32], CommitEvidence::SignedOnly, crate::CommitProof::from_bytes(vec![1]));
    assert!(!receipt.is_committed());
    for (outcome, taken) in [
        (Ok(applied()), Some(&receipt)), (Ok(Evidence::Refused(late())), Some(&receipt)), (Err(Refusal::LeadsTooFar), None),
    ] {
        let decision = Decision::of(outcome).unwrap();
        assert_eq!(decision.receipt(), None);
        assert_eq!(decision.verified_by(receipt.clone()).receipt(), taken);
    }
}

#[test]
fn a_submission_for_another_database_is_refused_before_it_is_sent() {
    assert_eq!(require_log(ID, &request()), Ok(()));
    assert!(matches!(require_log(DatabaseId([8; 16]), &request()), Err(SubmitError::NotApplied(_))));
}

#[test]
fn retry_key_recovers_once_with_the_frozen_request() {
    let decision = Decision::of(Ok(applied())).unwrap();
    let database = Scripted::new([Err(SubmitError::Unknown(lost())), refused(Refusal::KeyConflict, false), Ok(decision.clone())]);
    let mut key = RetryKey::new(request());
    for _ in 0..2 {
        assert_eq!(wait(database.submit_settled(&mut key)), Ok(Settlement::Decided(decision.clone())));
    }
    assert_eq!(database.asked(), [request(), closing_request(&request()), request()]);
}

#[test]
fn retry_key_bounds_immediate_retries_and_never_repeats_a_definite_refusal() {
    let error = SubmitError::NotApplied(Anomaly::moved("pool", 3));
    let database = Scripted::new((0..4).map(|_| Err(error.clone())));
    assert_eq!(wait(database.submit_settled(&mut RetryKey::new(request()))), Err(error));
    assert_eq!(database.asked(), vec![request(); 4]);

    let refusal = Decision::of(Err(Refusal::LeadsTooFar)).unwrap();
    let database = Scripted::new([Ok(refusal.clone())]);
    assert_eq!(wait(database.submit_settled(&mut RetryKey::new(request()))), Ok(Settlement::Decided(refusal)));
    assert_eq!(database.asked(), [request()]);
}

#[test]
fn retry_key_respects_even_a_submillisecond_delay_and_caches_the_refusal() {
    let moved = Anomaly::moved("pool", 3);
    let zero = SubmitError::NotApplied(moved.clone().with_retry_after(std::time::Duration::ZERO));
    let delayed = SubmitError::NotApplied(moved.with_retry_after(std::time::Duration::from_nanos(1)));
    let database = Scripted::new([Err(zero), Err(delayed.clone())]);
    let mut key = RetryKey::new(request());
    for _ in 0..2 {
        assert_eq!(wait(database.submit_settled(&mut key)), Err(delayed.clone()));
    }
    assert_eq!(database.asked(), [request(), request()]);
}

#[test]
fn retry_key_has_a_separate_budget_for_immediate_settlement_failures() {
    let moved = || Err(SubmitError::NotApplied(Anomaly::moved("pool", 3)));
    let database = Scripted::new([
        moved(), moved(), moved(), Err(SubmitError::Unknown(lost())),
        moved(), moved(), moved(), refused(late(), true),
    ]);
    let mut key = RetryKey::new(request());
    assert_eq!(wait(database.submit_settled(&mut key)), Ok(Settlement::Excluded));
    let mut asked = vec![request(); 4];
    asked.extend(vec![closing_request(&request()); 4]);
    assert_eq!(database.asked(), asked);
}

#[test]
fn retry_key_retries_only_settlement_while_the_original_is_in_doubt() {
    let database = Scripted::new([Err(SubmitError::Unknown(lost())), refused(late(), false), refused(late(), true)]);
    let mut key = RetryKey::new(request());
    assert!(matches!(wait(database.submit_settled(&mut key)), Err(SubmitError::Unknown(_))));
    assert_eq!(wait(database.submit_settled(&mut key)), Ok(Settlement::Excluded));
    assert_eq!(database.asked(), [request(), closing_request(&request()), closing_request(&request())]);
}

#[derive(Default)]
struct Pins(Mutex<Vec<u64>>);

#[async_trait]
impl PinStore for Pins {
    fn database(&self) -> DatabaseId { ID }
    fn fresh_id(&self) -> Result<u64, Anomaly> { Ok(3) }
    async fn place(&self, pin: Pin) -> Result<Cut, Anomaly> {
        match pin.id {
            1 => std::future::pending().await,
            2 => Err(lost()),
            _ => Ok(Cut { basis: rtdb_storage_encoding::coord::Cut::new(ID.0, 4), timestamp: Timestamp(9) }),
        }
    }
    async fn release(&self, id: u64) -> Result<(), Anomaly> { self.0.lock().unwrap().push(id); Ok(()) }
    fn release_on_drop(self: std::sync::Arc<Self>, id: u64) { wait(self.release(id)).unwrap(); }
}

fn hold(id: u64) -> Pin { Pin { id, after: Version(2), until: Timestamp(40), class: PinClass::Read } }

#[test]
fn pin_cleanup_is_armed_before_the_placement_wait_and_releases_once() {
    let store = std::sync::Arc::new(Pins::default());
    {
        let mut placement = pin!(PinLease::acquire(store.clone(), hold(1)));
        assert!(placement.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
    }
    assert!(wait(PinLease::acquire(store.clone(), hold(2))).is_err());
    wait(wait(PinLease::acquire(store.clone(), hold(3))).unwrap().release()).unwrap();
    drop(wait(PinLease::acquire(store.clone(), hold(4))).unwrap());
    assert_eq!(*store.0.lock().unwrap(), [1, 2, 3, 4]);
}

#[test]
fn renewal_only_changes_the_pin_for_a_strict_extension() {
    let store = std::sync::Arc::new(Pins::default());
    let mut lease = wait(PinLease::acquire(store.clone(), hold(3))).unwrap();
    for until in [Timestamp(39), Timestamp(40)] {
        assert!(wait(lease.renew(until)).is_err());
        assert_eq!(lease.pin(), hold(3));
    }
    wait(lease.renew(Timestamp(41))).unwrap();
    assert_eq!(lease.pin(), Pin { until: Timestamp(41), ..hold(3) });
    drop(lease);
    assert_eq!(*store.0.lock().unwrap(), [3]);
}

#[test]
fn the_append_outcome_selects_which_pin_to_release() {
    for (answer, released) in [
        (Decision::of(Ok(applied())), vec![4]),
        (refused(late(), true), vec![3]),
        (Err(SubmitError::Forgotten(expired())), vec![]),
    ] {
        let store = std::sync::Arc::new(Pins::default());
        let mut key = RetryKey::new(request());
        key.carry(wait(PinLease::acquire(store.clone(), hold(3))).unwrap()).unwrap();
        key.carry(PinLease::recorded(store.clone(), hold(4))).unwrap();
        wait(Scripted::new([answer]).submit_settled(&mut key)).unwrap();
        drop(key);
        assert_eq!(*store.0.lock().unwrap(), released);
    }
}

#[test]
fn retry_key_resumes_a_cancelled_submission_by_settlement_only() {
    let store = std::sync::Arc::new(Pins::default());
    let mut key = RetryKey::new(request());
    key.carry(wait(PinLease::acquire(store.clone(), hold(3))).unwrap()).unwrap();
    let database = Scripted::new([]);
    {
        let mut call = pin!(database.submit_settled(&mut key));
        assert!(call.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
    }
    assert!(store.0.lock().unwrap().is_empty());
    database.answers.lock().unwrap().push_back(refused(late(), true));
    assert_eq!(wait(database.submit_settled(&mut key)), Ok(Settlement::Excluded));
    assert_eq!(*store.0.lock().unwrap(), [3]);
    assert_eq!(database.asked(), [request(), closing_request(&request())]);
}

#[test]
fn a_change_page_advances_only_its_cursor_with_ordered_nonempty_groups() {
    let table = model::TableName::new("app", "notes").unwrap();
    let selection = interest::Selection {
        table: table.clone(), partition_in: Default::default(), partition_prefixes: Default::default(),
        filter: None, projection: interest::ChangeProjection::Ids,
    };
    let follow = Follow { selection, after: Version(2), limit_commits: 0 };
    let through = Cut { basis: rtdb_storage_encoding::coord::Cut::new(ID.0, 7), timestamp: Timestamp(9) };
    let mut page = ChangePage { after: follow.after, through, commits: vec![] };
    assert!(page.follows(ID, &follow));
    assert!(!page.follows(DatabaseId([8; 16]), &follow));
    assert!(!page.follows(ID, &Follow { after: Version(1), ..follow.clone() }));
    page.through.basis.version = follow.after;
    assert!(!page.follows(ID, &follow));
    page.through = through;

    let group = |at| changes::ChangeGroup { at: Version(at), events: vec![ChangeEvent::Unnamed { table: table.clone() }] };
    page.commits = vec![group(4), group(7)];
    assert!(page.follows(ID, &follow));
    for (first, last) in [(2, 7), (4, 4), (5, 4), (4, 8)] {
        page.commits = vec![group(first), group(last)];
        assert!(!page.follows(ID, &follow));
    }
    page.commits = vec![group(4), changes::ChangeGroup { at: Version(7), events: vec![] }];
    assert!(!page.follows(ID, &follow));
}
