use std::{collections::VecDeque, future::Future, pin::pin, sync::Mutex, task::{Context, Poll, Waker}};

use rtdb_typed::submit::{Branch, Evidence, Head, HistoryWindow, SubmitSite, WindowSide};
use rtdb_value::{coord::LogCut, error::{NotFoundKind, OutcomeEffect, UnavailableKind}};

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
        self.answers.lock().unwrap().pop_front().unwrap()
    }
    async fn read(&self, _: &ReadRequest) -> Result<ReadPage, Anomaly> { unimplemented!() }
    async fn query_join(&self, _: &JoinRequest) -> Result<JoinedPage, Anomaly> { unimplemented!() }
    async fn changes(&self, _: &Follow) -> Result<Feed, Anomaly> { unimplemented!() }
    async fn pin(&self, _: Pin) -> Result<TimedCut, Anomaly> { unimplemented!() }
    async fn unpin(&self, _: u64) -> Result<(), Anomaly> { unimplemented!() }
    async fn retained_floor(&self) -> Result<Version, Anomaly> { unimplemented!() }
    async fn raise_floor(&self, _: Version) -> Result<RaisedFloor<TimedCut>, Anomaly> { unimplemented!() }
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
    EraseUnits { units: [b"subject".to_vec()].into(), permit: [1; 32], hold: None, requested_at: None }
}

fn request() -> Submit {
    Submit {
        database_id: LogId::of(ID).bytes(), retry_key: RetryIdentity::perpetual([3; 16]).unwrap(), guards: Vec::new(),
        ops: vec![Mutation::Erase(units())], alternative: None, within: None, fence_lineage: None, blinding: None,
    }
}

pub(crate) fn applied() -> Evidence {
    Evidence::Applied {
        head: Head { cut: LogCut { log: LogId::of(ID), through: Version(4) }, time: Some(Timestamp(9)) }, branch: Branch::Primary,
        batch_digest: [2; 32], adds: vec![], condition_adds: vec![], row_deadlines: vec![], cancelled: vec![], erasures: vec![],
        fit_denials: vec![], fences: vec![],
    }
}

fn late() -> Refusal { Refusal::OutsideWindow(WindowSide::Late) }
fn refused(refusal: Refusal, recorded: bool) -> Result<Decision, SubmitError> { Ok(Decision::Refused { refusal, recorded, receipt: None }) }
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
    assert!(matches!(Decision::of(Ok(Evidence::Unrecorded(Refusal::BindingParked.at(SubmitSite::Primary)))), Err(SubmitError::NotApplied(_))));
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
    let cut = TimedCut { basis: rtdb_value::coord::Cut::new(ID.0, 4), system_time: Timestamp(9) };
    let receipt = CommitReceipt::new(cut, [5; 32], CommitEvidence::SignedOnly);
    assert!(!receipt.is_committed());
    for (outcome, taken) in [
        (Ok(applied()), Some(&receipt)), (Ok(Evidence::Refused(late())), Some(&receipt)), (Err(Refusal::LeadsTooFar), None),
    ] {
        let decision = Decision::of(outcome).unwrap();
        assert_eq!(decision.receipt(), None);
        assert_eq!(decision.verified_by(receipt).receipt(), taken);
    }
}

#[test]
fn a_submission_for_another_database_is_refused_before_it_is_sent() {
    assert_eq!(require_log(ID, &request()), Ok(()));
    assert!(matches!(require_log(DatabaseId([8; 16]), &request()), Err(SubmitError::NotApplied(_))));
}
