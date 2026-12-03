mod support;

use std::sync::{Arc, Mutex};

use rtdb_crypt::tokens::VerifiedClaims;
use rtdb_replication::NativeServingHandle;
use rtdb_tx::{
    ChallengeWitnesses, WitnessedInterval,
    transact::{Cell, DECISION_CLOCK_OFFER, FundingInput, LATE_DURABILITY, Op, Outcome, Receipt, Row, Transact, Window},
};
use rtdb_types::{EntityId, Result, StructFields, Timestamp, Value, rtdb_v1::Basis};
use support::{Harness, docs};
use tokio_util::sync::CancellationToken;

/// Answers each witness with the next interval the test signed, repeating the last.
#[derive(Default)]
struct Witnesses(Mutex<Vec<(i64, i64)>>);
impl Witnesses {
    fn sign(&self, intervals: &[(i64, i64)]) { *self.0.lock().unwrap() = intervals.to_vec(); }
}
#[async_trait::async_trait]
impl ChallengeWitnesses for Witnesses {
    async fn time_witness(&self, challenge: [u8; 32]) -> Result<WitnessedInterval> {
        let mut intervals = self.0.lock().unwrap();
        let (lower, upper) = if intervals.len() > 1 { intervals.remove(0) } else { intervals[0] };
        Ok(WitnessedInterval { challenge, lower: Timestamp(lower), upper: Timestamp(upper) })
    }
}

fn put(key: u8, id: i64) -> Transact {
    Transact {
        custody_request_digest: None, request_memory: None, key: vec![key; 16], require: vec![], window: Window::default(),
        guards: vec![], otherwise: vec![], requires: vec![],
        ops: vec![Op::Put {
            table: docs(),
            rows: vec![Row {
                id: EntityId::Integer(id), valid: None, custody_group: None, protected_columns: Vec::new(), custody_payload: None,
                cells: StructFields::from([("text".into(), Cell::Value(Value::Utf8("funded".into())))]),
            }],
            if_absent: false,
        }],
    }
}

fn funded(key: u8) -> Transact {
    let mut request = put(key, i64::from(key));
    request.require.push(DECISION_CLOCK_OFFER.into());
    request
}

const OWNER: [u8; 32] = [3; 32];
const BOOKING: [u8; 16] = [7; 16];

/// Books `funded(2)` at signed time 1s and moves the clocks into its offer; returns the consumption and the offer's
/// in-offer interval and cutoff.
async fn booked(harness: &Harness, time_witnesses: &Witnesses, serving: &NativeServingHandle) -> (FundingInput, (i64, i64), i64) {
    let cancellation = CancellationToken::new();
    let predecessor: Basis = serving.transact(put(1, 1), VerifiedClaims::default(), None, &cancellation).await.unwrap().basis;
    harness.at(1_000_000);
    time_witnesses.sign(&[(1_000_000, 1_000_010)]);
    let book = FundingInput::Book { owner: OWNER, predecessor, issued: None, booking: BOOKING };
    let booking = serving.transact_funded(funded(2), VerifiedClaims::default(), None, book, &cancellation).await.unwrap();
    assert!(matches!(booking.outcome, Outcome::Then), "{booking:?}");
    let offer = booking.decision_clock.expect("the booking issues an offer");
    let in_offer = offer.reading().0 + 100_000;
    harness.at(in_offer);
    (FundingInput::Consume { owner: OWNER, booking: BOOKING, observed: None, certificate: None }, (in_offer, in_offer + 10), offer.before().0)
}

async fn consume(serving: &NativeServingHandle, consumption: FundingInput) -> Receipt {
    serving.transact_funded(funded(2), VerifiedClaims::default(), None, consumption, &CancellationToken::new()).await.unwrap()
}

#[tokio::test]
async fn a_default_mode_consumption_durable_within_the_cutoff_settles() {
    let time_witnesses = Arc::new(Witnesses::default());
    let harness = Harness::new().funded(time_witnesses.clone());
    let running = harness.start_with(true).await;
    let serving = running.serving.as_ref().unwrap();
    assert!(serving.supports_funded_transact());
    let (consumption, in_offer, _) = booked(&harness, &time_witnesses, serving).await;

    time_witnesses.sign(&[in_offer]);
    let receipt = consume(serving, consumption).await;
    assert!(matches!(receipt.outcome, Outcome::Then), "{receipt:?}");
    let status = serving.tx_status(vec![2; 16], None, &CancellationToken::new()).await.unwrap();
    assert_eq!(status.basis, receipt.basis, "the receipt publishes at the terminal");
    running.stop().await;
}

#[tokio::test]
async fn a_default_mode_consumption_durable_too_late_is_refused_and_not_spent() {
    let time_witnesses = Arc::new(Witnesses::default());
    let harness = Harness::new().funded(time_witnesses.clone());
    let running = harness.start_with(true).await;
    let serving = running.serving.as_ref().unwrap();
    let (consumption, in_offer, cutoff) = booked(&harness, &time_witnesses, serving).await;

    // Observed and authorized in the offer; the witness drawn after the original is read back reaches the cutoff.
    time_witnesses.sign(&[in_offer, in_offer, (in_offer.0, cutoff)]);
    let receipt = consume(serving, consumption).await;
    let Outcome::Refused { error } = &receipt.outcome else { panic!("{receipt:?}") };
    assert_eq!(error.code, LATE_DURABILITY);

    time_witnesses.sign(&[in_offer]);
    let again = consume(serving, consumption).await;
    assert_eq!(again.basis, receipt.basis, "the refused consumption replays its refusal rather than spending the offer");
    running.stop().await;
}
