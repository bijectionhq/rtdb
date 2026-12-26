//! Pool-side peer calls to the control lifecycle desk.

use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_cell_membership::{
    dispatch::DispatchBudget,
    membership::{ControlQuery, ControlRank, Membership},
};
use rtdb_cell_records::{
    records::{ControlRecords, LifecycleOutcome, ReceiptBirth},
    standing::ReceiptKey,
    timing::{ForkTimeWitness, ValidatedClockBounds},
};
use logkeeper_contract::effects::WallClock;
use rtdb_effects::HeldSince;
use rtdb_store::register::{Cell, Db};
use rtdb_value::{error::{Anomaly, Result}, ordered_hex::hex_bytes, retry_identity::{BoundedIdentity, RetryIdentity}};

use crate::lifecycle::{desk::OrderRefused, dispatch_unavailable, key_holder::KeyCaller, placed_caller::CallerProof, placement::{BirthPlacement, InstallationCreate, PlacedAttach, PlacedCreate}};
use crate::peer::{self, Answer, CANDIDATES, Dialer, heard_step::{Doubt, Heard, Reply}};

#[path = "control_client_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod control_client_step;

use control_client_step::RotationAsk;

/// Why Control did not serve a request.
#[derive(Debug)]
pub enum Unserved {
    /// A control replica refused it, or this node did before it asked.
    Refused(Anomaly),
    /// No control replica answered.
    Unanswered(Anomaly),
}

impl Unserved {
    fn with_prior_use_unknown(self) -> Self {
        match self {
            Self::Refused(error) => Self::Refused(error.with_prior_use_unknown()),
            Self::Unanswered(error) => Self::Unanswered(error.with_prior_use_unknown()),
        }
    }
}

impl From<Anomaly> for Unserved {
    fn from(error: Anomaly) -> Self { Self::Refused(error) }
}

impl From<Unserved> for Anomaly {
    fn from(unserved: Unserved) -> Self {
        match unserved { Unserved::Refused(error) | Unserved::Unanswered(error) => error }
    }
}

/// The latest bound in microseconds through which Control said that every expired key birth is gone, and when this node heard it
/// or started. The elapsed time tells how old that word is, because the node's wall clock may be ahead of the keepers'.
struct BirthsSwept {
    through: Option<i64>,
    heard: HeldSince,
}

/// A pool's passive forwarding port to the control lifecycle desk.
pub struct ControlLifecycleClient {
    records: ControlRecords,
    dialer: Dialer,
    wall: Arc<dyn WallClock>,
    reported_floor: Mutex<Option<(i64, ValidatedClockBounds)>>,
    births_swept: Mutex<BirthsSwept>,
}

impl ControlLifecycleClient {
    pub fn new(records: ControlRecords, dialer: Dialer, wall: Arc<dyn WallClock>) -> Self {
        let births_swept = Mutex::new(BirthsSwept { through: None, heard: HeldSince::now(dialer.monotonic().as_ref()) });
        Self { records, dialer, wall, reported_floor: Mutex::new(None), births_swept }
    }

    pub async fn rotate_grant_root(
        &self, rotation: rtdb_trust::rotation::Rotation,
    ) -> Result<u64> {
        let stated = rotation.statement(&self.dialer.identity().scope().cell).is_some();
        match control_client_step::rotation_ask(stated, rotation.has_bounded_signatures()) {
            RotationAsk::Unstated => {
                return Err(Anomaly::from_code(rtdb_cell_records::errors::FRAME_SIZE, "Invalid grant root rotation statement"));
            }
            RotationAsk::Oversigned => return Err(Anomaly::from_code(
                rtdb_trust::errors::ROOT_ROTATION_SIGNATURES, "Invalid grant root rotation signature count or size",
            )),
            RotationAsk::Sends => {}
        }
        let key = rotation.root_id.as_str().to_owned();
        match self.ask(&key, peer::Request::RotateGrantRoot(rotation)).await? {
            Answer::GrantRootRotated(rotated) => Ok(rotated),
            other => Err(unexpected_control_answer(&other)),
        }
    }

    pub async fn original_receipt_birth(&self, caller: KeyCaller, issued_key: &RetryIdentity) -> std::result::Result<Option<ReceiptBirth>, Unserved> {
        let key = birth_key(issued_key)?;
        match self.reach(ControlRank::Lifecycle(&hex_bytes(key.as_bytes())), peer::Request::ReadReceiptBirth { caller, key }).await.map_err(Unserved::with_prior_use_unknown)? {
            Answer::ReceiptBirth(birth) => Ok(birth),
            other => Err(unexpected_control_answer(&other).with_prior_use_unknown().into()),
        }
    }

    pub async fn bind_original_receipt_birth(
        &self, caller: KeyCaller, issued_key: &RetryIdentity, birth: ReceiptBirth,
    ) -> std::result::Result<ReceiptBirth, Unserved> {
        let key = birth_key(issued_key)?;
        match self.reach(ControlRank::Lifecycle(&hex_bytes(key.as_bytes())), peer::Request::BindReceiptBirth { caller, key, birth }).await.map_err(Unserved::with_prior_use_unknown)? {
            Answer::ReceiptBirth(Some(birth)) => Ok(birth),
            other => Err(unexpected_control_answer(&other).with_prior_use_unknown().into()),
        }
    }

    /// Makes Control wait for `bounds` in this node's pool. It is not asked where its own statement already says so: the bounds
    /// that it holds never shrink. A statement that is missing, narrower or cannot be read decides nothing.
    pub(crate) async fn register_receipt_policy(&self, bounds: ValidatedClockBounds) -> Result<()> {
        let scope = self.dialer.identity().scope();
        let pool = rtdb_cell_records::pool_name::data_pool(scope.pool())?;
        let cell = scope.cell;
        let stated = match self.records.stated_pool_clock(&Cell::new(cell.to_string()), &pool).await {
            Ok(stated) => stated,
            Err(error) => {
                tracing::warn!(code = %error.code.name, "The registered clock bounds of this pool cannot be read; Control is asked");
                None
            }
        };
        if control_client_step::is_registered(stated.map(|stated| stated.covers(bounds))) { return Ok(()); }
        match self.ask_ranked(ControlRank::Reclamation(cell.as_str()), peer::Request::RegisterReceiptPolicy(bounds)).await? {
            Answer::Done => Ok(()),
            other => Err(unexpected_control_answer(&other)),
        }
    }

    /// Reports a validated X-7 keeper [`ForkTimeWitness`] (carrying exact `policy_floor` and
    /// `effective_bounds`) to Control and runs one bounded reclamation step behind the durable
    /// `PrincipalReceiptBirthFloor`. Control's durable sweep cursor and
    /// `ControlPlane::run_reclamation` drain any remaining pages across restarts.
    pub async fn reclaim_expired_receipt_births(
        &self, witness: ForkTimeWitness, limit: u32,
    ) -> Result<u64> {
        let told = self.reported_floor.lock().map(|(lo, policy)| (lo, policy.covers(witness.policy_floor())));
        if control_client_step::is_reported(told, witness.lo_micros()) { return Ok(0); }
        let cell = self.dialer.identity().scope().cell;
        match self
            .ask_ranked(
                ControlRank::Reclamation(cell.as_str()),
                peer::Request::ReclaimReceiptBirths { witness, limit },
            )
            .await?
        {
            Answer::ReceiptBirthsReclaimed { deleted, swept_through_micros } => {
                self.hear_swept(swept_through_micros);
                if control_client_step::is_drained(limit, deleted) {
                    // Cache one actual answer. Combining a newer narrow lower with
                    // an older wide policy could suppress a later covering report.
                    *self.reported_floor.lock() = Some((witness.lo_micros(), witness.policy_floor()));
                }
                Ok(deleted)
            }
            other => Err(unexpected_control_answer(&other)),
        }
    }

    fn hear_swept(&self, swept_through_micros: Option<i64>) {
        if let Some(swept) = swept_through_micros {
            let mut known = self.births_swept.lock();
            // A bound that does not rise is no news: the sweep of a Control that answers can still stand.
            if known.through.is_none_or(|through| through < swept) {
                *known = BirthsSwept { through: Some(swept), heard: HeldSince::now(self.dialer.monotonic().as_ref()) };
            }
        }
    }

    /// How long Control has not said that the expired key births are gone. It also grows while no Control answers.
    pub fn receipt_births_behind(&self) -> std::time::Duration {
        self.births_swept.lock().heard.elapsed(self.dialer.monotonic().as_ref())
    }

    async fn ask(&self, key: &str, request: peer::Request) -> Result<Answer> {
        self.ask_ranked(ControlRank::Lifecycle(key), request).await
    }

    /// Asks for the birth or the attach of `database`. Only an answer that says so means that no attempt under the key took effect.
    async fn place(&self, database: Db, request: peer::Request) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        match self.ask(&database.to_string(), request).await? {
            Answer::Acted(outcome) => Ok(outcome),
            Answer::RefusedUnrecorded(error) => Err(OrderRefused::given_up(error)),
            other => Err(unexpected_control_answer(&other).into()),
        }
    }

    async fn ask_ranked(&self, rank: ControlRank<'_>, request: peer::Request) -> Result<Answer> {
        Ok(self.reach(rank, request).await?)
    }

    async fn reach(&self, rank: ControlRank<'_>, request: peer::Request) -> std::result::Result<Answer, Unserved> {
        let budget = &DispatchBudget::standard(self.dialer.monotonic());
        let ordered = budget.run(Membership::resolve_control(
            &self.records, self.wall.as_ref(), ControlQuery::Ranked(rank),
        )).await.ok_or_else(|| Unserved::Unanswered(dispatch_unavailable()))?.map_err(Unserved::Unanswered)?;
        let mut doubt = Doubt(false);
        for member in ordered.iter().take(CANDIDATES) {
            if budget.expired() { return Err(unanswered(dispatch_unavailable(), doubt, false)); }
            let answer = budget.run(self.dialer.request_control_member(&self.records, member, &request)).await
                .ok_or_else(|| unanswered(dispatch_unavailable(), doubt, true))?;
            let (left, heard) = doubt.hears(reply_of(&answer));
            doubt = left;
            if let Some(served) = served(heard, answer, member.node().as_str()) { return served; }
        }
        let none = Anomaly::from_code(rtdb_cell_records::errors::ACT_OUTCOME, "No live control replica answered the lifecycle request");
        Err(unanswered(none, doubt, false))
    }
}

#[async_trait]
impl BirthPlacement for ControlLifecycleClient {
    async fn create(
        &self, order: &ReceiptKey, request: PlacedCreate, proof: CallerProof,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        self.place(request.database, peer::Request::CreatePlaced { order: order.clone(), request, proof }).await
    }

    async fn create_installation(&self, order: &ReceiptKey, request: InstallationCreate) -> Result<LifecycleOutcome> {
        let key = request.database.to_string();
        match self.ask(&key, peer::Request::CreateInstallation { order: order.clone(), request }).await? {
            Answer::Acted(outcome) => Ok(outcome),
            other => Err(unexpected_control_answer(&other)),
        }
    }

    async fn attach(&self, request: PlacedAttach) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        self.place(request.child, peer::Request::AttachPlaced(request)).await
    }
}

fn told(error: Anomaly, doubted: bool) -> Anomaly {
    if doubted { error.with_prior_use_unknown() } else { error }
}

/// No answer came. `in_flight` says that a process was just asked.
fn unanswered(error: Anomaly, doubt: Doubt, in_flight: bool) -> Unserved {
    Unserved::Unanswered(told(error, control_client_step::may_have_acted(doubt.0, in_flight)))
}

fn reply_of(answer: &Result<Answer>) -> Reply {
    match answer {
        Ok(Answer::Refused(_)) => Reply::Refused,
        Ok(Answer::RefusedUnrecorded(_)) => Reply::RefusedUnrecorded,
        Ok(_) => Reply::Answered,
        Err(_) => Reply::Silent,
    }
}

/// What the caller gets of an answer that was heard so, or none where another process is asked.
fn served(heard: Heard, answer: Result<Answer>, node: &str) -> Option<std::result::Result<Answer, Unserved>> {
    match (heard, answer) {
        (Heard::Refused { doubted }, Ok(Answer::Refused(error) | Answer::RefusedUnrecorded(error))) => {
            Some(Err(Unserved::Refused(told(error, doubted))))
        }
        (_, Ok(answer)) => Some(Ok(answer)),
        (_, Err(error)) => {
            tracing::debug!(code = %error.code, node, "A control replica did not answer a lifecycle request");
            None
        }
    }
}

/// The key as Control binds it. It also ranks the Control processes, so both calls about one key go to the same one first.
fn birth_key(issued_key: &RetryIdentity) -> Result<BoundedIdentity> {
    let RetryIdentity::Bounded(key) = issued_key else {
        return Err(Anomaly::from_code(rtdb_value::retry_identity::INVALID_RETRY_IDENTITY, "A key birth needs a retry key with a horizon"));
    };
    Ok(key.clone())
}

fn unexpected_control_answer(answer: &Answer) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, format!("Unexpected answer from the control lifecycle desk: {answer:?}"))
}

#[async_trait::async_trait]
impl rtdb_cell_records::records::RoutePublication for ControlLifecycleClient {
    async fn claim_route(&self, name: Option<&str>, db: Db, vacant: bool) -> Result<()> {
        let key = db.to_string();
        match self.ask(&key, peer::Request::ClaimRoute { name: name.map(str::to_owned), db, vacant }).await? {
            Answer::Done => Ok(()),
            other => Err(unexpected_control_answer(&other)),
        }
    }

    async fn succeed_route(&self, name: &str, lost: Db, successor: Db) -> Result<()> {
        match self.ask(name, peer::Request::SucceedRoute { name: name.to_owned(), lost, successor }).await? {
            Answer::Done => Ok(()),
            other => Err(unexpected_control_answer(&other)),
        }
    }
}
