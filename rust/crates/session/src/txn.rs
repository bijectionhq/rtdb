//! Client retry keys and the call-local [`Submitting`] write-resubmission transient (Pass N §3.1, N-1..N-6).
//!
//! - The session's transaction value is [`crate::session::TxnState`]; its characteristics codes are here.
//! - [`TxnCharacteristics`] carries a [`ClientKey`] on the read-write arm alone;
//!   changing characteristics after the first statement or switching a keyed transaction to
//!   `READ ONLY` is refused with `rtdb_value::error::public::TRANSACTION_CHARACTERISTICS_FIXED` (`25001`).
//! - The session's settings are [`crate::settings::SessionSettings`]; they never carry a capability chain or retry key.
//! - [`Submitting`] is a call-local passive transient owned by the commit call that resubmits
//!   under one stable [`SubmissionKey`] within `min(statement_deadline, not_after)` and ends in
//!   `Interrupted::{Cancelled, DeadlineExceeded, CompletionUnknown}`, the last non-deciding reply's
//!   `retry_after` kept as a diagnostic.
//! - [`Standing::InDoubt`] is absorbing within the call: only a recorded decision under the key answers it, so every
//!   undecided end after a send of unknown fate reports `MAY_HAVE_APPLIED` ([`Submitting::settle`]).

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use rtdb_domain::retry_identity::deadline;

use rtdb_value::error::public;
use std::future::Future;
use std::time::Duration;

use bijection_effects::{Monotonic, Tick, WallClock};
use {rtdb_value::{error::{Anomaly, Code, ConflictKind, InterruptedKind, Kind, Result, WriteEnd}, outcome::{Outcome, Standing}, timestamp::Timestamp}, rtdb_domain::retry_identity::{BoundedIdentity, RetryIdentity}};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod access_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod basis;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod budget;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod characteristics;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod client_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submission_key;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod unasked_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod undecided;

pub use access_step::Lone;
pub use characteristics::TxnCharacteristics;
pub use submission_key::SubmissionKey;

pub const LATE_KEY: Code = public::TRANSACTION_CHARACTERISTICS_FIXED.named("rtdb.session/late-key");
pub const KEYED_READ_ONLY: Code = public::TRANSACTION_CHARACTERISTICS_FIXED.named("rtdb.session/keyed-read-only");
pub const CHARACTERISTICS_FIXED: Code = public::TRANSACTION_CHARACTERISTICS_FIXED.named("rtdb.session/characteristics-fixed");
pub const COMMIT_CANCELLED: Code = Code::new(
    "rtdb.session/commit-cancelled",
    Kind::Interrupted(InterruptedKind::Cancelled),
);
pub const COMMIT_DEADLINE_EXCEEDED: Code = Code::new(
    "rtdb.session/commit-deadline-exceeded",
    Kind::Interrupted(InterruptedKind::DeadlineExceeded),
);
pub const COMMIT_COMPLETION_UNKNOWN: Code = Code::new(
    "rtdb.session/commit-completion-unknown",
    Kind::Interrupted(InterruptedKind::CompletionUnknown),
);
/// A refusal whose cause its client may not read.
pub const COMMIT_REFUSED: Code = Code::new(
    "rtdb.session/commit-refused",
    Kind::Conflict(ConflictKind::Conflict),
);
pub const SERIALIZATION_FAILURE: Code = crate::errors::SERIALIZATION_FAILURE;

/// Client-chosen retry key for a read-write transaction: a validated [`BoundedIdentity`] whose horizon no separate
/// field can change. The client sends the same identity for every retry of one logical transaction, and never mints
/// another key for one whose outcome is unknown.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct ClientKey {
    identity: BoundedIdentity,
}

impl ClientKey {
    /// Decodes canonical ledger bytes into a bounded [`ClientKey`]. Perpetual or malformed bytes are refused: a session
    /// key never outlives its own horizon.
    pub fn new(bytes: Vec<u8>) -> Result<Self> {
        Self::from_decoded(rtdb_domain::retry_key::validate_key(&bytes)).map_err(|error| error.unwrap_or_else(|| {
            Anomaly::from_code(crate::errors::INVALID_CLIENT_KEY, "A client retry key must carry its horizon")
        }))
    }

    /// A new key for one logical transaction, valid until `not_after`, under a non-zero `nonce` of 16 to 56 bytes.
    pub fn until(not_after: Timestamp, nonce: &[u8]) -> Result<Self> {
        let identity = BoundedIdentity::new(not_after, nonce).map_err(|_| Anomaly::from_code(
            crate::errors::INVALID_CLIENT_KEY,
            "A client retry key needs a nonnegative horizon and a non-zero nonce of 16 to 56 bytes",
        ))?;
        Ok(Self { identity })
    }
}

#[cfg(verus_keep_ghost)]
verus! {
impl ClientKey {
    pub closed spec fn wire(&self) -> Seq<u8> { self.identity.wire() }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ClientKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match decoded {
            Err(error) => out == Err(Some(error)),
            Ok(RetryIdentity::Perpetual(_)) => out == Err(None),
            Ok(RetryIdentity::Bounded(identity)) => out == Ok(ClientKey { identity }),
        },
    ))]
    fn from_decoded<E>(decoded: std::result::Result<RetryIdentity, E>) -> std::result::Result<Self, Option<E>> {
        match key_step::bounded_client(decoded) {
            Ok(identity) => Ok(Self { identity }),
            Err(error) => Err(error),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.wire()))]
    pub fn as_bytes(&self) -> &[u8] { self.identity.as_bytes() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires deadline(self.wire()) is Some,
        ensures out@ == self.wire().skip(8),
    ))]
    pub fn nonce(&self) -> &[u8] { self.identity.nonce() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires deadline(self.wire()) is Some,
        ensures deadline(self.wire()) == Some(out), out.0 >= 0,
    ))]
    pub fn not_after(&self) -> Timestamp { self.identity.horizon() }
}

impl ClientKey {
    /// The key that a native call under this one commits under.
    pub fn native_ledger_key(&self) -> RetryIdentity { self.ledger_key(KeyKind::Native) }

    /// The one form in which a client's key leaves the call that carries it: a digest under the same horizon. No name,
    /// row, listing or log then holds the clear text. The digest is plain, so it does not protect against guessing.
    #[allow(clippy::expect_used, reason = "A ledger key refuses only an all-zero digest, and no input of SHA-256 that gives one is known.")]
    fn ledger_key(&self, kind: KeyKind) -> RetryIdentity {
        let mut hash = Sha256::new();
        hash.update(b"rtdb.session/retry-key/v5\0");
        hash.update([kind as u8]);
        let key = self.as_bytes();
        hash.update((key.len() as u64).to_be_bytes());
        hash.update(key);
        RetryIdentity::Bounded(self.identity.clone())
            .derived(hash.finalize().into())
            .expect("SHA-256 digest is non-zero")
    }
}

/// Which submission a ledger key belongs to, so equal client bytes never name another kind's decision.
#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
enum KeyKind {
    Client = 0,
    Session = 1,
    Native = 2,
}

/// The resubmission window of a keyless write's minted key when its session sets no statement timeout.
pub const MINTED_KEY_WINDOW: Duration = Duration::from_secs(60);

impl SubmissionKey {
    /// The key a write commits under: its transaction's client key, or, without one, a random 128-bit `Session` key
    /// minted at commit start `now` whose horizon is `now` plus the resubmission budget (the statement timeout, or
    /// [`MINTED_KEY_WINDOW`] without one), under the writer's cap.
    pub fn for_commit(entropy: &dyn bijection_effects::Entropy, client: Option<ClientKey>, now: Timestamp, statement_timeout: Option<Duration>) -> Result<Self> {
        Ok(match submission_key::supplied_key(client) {
            Some(key) => key,
            None => {
                let not_after = key_step::mint_deadline(now,
                    statement_timeout.map(|timeout| timeout.as_nanos()), MINTED_KEY_WINDOW.as_nanos(),
                    rtdb_domain::retry_key::DEFAULT_MAX_RETRY_WINDOW.as_nanos(),
                );
                #[allow(clippy::expect_used, reason = "A nonce is refused only when it is all zero, and a version 4 UUID always has its version bits set.")]
                let identity = BoundedIdentity::minted(not_after, rtdb_effects::entropy::uuid_from(entropy).map_err(|_| rtdb_value::errors::entropy_failed())?)
                    .expect("UUIDv4 nonce is non-zero");
                Self::Session(ClientKey { identity })
            }
        })
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SubmissionKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        SubmissionKey::Client(key) => *out.0 == key && out.1 == KeyKind::Client,
        SubmissionKey::Session(key) => *out.0 == key && out.1 == KeyKind::Session,
    }))]
    fn ledger_parts(&self) -> (&ClientKey, KeyKind) {
        (self.identity(), client_step::ledger_kind(self.resumable(), KeyKind::Client, KeyKind::Session))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires match *self {
            SubmissionKey::Client(key) => deadline(key.wire()) is Some,
            SubmissionKey::Session(key) => deadline(key.wire()) is Some,
        },
        ensures
            ({
                let horizon = match *self {
                    SubmissionKey::Client(key) => deadline(key.wire()),
                    SubmissionKey::Session(key) => deadline(key.wire()),
                };
                match horizon {
                    Some(end) => out.deadline() == match timeout {
                        Some(ns) if ns > 0 && now.0 + ns / 1000 < end.0 => now.0 + ns / 1000,
                        _ => end.0 as int,
                    },
                    None => false,
                }
            }),
            out.available() == if now.0 < out.deadline() { out.deadline() - now.0 } else { 0 },
            out.next() == 10000,
    ))]
    fn initial_budget(&self, now: Timestamp, timeout: Option<u128>) -> budget::Budget {
        key_step::submission_budget(now, self.not_after(), timeout)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires match *self {
            SubmissionKey::Client(key) => deadline(key.wire()) is Some,
            SubmissionKey::Session(key) => deadline(key.wire()) is Some,
        },
        ensures out.0 >= 0, match *self {
            SubmissionKey::Client(key) => deadline(key.wire()) == Some(out),
            SubmissionKey::Session(key) => deadline(key.wire()) == Some(out),
        },
    ))]
    pub fn not_after(&self) -> Timestamp { self.identity().not_after() }
}

impl SubmissionKey {
    /// A failure of the commit before its key was looked up. An earlier call can have applied the write under a client key.
    /// A right that is missing now was perhaps there for that call.
    pub(crate) fn unasked(&self, error: Anomaly) -> WriteEnd { WriteEnd::before(error, unasked_step::unasked(self.resumable())) }

    /// The key the writer's ledger slot holds this submission under, scoped to the key's kind so a client key never
    /// names a minted key, and under the same horizon, so the stored row alone shows when it may be dropped. The owner
    /// never enters the key: like a Native keyed write, a SQL submission is decided in its principal's receipt namespace (`Principal::receipt_namespace`), which the request carries as the slot's
    /// namespace, so the Control birth binding of `(actor, key)` names exactly the slot the original commit decided in.
    pub fn ledger_key(&self) -> RetryIdentity {
        let (identity, kind) = self.ledger_parts();
        identity.ledger_key(kind)
    }
}

/// Pure decision returned by [`SubmittingMachine::on_not_decided`] and [`SubmittingMachine::on_in_doubt`].
#[derive(Debug)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RetryAction {
    /// Sleep for `Duration` (strictly within the remaining budget), then call [`SubmittingMachine::on_wait_completed`]
    /// if the sleep finishes or [`SubmittingMachine::on_wait_cancelled`] if cancelled.
    Wait(Duration),
    /// Budget exhausted (or the planned wait would cross the budget); terminate the commit call with this anomaly.
    Stop(Anomaly),
}

/// Pure sans-IO state machine governing one write submission's retry standing, backoff, and budget termination.
///
/// Contains zero `.await` points or runtime handles: every transition takes explicit `(now, cancelled)` or reply
/// inputs and returns a synchronous verdict. [`Submitting`] wraps this machine with thin async I/O.
#[derive(Clone, Debug)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SubmittingMachine {
    key: SubmissionKey,
    budget: budget::Budget,
    standing: Standing,
    last_retry_after: Option<Duration>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl SubmissionKey {
    pub open spec fn wire_deadline(&self) -> Option<Timestamp> {
        match *self {
            SubmissionKey::Client(key) => deadline(key.wire()),
            SubmissionKey::Session(key) => deadline(key.wire()),
        }
    }
}
}

impl SubmittingMachine {
    /// Initial backoff before the first retry wait.
    pub const INITIAL_BACKOFF: Duration = Duration::from_micros(budget::INITIAL_US);

    /// A submission state machine starting at `now`, with budget `min(now + statement_timeout, not_after)`.
    pub fn new(key: SubmissionKey, now: Timestamp, statement_timeout: Option<Duration>) -> Self {
        let timeout_ns = statement_timeout.map(|duration| duration.as_nanos());
        Self {
            budget: key.initial_budget(now, timeout_ns),
            key,
            standing: Standing::Clean,
            last_retry_after: None,
        }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
impl SubmittingMachine {
    pub closed spec fn submission(&self) -> SubmissionKey { self.key }
    pub closed spec fn retry_standing(&self) -> Standing { self.standing }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SubmittingMachine {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.submission()))]
    pub fn key(&self) -> &SubmissionKey {
        &self.key
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.submission().wire_deadline() is Some,
        ensures self.submission().wire_deadline() == Some(out), out.0 >= 0,
    ))]
    pub fn not_after(&self) -> Timestamp {
        self.key.not_after()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.retry_standing()))]
    pub fn standing(&self) -> Standing {
        self.standing
    }
}

impl SubmittingMachine {
    #[cfg(test)]
    pub fn budget_end(&self) -> Timestamp {
        self.budget.end()
    }

    pub fn backoff(&self) -> Duration {
        Duration::from_micros(self.budget.backoff())
    }

    /// Admits the next send at `now`: refused once the call is cancelled or its budget has lapsed.
    pub fn admit(&mut self, now: Timestamp, cancelled: bool) -> Result<()> {
        match self.budget.send_gate(now, cancelled) {
            budget::SendGate::Cancelled => Err(self.finish_cancelled()),
            budget::SendGate::Lapsed => Err(self.finish_budget_lapsed()),
            budget::SendGate::Send => Ok(()),
        }
    }

    /// A reply that decided nothing under the key (overload, fenced epoch, lost seat, window pending): the send it
    /// answers did not apply, but an earlier send of unknown fate may still, so the standing is kept. Plans the bounded
    /// retry wait or budget-lapse stop.
    pub fn on_not_decided(&mut self, now: Timestamp, reply: &Anomaly) -> RetryAction {
        self.plan_pause(now, reply)
    }

    /// A send whose fate is unknown (a lost writer link): marks `InDoubt` and plans the bounded retry wait
    /// or `CompletionUnknown` stop.
    pub fn on_in_doubt(&mut self, now: Timestamp, reply: &Anomaly) -> RetryAction {
        self.standing.mark_uncertain();
        self.plan_pause(now, reply)
    }

    /// Charge at least the planned wait even when the monotonic tick repeats.
    pub fn on_wait_completed(&mut self, elapsed: Duration) {
        key_step::charge_wait(&mut self.budget, elapsed.as_nanos(), self.last_retry_after.map(|floor| floor.as_nanos()));
    }

    /// Produces the terminal cancellation anomaly when cancelled during a retry wait.
    pub fn on_wait_cancelled(&self) -> Anomaly {
        self.finish_cancelled()
    }

    /// The call ends undecided with `error`: from `InDoubt` an earlier send may still apply, so the error keeps its
    /// reason and reports the key's outcome unknown (`MAY_HAVE_APPLIED`, resolve first).
    pub fn settle(&self, error: Anomaly) -> Anomaly {
        self.standing.settle(error, Anomaly::with_prior_use_unknown)
    }

    fn plan_pause(&mut self, now: Timestamp, reply: &Anomaly) -> RetryAction {
        let backoff = self.backoff();
        let hint = reply.retry_after().map(|floor| (floor.as_nanos(), floor));
        match key_step::plan_retry(&mut self.budget, now, backoff, &mut self.last_retry_after, hint) {
            Some(delay) => RetryAction::Wait(delay),
            None => RetryAction::Stop(self.finish_budget_lapsed()),
        }
    }

    fn finish_cancelled(&self) -> Anomaly { self.finish(false) }

    fn finish_budget_lapsed(&self) -> Anomaly { self.finish(true) }

    fn finish(&self, lapsed: bool) -> Anomaly {
        let (code, message, hint) = client_step::terminal_details(
            matches!(self.standing, Standing::InDoubt), lapsed, self.last_retry_after,
            (COMMIT_CANCELLED, COMMIT_DEADLINE_EXCEEDED, COMMIT_COMPLETION_UNKNOWN),
            (
                "Statement cancelled before the write was sent; not applied",
                "Statement budget exhausted before the write was decided; not applied",
                "Statement cancelled while the write outcome was unknown; completion unknown",
                "Statement budget exhausted while the write outcome was unknown; completion unknown",
            ),
        );
        let error = Anomaly::from_code(code, message);
        match hint {
            Some(wait) => error.with_retry_after(wait),
            None => error,
        }
    }
}

/// Call-local passive transient owned by the commit call on the frontend's task (Pass N §3.1, N-6).
///
/// Its owner sends one request at a time under the one [`SubmissionKey`]: [`Self::admit`] before each send,
/// [`Self::send`] around it, and [`Self::not_decided`] or [`Self::in_doubt`] after a reply that decided nothing. Every
/// wait stays within `budget_end = min(statement deadline, not_after)`; no task, timer or queue outlives the call, and
/// the key never reaches `TxnState`, the image or a reply. The loop ends undecided in one `Interrupted` leaf:
/// `Cancelled` or `DeadlineExceeded` from `Clean`, `CompletionUnknown` once any send's fate was unknown. Any other
/// undecided end passes through [`Self::settle`].
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Submitting<Sample = Tick> {
    machine: SubmittingMachine,
    sampled: Sample,
}

impl Submitting {
    /// A submission starting at `now`, with budget `min(now + statement_timeout, not_after)`.
    pub fn new(key: SubmissionKey, now: Timestamp, statement_timeout: Option<Duration>, sampled: Tick) -> Self {
        Self { machine: SubmittingMachine::new(key, now, statement_timeout), sampled }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
impl<Sample> Submitting<Sample> {
    pub closed spec fn submission(&self) -> SubmissionKey { self.machine.key }
    pub closed spec fn retry_standing(&self) -> Standing { self.machine.standing }
    pub(crate) closed spec fn preserves_retry_context(&self, prior: &Self) -> bool {
        self.machine.key == prior.machine.key
            && self.machine.budget == prior.machine.budget
            && self.machine.last_retry_after == prior.machine.last_retry_after
            && self.sampled == prior.sampled
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<Sample> Submitting<Sample> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.submission()))]
    pub fn key(&self) -> &SubmissionKey {
        self.machine.key()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.submission().wire_deadline() is Some,
        ensures self.submission().wire_deadline() == Some(out), out.0 >= 0,
    ))]
    pub fn not_after(&self) -> Timestamp {
        self.machine.not_after()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.retry_standing()))]
    pub fn standing(&self) -> Standing {
        self.machine.standing()
    }
}

impl Submitting {
    // One chain from key admission through binding, resolution, sends and
    // waits. A regressing sample exhausts the budget even after a lost send.
    fn sample(&mut self, now: Tick) -> Duration {
        let prior = std::mem::replace(&mut self.sampled, now);
        client_step::elapsed_or_max(now.into_std().checked_duration_since(prior.into_std()), Duration::MAX)
    }

    fn observe(&mut self, wall: &dyn WallClock, monotonic: &dyn Monotonic) -> Timestamp {
        let now = Timestamp(wall.now().as_micros());
        let elapsed = self.sample(monotonic.now());
        self.machine.budget.charge(elapsed.as_nanos());
        now
    }

    /// Admits the next send: refused once the call is cancelled or its budget has lapsed.
    pub fn admit(&mut self, wall: &dyn WallClock, monotonic: &dyn Monotonic, cancellation: &CancellationToken) -> Result<()> {
        let now = self.observe(wall, monotonic);
        self.machine.admit(now, cancellation.is_cancelled())
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<Sample> Submitting<Sample> {
    /// Puts a client key in doubt until a lookup answers for it, because an earlier commit call can have sent the write.
    /// Answers the standing before, which [`Self::missed`] restores. A receipt leaves the doubt: status did not compare
    /// the client's intent, and only the writer does.
    #[cfg_attr(verus_keep_ghost, verus_spec(before => ensures
        before == old(self).retry_standing(),
        final(self).retry_standing() == Standing::InDoubt,
        final(self).preserves_retry_context(old(self)),
    ))]
    pub(crate) fn unasked(&mut self) -> Standing {
        undecided::begin_lookup(&mut self.machine.standing)
    }

    /// The lookup found no receipt, so only what this call sent is open.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).retry_standing() == before,
        final(self).preserves_retry_context(old(self)),
    ))]
    pub(crate) fn missed(&mut self, before: Standing) {
        undecided::lookup_missed(&mut self.machine.standing, before);
    }
}

impl Submitting {
    /// Construct the writer future only after the cancellation branch
    /// yields. Before then this turn cannot have handed off the request.
    pub(crate) async fn send<T, F: Future<Output = Result<T>>>(
        &mut self, cancellation: &CancellationToken, start: impl FnOnce() -> F,
    ) -> Result<Outcome<T, Anomaly>> {
        let reply = tokio::select! {
            biased;
            _ = cancellation.cancelled() => None,
            reply = async {
                let prior = self.machine.standing.mark_uncertain();
                let outcome = Outcome::of(start().await, Anomaly::fate_after_send);
                undecided::answered_send(&mut self.machine.standing, prior, &outcome);
                outcome
            } => Some(reply),
        };
        client_step::send_result(reply).map_err(|()| self.machine.finish_cancelled())
    }

    /// The call ends undecided with `error`, which reports the key's outcome unknown once any send's fate was unknown.
    pub fn settle(&self, error: Anomaly) -> Anomaly {
        self.machine.settle(error)
    }

    /// A reply that decided nothing under the key (overload, fenced epoch, lost seat, window pending): the send it
    /// answers did not apply, and an earlier send of unknown fate stays in doubt. Waits before the next send, or ends
    /// when that wait would cross the budget.
    pub async fn not_decided(
        &mut self, reply: &Anomaly, wall: &dyn WallClock, monotonic: &dyn Monotonic, cancellation: &CancellationToken,
    ) -> Result<()> {
        let now = self.observe(wall, monotonic);
        let action = self.machine.on_not_decided(now, reply);
        self.execute_action(action, monotonic, cancellation).await
    }

    /// A send whose fate is unknown (a lost writer link): the next send carries the same key, so the writer answers it
    /// from whatever it decided. Waits before it, or ends `CompletionUnknown` when that wait would cross the budget.
    pub async fn in_doubt(
        &mut self, reply: &Anomaly, wall: &dyn WallClock, monotonic: &dyn Monotonic, cancellation: &CancellationToken,
    ) -> Result<()> {
        let now = self.observe(wall, monotonic);
        let action = self.machine.on_in_doubt(now, reply);
        self.execute_action(action, monotonic, cancellation).await
    }

    /// Executes a [`RetryAction`] planned by [`SubmittingMachine`] against the monotonic clock and cancellation token.
    async fn execute_action(
        &mut self, action: RetryAction, monotonic: &dyn Monotonic, cancellation: &CancellationToken,
    ) -> Result<()> {
        let wait = match action {
            RetryAction::Stop(error) => return Err(error),
            RetryAction::Wait(wait) => wait,
        };
        let slept = tokio::select! {
            biased;
            _ = cancellation.cancelled() => false,
            _ = monotonic.sleep(wait) => true,
        };
        client_step::wait_completed(slept).map_err(|()| self.machine.on_wait_cancelled())?;
        let elapsed = self.sample(monotonic.now());
        self.machine.on_wait_completed(elapsed);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use bijection_effects::{Pause, WallTime};
    use rtdb_value::error::{BusyKind, OutcomeEffect, Overload};

    use super::*;

    const MAX_BACKOFF: Duration = Duration::from_millis(500);

    /// A wall clock whose sleeps advance it, so a submission's waits run instantly against its budget.
    struct SteppingClock(AtomicI64);
    impl SteppingClock {
        fn new(start: i64) -> Self {
            Self(AtomicI64::new(start))
        }
        fn advance(&self, delta: Duration) {
            self.0.fetch_add(delta.as_micros() as i64, Ordering::SeqCst);
        }
    }
    impl WallClock for SteppingClock {
        fn now(&self) -> WallTime {
            WallTime::from_micros(self.0.load(Ordering::SeqCst))
        }
    }
    impl Monotonic for SteppingClock {
        fn now(&self) -> Tick { Tick::from_std((tokio::time::Instant::now()).into_std()) }
        fn sleep_until(&self, _: Tick) -> Pause<'_> { Box::pin(async {}) }
        fn yield_now(&self) -> Pause<'_> { Box::pin(async {}) }
        fn cooperate(&self) -> Pause<'_> { Box::pin(async {}) }
        fn sleep(&self, duration: Duration) -> Pause<'_> {
            self.advance(duration);
            Box::pin(async {})
        }
    }

    fn client_key(name: &[u8], not_after: Timestamp) -> ClientKey {
        let mut nonce = [0; 16];
        nonce[..name.len()].copy_from_slice(name);
        ClientKey::until(not_after, &nonce).unwrap()
    }

    fn overloaded(retry_after: Duration) -> Anomaly {
        Anomaly::from_code(Code::new("rtdb.test/overloaded", Kind::Busy(BusyKind::Overloaded(Overload::Connections))), "overloaded")
            .with_retry_after(retry_after)
    }

    fn link_lost() -> Anomaly {
        Anomaly::from_code(COMMIT_COMPLETION_UNKNOWN, "link lost")
    }

    #[test]
    fn a_client_key_is_kept_and_a_keyless_commit_mints_a_session_key_within_its_budget() {
        let client = client_key(b"order-7", Timestamp(9_000_000));
        struct Refuse;
        impl bijection_effects::Entropy for Refuse {
            fn fill_bytes(&self, _: &mut [u8]) -> std::result::Result<(), bijection_effects::EntropyFailed> {
                Err(bijection_effects::EntropyFailed)
            }
        }
        assert!(SubmissionKey::for_commit(&Refuse, None, Timestamp(1), None).is_err());
        assert_eq!(SubmissionKey::for_commit(&Refuse, Some(client.clone()), Timestamp(1), None).unwrap(), SubmissionKey::Client(client));
        let minted = SubmissionKey::for_commit(rtdb_effects::system::entropy().as_ref(), None, Timestamp(1_000_000), Some(Duration::from_secs(5))).unwrap();
        assert!(matches!(&minted, SubmissionKey::Session(key) if key.not_after() == Timestamp(6_000_000)));
        assert!(!minted.resumable());
        let unbounded = SubmissionKey::for_commit(rtdb_effects::system::entropy().as_ref(), None, Timestamp(0), None).unwrap();
        assert_eq!(unbounded.not_after(), Timestamp(MINTED_KEY_WINDOW.as_micros() as i64));
        assert_ne!(SubmissionKey::for_commit(rtdb_effects::system::entropy().as_ref(), None, Timestamp(0), None).unwrap(), unbounded);
    }

    #[test]
    fn a_ledger_key_is_stable_per_nonce_and_kind() {
        let key = |nonce: &[u8]| SubmissionKey::Client(client_key(nonce, Timestamp(9)));
        assert_eq!(key(b"order-7").ledger_key(), key(b"order-7").ledger_key());
        assert_ne!(key(b"order-7").ledger_key(), key(b"order-8").ledger_key());
        let session = SubmissionKey::Session(client_key(b"order-7", Timestamp(9)));
        assert_ne!(session.ledger_key(), key(b"order-7").ledger_key(), "a client key never names a minted key");
        let native = client_key(b"order-7", Timestamp(9)).native_ledger_key();
        assert!(![session.ledger_key(), key(b"order-7").ledger_key()].contains(&native), "one key sent both ways names two writes");
        assert!(!native.as_bytes().windows(7).any(|part| part == b"order-7"), "the clear text stays in the call");
        for stored in [session.ledger_key(), native] {
            assert_eq!(stored.horizon(), Some(Timestamp(9)), "the stored key keeps the horizon");
        }
        rtdb_domain::retry_key::validate_key(key(b"order-7").ledger_key().as_bytes()).unwrap();
    }

    #[test]
    fn a_client_key_without_a_horizon_is_refused() {
        let perpetual = RetryIdentity::perpetual([1; 16]).unwrap();
        assert_eq!(ClientKey::new(perpetual.into_bytes()).unwrap_err().code, crate::errors::INVALID_CLIENT_KEY);
        assert!(ClientKey::new(vec![1; 16]).is_err());
        assert!(ClientKey::new(vec![0x80; 23]).is_err());
        let key = client_key(b"order-7", Timestamp(9));
        assert_eq!(ClientKey::new(key.as_bytes().to_vec()).unwrap(), key);
    }

    #[test]
    fn the_budget_is_the_earlier_of_the_statement_deadline_and_not_after() {
        let key = SubmissionKey::Session(client_key(b"k", Timestamp(5_000_000)));
        assert_eq!(SubmittingMachine::new(key.clone(), Timestamp(1_000_000), Some(Duration::from_secs(1))).budget_end(), Timestamp(2_000_000));
        assert_eq!(SubmittingMachine::new(key.clone(), Timestamp(1_000_000), Some(Duration::from_secs(10))).budget_end(), Timestamp(5_000_000));
        assert_eq!(SubmittingMachine::new(key, Timestamp(1_000_000), None).budget_end(), Timestamp(5_000_000));
    }

    #[test]
    fn a_session_can_spend_more_than_a_signed_timestamp_across_the_epoch() {
        let key = SubmissionKey::Client(client_key(b"across", Timestamp::MAX));
        let start = Timestamp::MIN;
        let wide = Duration::from_micros(1u64 << 63);
        let timeout = wide + Duration::from_micros(1);
        let mut machine = SubmittingMachine::new(key.clone(), start, Some(timeout));
        assert_eq!(machine.budget_end(), Timestamp(1));
        assert!(matches!(machine.on_in_doubt(start, &overloaded(wide)), RetryAction::Wait(delay) if delay == wide));
        machine.on_wait_completed(wide);
        machine.admit(start, false).unwrap();
        let refused = machine.admit(Timestamp(1), false).unwrap_err();
        assert_eq!(refused.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        assert!(machine.admit(start, false).is_err());

        let mut without_timeout = SubmittingMachine::new(key.clone(), start, None);
        let mut at_deadline = SubmittingMachine::new(key, start, None);
        let span = Duration::from_micros(u64::MAX);
        assert!(matches!(without_timeout.on_not_decided(start, &overloaded(wide)), RetryAction::Wait(delay) if delay == wide));
        assert!(matches!(at_deadline.on_not_decided(start, &overloaded(span)), RetryAction::Stop(_)));
    }

    #[test]
    fn a_fractional_statement_timeout_cannot_disable_the_limit() {
        let key = SubmissionKey::Client(client_key(b"tiny", Timestamp(1)));
        let mut tiny = SubmittingMachine::new(key.clone(), Timestamp(0), Some(Duration::from_nanos(999)));
        assert_eq!(tiny.budget_end(), Timestamp(0));
        assert!(tiny.admit(Timestamp(0), false).is_err());
        let mut none = SubmittingMachine::new(key, Timestamp(0), Some(Duration::ZERO));
        none.admit(Timestamp(0), false).unwrap();
        none.budget.charge(1);
        assert!(none.admit(Timestamp(0), false).is_err());
    }

    #[test]
    fn a_repeated_tick_cannot_make_any_backoff_free() {
        let waits_ms = [10_u64, 20, 40, 80, 160, 320, 500, 500];
        let busy = overloaded(Duration::ZERO);
        for count in 1..=waits_ms.len() {
            let cost = waits_ms[..count].iter().sum::<u64>() * 1000;
            for spare in [0, 1] {
                let key = SubmissionKey::Client(client_key(b"retry", Timestamp((cost + spare) as i64)));
                let mut machine = SubmittingMachine::new(key, Timestamp(0), None);
                for (i, &ms) in waits_ms[..count].iter().enumerate() {
                    machine.admit(Timestamp(0), false).unwrap();
                    let plan = machine.on_not_decided(Timestamp(0), &busy);
                    if spare == 0 && i + 1 == count {
                        assert!(matches!(plan, RetryAction::Stop(_)));
                        break;
                    }
                    assert!(matches!(plan, RetryAction::Wait(delay) if delay == Duration::from_millis(ms)));
                    machine.on_wait_completed(Duration::ZERO);
                }
                if spare == 1 { machine.admit(Timestamp(0), false).unwrap(); }
            }
        }
    }

    #[test]
    fn completed_wait_rounds_the_full_fractional_retry_hint_up() {
        let key = SubmissionKey::Client(client_key(b"floor", Timestamp(10_001)));
        let mut machine = SubmittingMachine::new(key, Timestamp(0), None);
        let hint = Duration::from_nanos(10_000_001);
        assert!(matches!(machine.on_in_doubt(Timestamp(0), &overloaded(hint)), RetryAction::Wait(delay) if delay == hint));
        machine.on_wait_completed(Duration::ZERO);
        let refused = machine.admit(Timestamp(0), false).unwrap_err();
        assert_eq!(refused.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        assert_eq!(refused.retry_after(), Some(hint));
    }

    #[test]
    fn a_missed_lookup_preserves_the_clock_sample_and_restores_prior_doubt() {
        struct Sample(u64);
        let key = SubmissionKey::Client(client_key(b"lookup", Timestamp(40_001)));
        let mut sub = Submitting {
            machine: SubmittingMachine::new(key.clone(), Timestamp(0), None),
            sampled: Sample(17),
        };
        let clean = sub.unasked();
        assert_eq!(clean, Standing::Clean);
        assert_eq!(sub.standing(), Standing::InDoubt);
        let uncertain = sub.unasked();
        sub.missed(uncertain);
        assert_eq!(sub.standing(), Standing::InDoubt);
        sub.missed(clean);
        assert_eq!(sub.standing(), Standing::Clean);
        assert_eq!(sub.sampled.0, 17);
        assert_eq!(sub.key(), &key);
        assert_eq!(sub.not_after(), Timestamp(40_001));
    }

    #[test]
    fn stalled_wall_charges_resolution_send_and_fractional_wait_once() {
        let key = SubmissionKey::Session(client_key(b"k", Timestamp(40_001)));
        let start = Tick::from_std(std::time::Instant::now());
        let mut sub = Submitting::new(key, Timestamp(0), None, start);
        let sent = start.saturating_add(Duration::from_millis(20));
        let elapsed = sub.sample(sent);
        sub.machine.budget.charge(elapsed.as_nanos());
        assert!(matches!(sub.machine.on_in_doubt(Timestamp(0), &link_lost()), RetryAction::Wait(_)));
        let elapsed = sub.sample(sent.saturating_add(Duration::from_nanos(20_000_001)));
        sub.machine.on_wait_completed(elapsed);
        let error = sub.machine.admit(Timestamp(0), false).unwrap_err();
        assert_eq!(error.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
    }

    #[tokio::test]
    async fn a_lost_send_exhausts_the_budget_before_sleep_with_a_stalled_wall() {
        let clock = SteppingClock::new(0);
        let key = SubmissionKey::Session(client_key(b"k", Timestamp(30_000)));
        let start = Tick::from_std(tokio::time::Instant::now().into_std() - Duration::from_millis(20));
        let mut sub = Submitting::new(key, Timestamp(0), None, start);
        let error = sub.in_doubt(&link_lost(), &clock, &clock, &CancellationToken::new()).await.unwrap_err();
        assert_eq!(error.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        assert_eq!(clock.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn wall_regression_during_a_send_cannot_reopen_the_retry_budget() {
        let key = SubmissionKey::Session(client_key(b"k", Timestamp(60_000)));
        let mut machine = SubmittingMachine::new(key, Timestamp(0), None);
        machine.admit(Timestamp(50_000), false).unwrap();
        let reply = overloaded(Duration::from_millis(10));
        let RetryAction::Stop(error) = machine.on_in_doubt(Timestamp(5_000), &reply) else {
            panic!("the wait would reach the deadline measured from send admission");
        };
        assert_eq!(error.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        assert_eq!(error.effect(), OutcomeEffect::MayHaveApplied);
        assert_eq!(error.retry_after(), Some(Duration::from_millis(10)));
    }

    #[test]
    fn a_late_retry_wakeup_exhausts_the_budget_without_counting_elapsed_wall_time_twice() {
        let key = SubmissionKey::Session(client_key(b"k", Timestamp(60_000)));
        let mut machine = SubmittingMachine::new(key, Timestamp(0), None);
        let busy = overloaded(Duration::from_millis(20));
        assert!(matches!(machine.on_not_decided(Timestamp(0), &busy), RetryAction::Wait(_)));
        machine.on_wait_completed(Duration::from_millis(20));
        assert!(matches!(machine.on_not_decided(Timestamp(20_000), &busy), RetryAction::Wait(_)));
        machine.on_wait_completed(Duration::from_millis(40));
        let error = machine.admit(Timestamp(10_000), false).unwrap_err();
        assert_eq!(error.kind, Kind::Interrupted(InterruptedKind::DeadlineExceeded));
    }

    #[tokio::test]
    async fn completed_retry_waits_consume_the_budget_even_when_wall_time_stalls() {
        let wall = SteppingClock::new(0);
        let timer = SteppingClock::new(0);
        let cancel = CancellationToken::new();
        let key = SubmissionKey::Session(client_key(b"k", Timestamp(60_000)));
        let mut sub = Submitting::new(key.clone(), Timestamp(0), None, Tick::from_std(tokio::time::Instant::now().into_std()));
        let busy = overloaded(Duration::from_millis(40));
        sub.not_decided(&busy, &wall, &timer, &cancel).await.unwrap();
        let error = sub.not_decided(&busy, &wall, &timer, &cancel).await.unwrap_err();
        assert_eq!(error.kind, Kind::Interrupted(InterruptedKind::DeadlineExceeded));
        assert_eq!(error.retry_after(), Some(Duration::from_millis(40)));

        let mut sub = Submitting::new(key, Timestamp(0), None, Tick::from_std(tokio::time::Instant::now().into_std()));
        sub.in_doubt(&link_lost(), &wall, &timer, &cancel).await.unwrap();
        sub.in_doubt(&link_lost(), &wall, &timer, &cancel).await.unwrap();
        let error = sub.in_doubt(&link_lost(), &wall, &timer, &cancel).await.unwrap_err();
        assert_eq!(error.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
    }

    #[tokio::test]
    async fn submitting_ends_deadline_exceeded_from_clean_and_preserves_retry_after() {
        let clock = SteppingClock::new(1_000_000);
        let key = SubmissionKey::Client(client_key(b"k1", Timestamp(1_050_000)));
        let mut sub = Submitting::new(key, Timestamp(1_000_000), Some(Duration::from_secs(10)), Tick::from_std(tokio::time::Instant::now().into_std()));
        let cancel = CancellationToken::new();
        let ended = loop {
            if let Err(error) = sub.admit(&clock, &clock, &cancel) { break error; }
            if let Err(error) = sub.not_decided(&overloaded(Duration::from_millis(80)), &clock, &clock, &cancel).await { break error; }
        };
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::DeadlineExceeded));
        assert_eq!(ended.effect(), OutcomeEffect::NotApplied);
        assert_eq!(ended.retry_after(), Some(Duration::from_millis(80)));
    }

    #[tokio::test]
    async fn submitting_ends_completion_unknown_when_in_doubt_at_budget_lapse() {
        let clock = SteppingClock::new(1_000_000);
        let key = SubmissionKey::Session(client_key(&[7; 16], Timestamp(1_020_000)));
        let mut sub = Submitting::new(key, Timestamp(1_000_000), None, Tick::from_std(tokio::time::Instant::now().into_std()));
        let cancel = CancellationToken::new();
        let ended = loop {
            if let Err(error) = sub.admit(&clock, &clock, &cancel) { break error; }
            clock.advance(Duration::from_millis(25));
            if let Err(error) = sub.in_doubt(&link_lost(), &clock, &clock, &cancel).await { break error; }
        };
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        assert_eq!(ended.effect(), OutcomeEffect::MayHaveApplied);
    }

    #[tokio::test]
    async fn a_non_deciding_reply_after_a_lost_send_keeps_the_outcome_unknown() {
        let clock = SteppingClock::new(0);
        let key = SubmissionKey::Session(client_key(&[9; 16], Timestamp(1_000_000)));
        let mut sub = Submitting::new(key, Timestamp(0), None, Tick::from_std(tokio::time::Instant::now().into_std()));
        let cancel = CancellationToken::new();
        sub.in_doubt(&link_lost(), &clock, &clock, &cancel).await.unwrap();
        assert_eq!(sub.standing(), Standing::InDoubt);
        let ended = sub.not_decided(&overloaded(Duration::from_secs(5)), &clock, &clock, &cancel).await.unwrap_err();
        assert_eq!(sub.standing(), Standing::InDoubt, "the lost send may still be decided after the overload reply");
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        assert_eq!(ended.effect(), OutcomeEffect::MayHaveApplied);
        assert_eq!(ended.retry_after(), Some(Duration::from_secs(5)));
    }

    #[test]
    fn a_fenced_resend_or_a_cancel_after_a_lost_send_keeps_the_outcome_unknown() {
        let key = SubmissionKey::Session(client_key(&[3; 16], Timestamp(10_000_000)));
        let mut machine = SubmittingMachine::new(key, Timestamp(0), None);
        machine.admit(Timestamp(0), false).unwrap();
        assert!(matches!(machine.on_in_doubt(Timestamp(1_000), &link_lost()), RetryAction::Wait(_)));
        machine.on_wait_completed(SubmittingMachine::INITIAL_BACKOFF);
        machine.admit(Timestamp(20_000), false).unwrap();
        let fenced = Anomaly::from_code(Code::new("rtdb.test/fenced", Kind::Conflict(ConflictKind::Fenced)), "fenced");
        assert!(matches!(machine.on_not_decided(Timestamp(21_000), &fenced), RetryAction::Wait(_)));
        assert_eq!(machine.standing(), Standing::InDoubt);
        let cancelled = machine.on_wait_cancelled();
        assert_eq!(cancelled.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        assert_eq!(cancelled.effect(), OutcomeEffect::MayHaveApplied);
    }

    #[test]
    fn an_undecided_end_keeps_its_reason_and_reports_the_outcome_unknown_only_after_a_lost_send() {
        let key = SubmissionKey::Session(client_key(&[4; 16], Timestamp(10_000_000)));
        let refusal = || Anomaly::from_code(public::ERASURE_BEHIND.named("rtdb.test/erasure-behind"), "behind");
        let mut machine = SubmittingMachine::new(key, Timestamp(0), None);
        let clean = machine.settle(refusal());
        assert_eq!((clean.effect(), clean.prior_use_unknown()), (OutcomeEffect::NotApplied, false));
        assert!(matches!(machine.on_in_doubt(Timestamp(0), &link_lost()), RetryAction::Wait(_)));
        let unknown = machine.settle(refusal());
        assert_eq!(unknown.code.detail, Some(public::ERASURE_BEHIND));
        assert_eq!(unknown.effect(), OutcomeEffect::MayHaveApplied);
        assert_eq!(unknown.retry(), rtdb_value::error::Retry::ResolveFirst);
    }

    #[tokio::test]
    async fn submitting_returns_cancelled_when_cancelled_before_send() {
        let clock = SteppingClock::new(0);
        let key = SubmissionKey::Session(client_key(&[1; 16], Timestamp(1_000_000)));
        let mut sub = Submitting::new(key, Timestamp(0), None, Tick::from_std(tokio::time::Instant::now().into_std()));
        let cancel = CancellationToken::new();
        cancel.cancel();
        let ended = sub.admit(&clock, &clock, &cancel).unwrap_err();
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::Cancelled));
        assert_eq!(ended.effect(), OutcomeEffect::NotApplied);
    }

    #[tokio::test]
    async fn cancellation_between_admission_and_first_poll_preserves_prior_standing() {
        let clock = SteppingClock::new(0);
        let key = SubmissionKey::Session(client_key(&[3; 16], Timestamp(1_000_000)));
        let mut sub = Submitting::new(key, Timestamp(0), None, Monotonic::now(&clock));
        let cancel = CancellationToken::new();
        sub.admit(&clock, &clock, &cancel).unwrap();
        cancel.cancel();
        let never = || -> std::future::Ready<Result<()>> { panic!("cancelled before writer handoff") };
        let clean = sub.send(&cancel, never).await.unwrap_err();
        assert_eq!(clean.kind, Kind::Interrupted(InterruptedKind::Cancelled));
        assert_eq!(sub.standing(), Standing::Clean);
        sub.unasked();
        let prior = sub.send(&cancel, never).await.unwrap_err();
        assert_eq!(prior.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
    }

    #[tokio::test]
    async fn dropping_the_send_only_arms_doubt_after_first_poll() {
        let clock = SteppingClock::new(0);
        let key = SubmissionKey::Session(client_key(&[4; 16], Timestamp(1_000_000)));
        let mut sub = Submitting::new(key, Timestamp(0), None, Monotonic::now(&clock));
        let cancel = CancellationToken::new();
        drop(sub.send(&cancel, std::future::pending::<Result<()>>));
        assert_eq!(sub.standing(), Standing::Clean);
        assert!(matches!(sub.send(&cancel, || std::future::ready(Ok(()))).await, Ok(Outcome::Decided(()))));
        assert_eq!(sub.standing(), Standing::Clean);
        {
            let mut outstanding = std::pin::pin!(sub.send(&cancel, std::future::pending::<Result<()>>));
            std::future::poll_fn(|cx| {
                assert!(outstanding.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            }).await;
        }
        assert_eq!(sub.standing(), Standing::InDoubt);
        assert!(matches!(sub.send(&cancel, || std::future::ready(Ok(()))).await, Ok(Outcome::Decided(()))));
        cancel.cancel();
        let ended = sub.admit(&clock, &clock, &cancel).unwrap_err();
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        assert_eq!(ended.effect(), OutcomeEffect::MayHaveApplied);
    }

    #[tokio::test]
    async fn an_uncertain_reply_arms_standing_before_the_caller_can_wait() {
        let clock = SteppingClock::new(0);
        let cancel = CancellationToken::new();
        let key = SubmissionKey::Session(client_key(&[5; 16], Timestamp(1_000_000)));
        let mut sub = Submitting::new(key, Timestamp(0), None, Monotonic::now(&clock));
        let refused = || std::future::ready(Err::<(), _>(overloaded(Duration::from_millis(10))));
        assert!(matches!(sub.send(&cancel, refused).await, Ok(Outcome::Transient(_))));
        assert_eq!(sub.standing(), Standing::Clean);

        let lost = || std::future::ready(Err::<(), _>(link_lost()));
        assert!(matches!(sub.send(&cancel, lost).await, Ok(Outcome::UnknownFate { evidence, .. }) if evidence == link_lost()));
        assert_eq!(sub.standing(), Standing::InDoubt);
        assert!(matches!(sub.send(&cancel, refused).await, Ok(Outcome::Transient(_))));
        let wait = Duration::from_millis(42);
        let settled = sub.settle(overloaded(wait));
        assert!(settled.prior_use_unknown());
        assert_eq!(settled.retry_after(), Some(wait));
        cancel.cancel();
        let stopped = sub.admit(&clock, &clock, &cancel).unwrap_err();
        assert_eq!(stopped.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
    }

    #[tokio::test]
    async fn a_cancel_while_a_send_is_outstanding_is_completion_unknown() {
        let key = SubmissionKey::Session(client_key(&[2; 16], Timestamp(1_000_000)));
        let mut sub = Submitting::new(key, Timestamp(0), None, Tick::from_std(tokio::time::Instant::now().into_std()));
        let cancel = CancellationToken::new();
        let outstanding = async {
            cancel.cancel();
            std::future::pending::<Result<()>>().await
        };
        let ended = sub.send(&cancel, || outstanding).await.unwrap_err();
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        assert_eq!(sub.standing(), Standing::InDoubt);
    }

    #[test]
    fn submitting_machine_256_seed_interleavings_always_terminate_and_preserve_invariants() {
        fn next_u64(state: &mut u64) -> u64 {
            *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = *state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        for seed in 0u64..256 {
            let mut rng = seed.wrapping_mul(0xD1B5_4A32_D192_ED03).wrapping_add(1);
            let start_us = 10_000_000i64 + (next_u64(&mut rng) % 1_000_000) as i64;
            let not_after_delta_ms = 5 + (next_u64(&mut rng) % 4_000);
            let not_after = Timestamp(start_us + (not_after_delta_ms as i64) * 1_000);
            let stmt_timeout = match next_u64(&mut rng) % 3 {
                0 => None,
                1 => Some(Duration::ZERO),
                _ => Some(Duration::from_millis(5 + (next_u64(&mut rng) % 4_000))),
            };
            let key = if seed % 2 == 0 {
                SubmissionKey::Client(client_key(format!("seed-{seed}").as_bytes(), not_after))
            } else {
                SubmissionKey::Session(client_key(&[((seed & 0xFF) as u8).max(1); 16], not_after))
            };

            let mut machine = SubmittingMachine::new(key, Timestamp(start_us), stmt_timeout);
            assert_eq!(machine.standing(), Standing::Clean);
            assert_eq!(machine.backoff(), SubmittingMachine::INITIAL_BACKOFF);
            assert!(machine.budget_end() <= not_after);

            let mut now = start_us;
            let mut expected_standing = Standing::Clean;
            let mut last_retry_after: Option<Duration> = None;
            let mut steps = 0usize;
            const MAX_STEPS: usize = 512;

            let terminal = loop {
                steps += 1;
                assert!(steps <= MAX_STEPS, "seed {seed}: infinite retry loop detected");

                let cancel_before_admit = (next_u64(&mut rng) % 40) == 0;
                if let Err(err) = machine.admit(Timestamp(now), cancel_before_admit) {
                    if cancel_before_admit {
                        match expected_standing {
                            Standing::Clean => {
                                assert_eq!(err.kind, Kind::Interrupted(InterruptedKind::Cancelled));
                                assert_eq!(err.effect(), OutcomeEffect::NotApplied);
                            }
                            Standing::InDoubt => {
                                assert_eq!(err.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
                                assert_eq!(err.effect(), OutcomeEffect::MayHaveApplied);
                                assert_eq!(err.retry_after(), last_retry_after);
                            }
                        }
                    } else {
                        assert!(Timestamp(now) >= machine.budget_end());
                        match expected_standing {
                            Standing::Clean => {
                                assert_eq!(err.kind, Kind::Interrupted(InterruptedKind::DeadlineExceeded));
                                assert_eq!(err.effect(), OutcomeEffect::NotApplied);
                            }
                            Standing::InDoubt => {
                                assert_eq!(err.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
                                assert_eq!(err.effect(), OutcomeEffect::MayHaveApplied);
                            }
                        }
                        assert_eq!(err.retry_after(), last_retry_after);
                    }
                    break err;
                }

                // Simulate wall time spent during send (1..=30ms).
                now += (1 + (next_u64(&mut rng) % 30) as i64) * 1_000;

                match next_u64(&mut rng) % 10 {
                    // Cancelled while send is outstanding -> InDoubt + CompletionUnknown.
                    0 => {
                        machine.standing.mark_uncertain();
                        let err = machine.finish_cancelled();
                        assert_eq!(machine.standing(), Standing::InDoubt);
                        assert_eq!(err.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
                        assert_eq!(err.effect(), OutcomeEffect::MayHaveApplied);
                        assert_eq!(err.retry_after(), last_retry_after);
                        break err;
                    }
                    // An unrecorded claim conflict decides nothing: the standing is kept, the next admit re-resolves.
                    1 | 2 => {
                        assert_eq!(machine.standing(), expected_standing);
                    }
                    // Not-decided reply -> standing kept + bounded wait, or the lapse its standing reports.
                    3 | 4 | 5 => {
                        let floor = if next_u64(&mut rng) % 2 == 0 {
                            Some(Duration::from_millis(1 + (next_u64(&mut rng) % 300)))
                        } else {
                            None
                        };
                        let reply = match floor {
                            Some(d) => overloaded(d),
                            None => Anomaly::from_code(
                                Code::new("rtdb.test/not-decided", Kind::Busy(BusyKind::Overloaded(Overload::Connections))),
                                "not decided",
                            ),
                        };
                        last_retry_after = floor;
                        let prev_backoff = machine.backoff();
                        let (lapsed, cancelled_kind, effect) = match expected_standing {
                            Standing::Clean => (InterruptedKind::DeadlineExceeded, InterruptedKind::Cancelled, OutcomeEffect::NotApplied),
                            Standing::InDoubt => (InterruptedKind::CompletionUnknown, InterruptedKind::CompletionUnknown, OutcomeEffect::MayHaveApplied),
                        };
                        match machine.on_not_decided(Timestamp(now), &reply) {
                            RetryAction::Stop(err) => {
                                assert_eq!(machine.standing(), expected_standing);
                                assert_eq!(err.kind, Kind::Interrupted(lapsed));
                                assert_eq!(err.effect(), effect);
                                assert_eq!(err.retry_after(), last_retry_after);
                                break err;
                            }
                            RetryAction::Wait(wait) => {
                                assert_eq!(machine.standing(), expected_standing);
                                assert!(wait >= prev_backoff);
                                if let Some(d) = floor {
                                    assert!(wait >= d);
                                }
                                assert!(now + (wait.as_micros() as i64) < machine.budget_end().0);
                                if next_u64(&mut rng) % 15 == 0 {
                                    let err = machine.on_wait_cancelled();
                                    assert_eq!(err.kind, Kind::Interrupted(cancelled_kind));
                                    assert_eq!(err.effect(), effect);
                                    break err;
                                }
                                now += wait.as_micros() as i64;
                                machine.on_wait_completed(wait);
                                assert_eq!(machine.backoff(), prev_backoff.saturating_mul(2).min(MAX_BACKOFF));
                            }
                        }
                    }
                    // In-doubt reply (lost link) -> InDoubt + bounded wait or CompletionUnknown.
                    _ => {
                        let floor = if next_u64(&mut rng) % 3 == 0 {
                            Some(Duration::from_millis(1 + (next_u64(&mut rng) % 200)))
                        } else {
                            None
                        };
                        let reply = match floor {
                            Some(d) => link_lost().with_retry_after(d),
                            None => link_lost(),
                        };
                        last_retry_after = floor;
                        expected_standing = Standing::InDoubt;
                        let prev_backoff = machine.backoff();
                        match machine.on_in_doubt(Timestamp(now), &reply) {
                            RetryAction::Stop(err) => {
                                assert_eq!(machine.standing(), Standing::InDoubt);
                                assert_eq!(err.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
                                assert_eq!(err.effect(), OutcomeEffect::MayHaveApplied);
                                assert_eq!(err.retry_after(), last_retry_after);
                                break err;
                            }
                            RetryAction::Wait(wait) => {
                                assert_eq!(machine.standing(), Standing::InDoubt);
                                assert!(wait >= prev_backoff);
                                assert!(now + (wait.as_micros() as i64) < machine.budget_end().0);
                                if next_u64(&mut rng) % 15 == 0 {
                                    let err = machine.on_wait_cancelled();
                                    assert_eq!(err.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
                                    assert_eq!(err.effect(), OutcomeEffect::MayHaveApplied);
                                    assert_eq!(err.retry_after(), last_retry_after);
                                    break err;
                                }
                                now += wait.as_micros() as i64;
                                machine.on_wait_completed(wait);
                                assert_eq!(machine.backoff(), prev_backoff.saturating_mul(2).min(MAX_BACKOFF));
                            }
                        }
                    }
                }
            };

            assert!(matches!(
                terminal.kind,
                Kind::Interrupted(
                    InterruptedKind::Cancelled
                        | InterruptedKind::DeadlineExceeded
                        | InterruptedKind::CompletionUnknown
                )
            ));
        }
    }

    /// A commit whose caller goes away after the request went out is in doubt, and one that never went out is not.
    #[tokio::test]
    async fn a_send_dropped_at_any_await_is_in_doubt_exactly_if_it_went_out() {
        let cancel = CancellationToken::new();
        let awaits = rtdb_effects::cancel::at_every_await(
            async || {
                let key = SubmissionKey::Session(client_key(&[6; 16], Timestamp(1_000_000)));
                let sub = Submitting::new(key, Timestamp(0), None, Tick::from_std(tokio::time::Instant::now().into_std()));
                (tokio::sync::Mutex::new(sub), std::cell::Cell::new(false))
            },
            async |(sub, went_out)| {
                let mut sub = sub.lock().await;
                sub.send(&cancel, || async {
                    went_out.set(true);
                    tokio::task::yield_now().await;
                    tokio::task::yield_now().await;
                    Ok(())
                }).await.is_ok()
            },
            async |(sub, went_out), cut| {
                let open = went_out.get() && cut.ended().is_none();
                assert_eq!(sub.into_inner().standing(), if open { Standing::InDoubt } else { Standing::Clean });
            },
        ).await;
        assert_eq!(awaits, 2);
    }
}
