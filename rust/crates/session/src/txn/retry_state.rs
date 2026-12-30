//! The identity, deadline and retry standing that survive a submission attempt.

use std::time::Duration;

use rtdb_domain::retry_identity::{BoundedIdentity, RetryIdentity};
use rtdb_value::{outcome::Standing, timestamp::Timestamp};

use super::{SubmissionKey, Tick, budget, client_step, key_step, undecided};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use rtdb_domain::retry_identity::deadline;

/// Client-chosen retry key for a read-write transaction: a validated [`BoundedIdentity`] whose horizon no separate
/// field can change. The client sends the same identity for every retry of one logical transaction, and never mints
/// another key for one whose outcome is unknown.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct ClientKey {
    pub(super) identity: BoundedIdentity,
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
    pub(super) fn from_decoded<E>(decoded: std::result::Result<RetryIdentity, E>) -> std::result::Result<Self, Option<E>> {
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

/// Which submission a ledger key belongs to, so equal client bytes never name another kind's decision.
#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum KeyKind {
    Client = 0,
    Session = 1,
    Native = 2,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SubmissionKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        SubmissionKey::Client(key) => *out.0 == key && out.1 == KeyKind::Client,
        SubmissionKey::Session(key) => *out.0 == key && out.1 == KeyKind::Session,
    }))]
    pub(super) fn ledger_parts(&self) -> (&ClientKey, KeyKind) {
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
    pub(super) fn initial_budget(&self, now: Timestamp, timeout: Option<u128>) -> budget::Budget {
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

/// Pure sans-IO state machine governing one write submission's retry standing, backoff, and budget termination.
///
/// Contains zero `.await` points or runtime handles: every transition takes explicit `(now, cancelled)` or reply
/// inputs and returns a synchronous verdict. [`Submitting`] wraps this machine with thin async I/O.
#[derive(Clone, Debug)]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub struct SubmittingMachine {
    pub(super) key: SubmissionKey,
    pub(super) budget: budget::Budget,
    pub(super) standing: Standing,
    pub(super) last_retry_after: Option<Duration>,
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

/// Call-local passive transient owned by the commit call on the frontend's task (Pass N §3.1, N-6).
///
/// Its owner sends one request at a time under the one [`SubmissionKey`]: [`Self::admit`] before each send,
/// [`Self::send`] around it, and [`Self::not_decided`] or [`Self::in_doubt`] after a reply that decided nothing. Every
/// wait stays within `budget_end = min(statement deadline, not_after)`; no task, timer or queue outlives the call, and
/// the key never reaches `TxnState`, the image or a reply. The loop ends undecided in one `Interrupted` leaf:
/// `Cancelled` or `DeadlineExceeded` from `Clean`, `CompletionUnknown` once any send's fate was unknown. Any other
/// undecided end passes through [`Self::settle`].
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub struct Submitting<Sample = Tick> {
    pub(super) machine: SubmittingMachine,
    pub(super) sampled: Sample,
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
