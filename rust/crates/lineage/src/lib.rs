//! The name lifecycle (SPEC §5.7 to §5.9 and §5.12; OD-SP9; R5; R7; T7; T13),
//! as pure functions over the P4 name item.
//!
//! A name item (`name#<name>`, [`NameItem`]) is the only authority over which
//! incarnation a name means. Its states and legal transitions are
//! `rtdb_directory::names`; this crate decides the next step. Every
//! multi-step operation first writes its whole intent as a name state,
//! `Creating`, `Dropping`, `Restoring` or `Moving`, and in the same atomic
//! batch arms the lifecycle due item of the incarnation whose fate it decides
//! (`names::begin`). Every later step is idempotent and chosen by [`plan`]
//! from the name item, read consistently, and fresh log observations alone,
//! so the original request and a fired due item run the same code and finish
//! each other's work. The last step writes the final state and clears the
//! item in one batch (`names::finish`).
//!
//! The laws this crate carries:
//! - **T7.** At most one incarnation a name mentions is current and un-ended.
//!   [`may_end`] admits `end` only for an incarnation the name names as
//!   `Dropping` or `Restoring.from`, or no longer serves at all (R5).
//! - **T13.** `Live(inc)` is written only from `Creating(inc)`, and a create's
//!   orphan abort moves the name out of `Creating(inc)` before anything ends
//!   `inc`. A slow creator loses the compare-and-set and reports failure.
//! - **Genesis before binding.** An incarnation id is the stream id of its
//!   genesis ([`Inc`]), so a name is never bound to a log nobody created, and
//!   an unbound genesis is unreachable because ids are never reused.

use rtdb_directory::{Incarnation, NameItem, NameState, Position};
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

pub type Digest = [u8; 32];

/// One incarnation of a name: one virtual log, named by the stream id of its
/// first genesis. Never reused, so a stale reference can only end in `Gone`.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct Inc(pub Uuid);

impl Inc {
    pub fn from_stream(stream: u128) -> Self {
        Self(Uuid::from_u128(stream))
    }

    pub fn stream(self) -> u128 {
        self.0.as_u128()
    }

    /// The simple hex form: catalog names and `rank` keys.
    pub fn hex(self) -> String {
        self.0.simple().to_string()
    }
}

impl std::fmt::Display for Inc {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.simple().fmt(formatter)
    }
}

impl From<Incarnation> for Inc {
    fn from(inc: Incarnation) -> Self {
        Self(inc.0)
    }
}

impl From<Inc> for Incarnation {
    fn from(inc: Inc) -> Self {
        Self(inc.0)
    }
}

pub fn validate_deployment_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 255 || name.chars().any(char::is_control) || name.contains('#') {
        return Err(Anomaly::incorrect("rtdb.multi/configuration", "Invalid deployment name"));
    }
    Ok(())
}

/// The genesis nonce of a restore's successor: a function of the restore's
/// intent alone, so any driver of `Restoring{from, to, cut}` rebuilds the same
/// genesis, and so the same `to`. `attempt` is the length of the name's
/// lineage when the intent was written. A finished restore retires `from`, so
/// `from` is never restored again; a reverted restore retires `to` into the
/// lineage, so the next attempt from `from` derives another successor.
pub fn restore_nonce(from: Incarnation, cut: Position, attempt: usize) -> u128 {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.lineage/restore\0");
    digest.update(from.0.as_bytes());
    digest.update(cut.to_be_bytes());
    digest.update((attempt as u64).to_be_bytes());
    let digest = digest.finalize();
    let mut nonce = [0; 16];
    nonce.copy_from_slice(&digest[..16]);
    u128::from_be_bytes(nonce)
}

/// The genesis nonce of a create or fork child: fresh. A create's genesis is
/// only ever made by the request that chose it; a fired lifecycle item binds
/// or aborts, never creates (SPEC §5.7).
pub fn fresh_nonce() -> u128 {
    Uuid::new_v4().as_u128()
}

/// R5's precondition for `end` on `inc`, read from the name item with a
/// consistent read immediately before the call: the name names `inc` as
/// `Dropping` or `Restoring.from`, or no longer serves it at all (an aborted
/// create, a superseded or lost incarnation, or one the name never bound).
pub fn may_end(item: Option<&NameItem>, inc: Incarnation) -> bool {
    let Some(item) = item else { return true };
    match &item.state {
        NameState::Dropping { inc: dropping } => *dropping == inc,
        NameState::Restoring { from, to, .. } => *from == inc || *to != inc,
        NameState::Creating { inc: current, .. } | NameState::Live { inc: current } | NameState::Moving { inc: current, .. } => {
            *current != inc
        }
        NameState::Dropped => true,
    }
}

/// What a log looks like to the lifecycle: P1 `head_lin`, or its refusal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Log {
    /// `NotFound`: no genesis with this id was ever created.
    Absent,
    /// Created and not ended; `pool` is the pool of its `writer_scope`.
    Open { pool: String },
    /// `Unauthorized`: the log no longer admits the observer's pool, so a
    /// Writer `extend` moved it elsewhere (SPEC §5.12).
    Elsewhere,
    Ended,
    /// No quorum answered. A lost log stays here until its keepers return.
    Unknown,
}

/// Who runs the plan: the request that wrote the intent, or the lifecycle due
/// item firing because that request did not finish within `T_lifecycle`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Driver {
    Request,
    Deadline,
}

/// The observations a step needs, made after the name item was read.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Seen {
    /// The log of the incarnation the lifecycle item is armed for.
    pub subject: Log,
    /// For `Restoring`, the log of `to`; otherwise `Absent`.
    pub successor: Log,
}

/// The name transition that ends an operation, applied with
/// `names::finish` so the lifecycle item is cleared in the same batch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Finish {
    /// `Creating(inc) → Live(inc)`. The only way into `Live` from a create (T13).
    Bind,
    /// `Creating(inc) → Dropped`: the orphan abort. Only after it applied may
    /// anything end `inc` (T13).
    Abort,
    /// `Dropping(inc) → Dropped`, after `inc` ended.
    Dropped,
    /// `Restoring{from, to} → Live(to)`.
    Restored,
    /// `Restoring{from, to} → Live(from)`: the restore's abort, taken only
    /// before `end(from)` and only when `to`'s basis cannot be pinned. It
    /// retires `to`, which never got a genesis.
    Reverted,
    /// `Moving{inc, A, B} → Live(inc)` in `B`.
    Moved,
}

impl Finish {
    /// The next name item, checked against T7 and T13 by the directory.
    pub fn apply(self, item: &NameItem) -> Result<NameItem> {
        match self {
            Self::Bind => item.bind(),
            Self::Abort => item.abort(),
            Self::Dropped => item.dropped(),
            Self::Restored => item.restored(),
            Self::Reverted => item.reverted(),
            Self::Moved => item.moved(),
        }
    }

    /// Whether the transition retires an incarnation, whose disposal is then
    /// armed in the same batch (SPEC §5.8 step 3).
    pub fn retires(self) -> bool {
        matches!(self, Self::Abort | Self::Dropped | Self::Restored | Self::Reverted)
    }
}

/// The next idempotent step of a lifecycle operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Step {
    /// Create the genesis of `inc` (idempotent until it ends). Only the
    /// request that chose the genesis does this. A fork child's recorded
    /// basis is pinned on its parent first.
    Genesis { inc: Incarnation },
    /// Through `from`'s holder: `fork(to, basis.at)` (idempotent per child),
    /// checked against the basis the intent recorded, arm the child's
    /// `detach`, then create `to`'s genesis from its [`restore_nonce`]
    /// (SPEC §5.9 step 2).
    Successor { from: Incarnation, to: Incarnation, cut: Position },
    /// Compare-and-set the name item and clear its lifecycle item.
    Finish(Finish),
    /// Through `inc`'s holder: close the view, then `end(dispose = true)`, the
    /// final grant of the incarnation (SPEC §5.8 step 2). Admitted by [`may_end`].
    End { inc: Incarnation },
    /// Through `inc`'s holder: `extend` with the writer scope moved to
    /// `to_pool`, close the view, then `release(None)` (SPEC §5.12 step 2).
    Extend { inc: Incarnation, to_pool: String },
    /// An observation was unavailable, or a step must wait: the item stays
    /// armed and fires again.
    Wait,
    /// Nothing is left for this item: clear it.
    Done,
}

/// The next step for the lifecycle item armed for `subject`, from the name
/// item as read with a consistent read and the logs as just observed.
pub fn plan(item: Option<&NameItem>, subject: Incarnation, driver: Driver, seen: &Seen) -> Step {
    let Some(item) = item else { return retired(subject, seen) };
    match &item.state {
        NameState::Creating { inc, .. } if *inc == subject => match (&seen.subject, driver) {
            (Log::Open { .. } | Log::Elsewhere, _) => Step::Finish(Finish::Bind),
            (Log::Absent, Driver::Request) => Step::Genesis { inc: *inc },
            (Log::Absent | Log::Ended, _) => Step::Finish(Finish::Abort),
            (Log::Unknown, _) => Step::Wait,
        },
        NameState::Live { inc } if *inc == subject => Step::Done,
        NameState::Dropping { inc } if *inc == subject => match seen.subject {
            Log::Ended | Log::Absent => Step::Finish(Finish::Dropped),
            Log::Open { .. } | Log::Elsewhere | Log::Unknown => Step::End { inc: *inc },
        },
        // The intent determines the successor's genesis, so any driver may
        // finish a restore. Its only abort is `Finish::Reverted`, which the
        // driver takes when the `Successor` step's pin is refused: before
        // `end(from)`, the one step that commits the restore.
        NameState::Restoring { from, to, cut, lost, .. } if *from == subject => match (&seen.successor, lost) {
            (Log::Absent, None) => Step::Successor { from: *from, to: *to, cut: *cut },
            // A salvage's successor is built by the owner's salvage, before the intent.
            (Log::Absent, Some(_)) | (Log::Unknown | Log::Ended | Log::Elsewhere, _) => Step::Wait,
            (Log::Open { .. }, _) => match (&seen.subject, lost) {
                (Log::Ended | Log::Absent, _) => Step::Finish(Finish::Restored),
                // Declared loss: the end on `from` is best effort, because a
                // log with no majority cannot accept it (SPEC §5.9).
                (Log::Unknown | Log::Elsewhere, Some(_)) => Step::Finish(Finish::Restored),
                (Log::Open { .. }, _) | (Log::Unknown | Log::Elsewhere, None) => Step::End { inc: *from },
            },
        },
        NameState::Moving { inc, to_pool, .. } if *inc == subject => match &seen.subject {
            Log::Open { pool } if pool.as_str() == to_pool.as_str() => Step::Finish(Finish::Moved),
            Log::Elsewhere => Step::Finish(Finish::Moved),
            Log::Open { .. } => Step::Extend { inc: *inc, to_pool: to_pool.to_string() },
            // Only a drop ends a live incarnation, and a drop starts from `Live`.
            Log::Unknown | Log::Absent | Log::Ended => Step::Wait,
        },
        _ => retired(subject, seen),
    }
}

/// `subject` is not, or is no longer, what the name serves: end it if it may
/// still be open (an aborted create's late genesis). Its disposal is the
/// `dispose` item the retiring transition armed.
fn retired(subject: Incarnation, seen: &Seen) -> Step {
    match seen.subject {
        Log::Open { .. } => Step::End { inc: subject },
        Log::Unknown => Step::Wait,
        Log::Ended | Log::Absent | Log::Elsewhere => Step::Done,
    }
}
