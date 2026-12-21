//! Occupancy must survive decoding, projection and comparison. A
//! redacted receipt exposes no body and still prevents a fresh decision.

#![allow(unexpected_cfgs)]

use rtdb_fold_persisted::persisted::ReceiptVersion;
use rtdb_typed::judge::judge_step::{ReceiptState, ReceiptStep, decide_receipt};
use rtdb_value::id::Place;
use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use {rtdb_typed::judge::judge_step::agrees, vstd::prelude::*};

/// A retained receipt row as a reader finds it. A redacted row still
/// occupies its key but discloses no outcome, fingerprint or branch.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug))]
pub(crate) enum Retained<T> {
    Body(T),
    Redacted { position: u64, system_time: Timestamp },
    /// A bounded key may expire before its row is read. An expired
    /// adapter answer likewise carries its armed deadline.
    Expired { horizon: Timestamp },
}

impl<T> Retained<T> {
    /// Only a perpetual key's answer follows the configured retention.
    /// A redaction keeps the original clock and prior expiry is final.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            self matches Self::Body(b) ==> call_requires(recorded, (&b,)),
            forall|t: Timestamp| #[trigger] call_requires(expired, (t,)),
        ensures
            key_horizon is Some || self is Expired ==> out == self,
            self matches Self::Body(b) ==> key_horizon is None ==>
                exists|time: Timestamp, end: Option<Timestamp>|
                    call_ensures(recorded, (&b,), time)
                    && #[trigger] call_ensures(expired, (time,), end)
                    && out == match end { Some(horizon) => Self::Expired { horizon }, None => self },
            self matches Self::Redacted { system_time, .. } ==> key_horizon is None ==>
                exists|end: Option<Timestamp>| #[trigger] call_ensures(expired, (system_time,), end)
                    && out == match end { Some(horizon) => Self::Expired { horizon }, None => self },
    ))]
    pub(super) fn at_deadline<F: Fn(&T) -> Timestamp, G: Fn(Timestamp) -> Option<Timestamp>>(
        self, key_horizon: Option<Timestamp>, recorded: F, expired: G,
    ) -> Self {
        if key_horizon.is_some() { return self; }
        let time = match &self {
            Self::Expired { .. } => return self,
            Self::Body(body) => recorded(body),
            Self::Redacted { system_time, .. } => *system_time,
        };
        match expired(time) {
            Some(horizon) => Self::Expired { horizon },
            None => self,
        }
    }

    /// An in-place restore removes the answer while keeping the original
    /// recording coordinates. Prior redactions and expirations are final.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self matches Self::Body(b) ==> call_requires(undo, (&b,)),
        ensures
            self matches Self::Body(b) ==>
                exists|mark: (bool, u64, Timestamp)| #[trigger] call_ensures(undo, (&b,), mark)
                    && out == if mark.0 { Self::Redacted { position: mark.1, system_time: mark.2 } }
                              else { Self::Body(b) },
            !(self is Body) ==> out == self,
    ))]
    pub(super) fn after_restore<F: Fn(&T) -> (bool, u64, Timestamp)>(self, undo: F) -> Self {
        if let Self::Body(body) = &self {
            let (undone, position, system_time) = undo(body);
            if undone { return Self::Redacted { position, system_time }; }
        }
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self matches Self::Body(b) ==> out == Retained::Body(b),
            self matches Self::Redacted { position, system_time } ==>
                out == (Retained::Redacted { position: *position, system_time: *system_time }),
            self matches Self::Expired { horizon } ==> out == (Retained::Expired { horizon: *horizon }),
    ))]
    pub(crate) fn as_ref(&self) -> Retained<&T> {
        match self {
            Self::Body(body) => Retained::Body(body),
            Self::Redacted { position, system_time } => Retained::Redacted { position: *position, system_time: *system_time },
            Self::Expired { horizon } => Retained::Expired { horizon: *horizon },
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self matches Self::Body(b) ==> call_requires(f, (b,)),
        ensures
            self matches Self::Body(b) ==> match out {
                Ok(Retained::Body(value)) => call_ensures(f, (b,), Ok(value)),
                Err(error) => call_ensures(f, (b,), Err(error)),
                _ => false,
            },
            self matches Self::Redacted { position, system_time } ==>
                out == Ok(Retained::Redacted { position, system_time }),
            self matches Self::Expired { horizon } ==> out == Ok(Retained::Expired { horizon }),
    ))]
    pub(super) fn try_map<U, E, F: Fn(T) -> Result<U, E>>(self, f: F) -> Result<Retained<U>, E> {
        Ok(match self {
            Self::Body(body) => Retained::Body(f(body)?),
            Self::Redacted { position, system_time } => Retained::Redacted { position, system_time },
            Self::Expired { horizon } => Retained::Expired { horizon },
        })
    }
}

/// Both key words include the lifetime class and the whole supplied
/// payload. An absent namespace is distinct from every named namespace.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key@ == recorded@ && namespace == owner),
))]
pub(super) fn same_slot(
    key: &[u8], namespace: Option<[u8; 32]>, recorded: &[u8], owner: Option<[u8; 32]>,
) -> bool {
    let same = key == recorded;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(key@ =~= recorded@); } }
    same && namespace == owner
}

/// The physical row must be at the requested anchor and reproduce
/// the complete retry slot in its own columns, even for equal digests.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (anchor == place && key@ == recorded@ && namespace == owner),
))]
pub(super) fn same_row(
    anchor: Place, key: &[u8], namespace: Option<[u8; 32]>,
    place: Place, recorded: &[u8], owner: Option<[u8; 32]>,
) -> bool {
    anchor == place && same_slot(key, namespace, recorded, owner)
}

/// Direct adapter evidence, including a frameless refusal, must have
/// been written at the selected event itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((adapter || frameless) ==> (body == event)),
))]
pub(super) fn origin_matches(
    adapter: bool, frameless: bool, body: (u64, Timestamp), event: (u64, Timestamp),
) -> bool {
    !(adapter || frameless) || (body.0 == event.0 && body.1.0 == event.1.0)
}

/// Decode only a present body, retaining its original coordinates.
/// The caller checks the full anchor, namespace and identity in the body.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires row matches Some(ReceiptVersion::Body { cells, .. }) ==> call_requires(decode, (cells,)),
    ensures
        (out == Ok(None)) <==> (row is None),
        row matches Some(ReceiptVersion::Redacted { position, system_time }) ==>
            out == Ok(Some(Retained::Redacted { position, system_time })),
        row matches Some(ReceiptVersion::Body { cells, position, system_time }) ==> match out {
            Ok(Some(Retained::Body((body, p, time)))) =>
                p == position && time == system_time && call_ensures(decode, (cells,), Ok(body)),
            Err(error) => call_ensures(decode, (cells,), Err(error)),
            _ => false,
        },
))]
pub(crate) fn from_read<B, T, E, F: Fn(B) -> Result<T, E>>(
    row: Option<ReceiptVersion<B>>, decode: F,
) -> Result<Option<Retained<(T, u64, Timestamp)>>, E> {
    match row {
        None => Ok(None),
        Some(ReceiptVersion::Redacted { position, system_time }) => Ok(Some(Retained::Redacted { position, system_time })),
        Some(ReceiptVersion::Body { cells, position, system_time }) =>
            Ok(Some(Retained::Body((decode(cells)?, position, system_time)))),
    }
}

/// The matched intent and the answer both come from one retained value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires row matches Some(Retained::Body(b)) ==> call_requires(project, (b,)),
    ensures
        out is Proceed <==> row is None,
        out is KeyExpired <==> (row matches Some(Retained::Expired { .. })),
        row matches Some(Retained::Redacted { position, .. }) ==>
            out == (ReceiptStep::RetryUnverifiable { position }),
        row matches Some(Retained::Body(b)) ==>
            exists|pair: (Option<[u8; 32]>, R)| #[trigger] call_ensures(project, (b,), pair)
                && out == if agrees(pair.0, intent) { ReceiptStep::Replay(pair.1) } else { ReceiptStep::KeyConflict },
))]
pub(super) fn publication<T, R, F: Fn(T) -> (Option<[u8; 32]>, R)>(
    row: Option<Retained<T>>, intent: [u8; 32], project: F,
) -> ReceiptStep<R> {
    decide_receipt(match row {
        None => ReceiptState::Absent,
        Some(Retained::Body(stored)) => {
            let (retained, recorded) = project(stored);
            ReceiptState::Comparable { retained, requested: intent, recorded }
        }
        Some(Retained::Redacted { position, .. }) => ReceiptState::Redacted { position },
        Some(Retained::Expired { .. }) => ReceiptState::Expired,
    })
}
