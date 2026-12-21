//! Lift a selected adapter receipt through both validation steps, the
//! restore lookup and the real publication judge. The body decoder and
//! position-indexed restore lookup supply the two input projections.

use super::*;
use judge_step::ReceiptStep;
use retained::Retained;

verus! {

pub(super) struct Event<Body, Units> {
    pub(super) op: Operation<Body, Units>,
    pub(super) position: u64,
    pub(super) system_time: Timestamp,
    pub(super) lower: i64,
    pub(super) upper: i64,
}

impl<Body, Units> Event<Body, Units> {
    pub(super) open spec fn coordinate(self) -> Coordinate {
        Coordinate {
            system: self.system_time.0,
            lower: self.lower,
            upper: self.upper,
            erase: self.op is Erase,
        }
    }

    pub(super) open spec fn occupied(self) -> bool {
        self.op is Put || self.op is Redacted
    }

    pub(super) open spec fn presentation(&self) -> Option<ReceiptVersion<&Body>> {
        match &self.op {
            Operation::Put(cells) => Some(ReceiptVersion::Body {
                cells, position: self.position, system_time: self.system_time,
            }),
            Operation::Redacted => Some(ReceiptVersion::Redacted {
                position: self.position, system_time: self.system_time,
            }),
            _ => None,
        }
    }
}

pub(super) open spec fn coordinates<B, U>(rows: Seq<Event<B, U>>) -> Seq<Coordinate> {
    rows.map_values(|e: Event<B, U>| e.coordinate())
}

/// One winner feeds both observers. The ordinary document projection
/// cannot distinguish a redaction from absence. The receipt must.
pub(super) fn read<B, U>(
    rows: &[Event<B, U>], valid: i64, system: Option<i64>,
) -> (out: (Option<&B>, Option<ReceiptVersion<&B>>))
    ensures
        out.1 is Some <==> (exists|i: int|
            #[trigger] wins(coordinates(rows@), valid, system, i) && rows@[i].occupied()),
        out.0 is Some <==> (exists|i: int|
            #[trigger] wins(coordinates(rows@), valid, system, i) && rows@[i].op is Put),
        forall|i: int| #[trigger] wins(coordinates(rows@), valid, system, i)
            ==> out.1 == rows@[i].presentation(),
        out.1 matches Some(ReceiptVersion::Body { cells, .. }) ==> out.0 == Some(cells),
{
    let project = |event: &Event<B, U>| -> (coord: Coordinate)
        ensures coord == event.coordinate(),
    {
        Coordinate {
            system: event.system_time.0, lower: event.lower, upper: event.upper,
            erase: event.op.erases_history(),
        }
    };
    let ghost history = coordinates(rows@);
    let winner = select(rows, valid, system, project, Ghost(history));
    if let Some(event) = winner {
        let ghost i = choose|i: int| wins(history, valid, system, i);
        assert(event == &rows@[i]);
        let document = event.op.document();
        let answer = selected_receipt(&event.op, event.position, event.system_time);
        assert(answer == event.presentation());
        (document, answer)
    } else {
        (None, None)
    }
}

pub(super) struct Recorded<R> {
    pub(super) id: Vec<u8>,
    /// Opaque output of receipt_digest(column_namespace, column_key).
    pub(super) digest: [u8; 16],
    pub(super) column_key: Vec<u8>,
    pub(super) column_namespace: Option<[u8; 32]>,
    pub(super) key: Vec<u8>,
    pub(super) issuer: [u8; 16],
    pub(super) namespace: Option<[u8; 32]>,
    pub(super) position: u64,
    pub(super) time: Timestamp,
    pub(super) frameless: bool,
    pub(super) intent: Option<[u8; 32]>,
    pub(super) answer: R,
}

/// The selected database and physical namespace, including the path
/// of parent cuts. The stored body supplies its own issuer and key.
#[derive(Clone, Copy)]
pub(super) struct Scope<'a> {
    pub(super) anchor: place::Place,
    pub(super) local: [u8; 16],
    pub(super) ancestors: &'a [ancestry::Ancestor],
    pub(super) namespace: Option<[u8; 32]>,
}

impl<'a> Scope<'a> {
    pub(super) open spec fn identifies<R>(self, key: Seq<u8>, body: Recorded<R>) -> bool {
        &&& body.id@ == address::wire(body.digest, self.anchor)
        &&& body.column_key@ == key
        &&& body.column_namespace == self.namespace
        &&& body.key@ == key
        &&& body.namespace == self.namespace
        &&& self.local == body.issuer || ancestry::inherited(self.ancestors@, body.issuer, body.position)
    }

    fn accepts<R>(self, key: &[u8], body: &Recorded<R>) -> (ok: bool)
        ensures ok == self.identifies(key@, *body),
    {
        let Some(place) = address::decode(body.digest, body.id.as_slice()) else { return false; };
        retained::same_row(self.anchor, key, self.namespace, place, body.column_key.as_slice(), body.column_namespace)
            && retained::same_slot(key, self.namespace, body.key.as_slice(), body.namespace)
            && ancestry::Ancestor::contains_origin(self.ancestors, self.local, body.issuer, body.position)
    }
}

pub(super) enum Invalid {
    Checkpoint,
    Identity,
    Origin,
}

pub(super) open spec fn expected<'a, R>(
    version: Option<ReceiptVersion<&'a Recorded<R>>>, intent: [u8; 32],
    mask: spec_fn(u64) -> bool, scope: Scope<'_>, key: Seq<u8>,
) -> Result<ReceiptStep<&'a R>, Invalid> {
    match version {
        None => Ok(ReceiptStep::Proceed),
        Some(ReceiptVersion::Redacted { position, .. }) =>
            Ok(ReceiptStep::RetryUnverifiable { position }),
        Some(ReceiptVersion::Body { cells, position, system_time }) =>
            if !scope.identifies(key, *cells) {
                Err(Invalid::Identity)
            } else if cells.position != position || cells.time != system_time {
                Err(Invalid::Origin)
            } else if mask(cells.position) {
                Ok(ReceiptStep::RetryUnverifiable { position })
            } else if cells.intent == Some(intent) {
                Ok(ReceiptStep::Replay(&cells.answer))
            } else {
                Ok(ReceiptStep::KeyConflict)
            },
    }
}

pub(super) open spec fn expected_at<'a, R>(
    version: Option<ReceiptVersion<&'a Recorded<R>>>, intent: [u8; 32],
    key_horizon: Option<Timestamp>, expiry: spec_fn(Timestamp) -> Option<Timestamp>,
    mask: spec_fn(u64) -> bool, scope: Scope<'_>, key: Seq<u8>,
) -> Result<ReceiptStep<&'a R>, Invalid> {
    let answer = expected(version, intent, mask, scope, key);
    let expired = match version {
        None => false,
        Some(ReceiptVersion::Body { system_time, .. }) => expiry(system_time) is Some,
        Some(ReceiptVersion::Redacted { system_time, .. }) => expiry(system_time) is Some,
    };
    if answer is Ok && key_horizon is None && expired {
        Ok(ReceiptStep::KeyExpired)
    } else {
        answer
    }
}

pub(super) open spec fn projects<G: Fn(Timestamp) -> Option<Timestamp>>(
    expire: G, expiry: spec_fn(Timestamp) -> Option<Timestamp>,
) -> bool {
    &&& forall|t: Timestamp| #[trigger] call_requires(expire, (t,))
    &&& forall|t: Timestamp, end: Option<Timestamp>| #[trigger] call_ensures(expire, (t,), end)
        ==> end == expiry(t)
}

pub(super) open spec fn observes<M: Fn(u64) -> bool>(
    lookup: M, mask: spec_fn(u64) -> bool,
) -> bool {
    &&& forall|p: u64| #[trigger] call_requires(lookup, (p,))
    &&& forall|p: u64, yes: bool| #[trigger] call_ensures(lookup, (p,), yes) ==> yes == mask(p)
}

/// No comparison can turn an identity or origin failure into a vacancy.
/// The returned reference is the original recorded answer, including a
/// refusal. A redaction or an undo cannot supply that reference.
fn deliver<'a, R, G: Fn(Timestamp) -> Option<Timestamp>, M: Fn(u64) -> bool>(
    version: Option<ReceiptVersion<&'a Recorded<R>>>, intent: [u8; 32],
    key_horizon: Option<Timestamp>, expire: G, Ghost(expiry): Ghost<spec_fn(Timestamp) -> Option<Timestamp>>,
    lookup: M, Ghost(mask): Ghost<spec_fn(u64) -> bool>, scope: Scope<'_>, key: &[u8],
) -> (out: Result<ReceiptStep<&'a R>, Invalid>)
    requires projects(expire, expiry), observes(lookup, mask),
    ensures out == expected_at(version, intent, key_horizon, expiry, mask, scope, key@),
{
    let decode = |row: &'a Recorded<R>| -> (out: Result<&'a Recorded<R>, Invalid>)
        ensures out == if scope.identifies(key@, *row) { Ok(row) } else { Err(Invalid::Identity) },
    {
        if scope.accepts(key, row) { Ok(row) } else { Err(Invalid::Identity) }
    };
    let raw = retained::from_read(version, decode)?;
    assert(version matches Some(ReceiptVersion::Body { cells, position, system_time }) ==>
        scope.identifies(key@, *cells) && raw == Some(Retained::Body((cells, position, system_time))));
    let checked = match raw {
        None => None,
        Some(row) => {
            let origin = |item: (&'a Recorded<R>, u64, Timestamp)| -> (out: Result<&'a Recorded<R>, Invalid>)
                ensures out == if item.0.position == item.1 && item.0.time == item.2 {
                    Ok(item.0)
                } else {
                    Err(Invalid::Origin)
                },
            {
                let (body, position, time) = item;
                if !retained::origin_matches(!body.frameless, body.frameless, (body.position, body.time), (position, time)) {
                    return Err(Invalid::Origin);
                }
                Ok(body)
            };
            let decoded = row.try_map(origin)?;
            assert(row matches Retained::Body((cells, position, system_time)) ==>
                cells.position == position && cells.time == system_time && decoded == Retained::Body(cells));
            let undo = |body: &&'a Recorded<R>| -> (mark: (bool, u64, Timestamp))
                ensures mark == (mask(body.position), body.position, body.time),
            {
                (lookup(body.position), body.position, body.time)
            };
            let masked = decoded.after_restore(undo);
            assert(decoded matches Retained::Body(cells) ==> masked == if mask(cells.position) {
                Retained::Redacted { position: cells.position, system_time: cells.time }
            } else { decoded });
            let recorded = |body: &&'a Recorded<R>| -> (out: Timestamp)
                ensures out == body.time,
            {
                body.time
            };
            let current = masked.at_deadline(key_horizon, recorded, expire);
            assert(masked matches Retained::Body(body) ==> current == if key_horizon is Some {
                masked
            } else {
                match expiry(body.time) { Some(horizon) => Retained::Expired { horizon }, None => masked }
            });
            assert(masked matches Retained::Redacted { system_time, .. } ==> current == if key_horizon is Some {
                masked
            } else {
                match expiry(system_time) { Some(horizon) => Retained::Expired { horizon }, None => masked }
            });
            Some(current)
        }
    };
    let borrowed = match &checked {
        None => None,
        Some(row) => Some(row.as_ref()),
    };
    let project = |body: &&'a Recorded<R>| -> (pair: (Option<[u8; 32]>, &'a R))
        ensures pair == (body.intent, &body.answer),
    {
        (body.intent, &body.answer)
    };
    proof {
        if let Some(Retained::Body(body)) = &borrowed {
            if let Some(bytes) = body.intent {
                if judge_step::agrees(body.intent, intent) {
                    assert(bytes =~= intent);
                }
            }
            assert(judge_step::agrees(body.intent, intent) == (body.intent == Some(intent)));
        }
    }
    let result = retained::publication(borrowed, intent, project);
    assert(borrowed matches Some(Retained::Body(body)) ==> result == if body.intent == Some(intent) {
        ReceiptStep::Replay(&body.answer)
    } else { ReceiptStep::KeyConflict });
    Ok(result)
}

pub(super) fn retry_at<'a, R, U, G: Fn(Timestamp) -> Option<Timestamp>, M: Fn(u64) -> bool>(
    history: &'a [Event<Recorded<R>, U>], valid: i64, system: Option<i64>, intent: [u8; 32],
    key_horizon: Option<Timestamp>, expire: G, Ghost(expiry): Ghost<spec_fn(Timestamp) -> Option<Timestamp>>,
    lookup: M, Ghost(mask): Ghost<spec_fn(u64) -> bool>, scope: Scope<'_>, key: &[u8],
) -> (out: Result<ReceiptStep<&'a R>, Invalid>)
    requires projects(expire, expiry), observes(lookup, mask),
    ensures
        (out == Ok(ReceiptStep::Proceed)) <==> !(exists|i: int|
            #[trigger] wins(coordinates(history@), valid, system, i) && history@[i].occupied()),
        forall|i: int| #[trigger] wins(coordinates(history@), valid, system, i) ==>
            out == expected_at(history@[i].presentation(), intent, key_horizon, expiry, mask, scope, key@),
{
    let (_, version) = read(history, valid, system);
    deliver(version, intent, key_horizon, expire, Ghost(expiry), lookup, Ghost(mask), scope, key)
}

} // verus!
