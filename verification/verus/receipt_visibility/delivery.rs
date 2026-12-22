//! Lift a selected adapter receipt through both validation steps, the
//! canonical receipt origin and publication judge. The answer after
//! that origin and the restore lookup supply the remaining projections.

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
    pub(super) wire: Vec<u8>,
    /// Only the bytes after the origin are interpreted by the answer decoder.
    pub(super) answer_wire: Vec<u8>,
    pub(super) frameless: bool,
    pub(super) answer: R,
}

struct Opened<'a, R> {
    fields: body::Fields,
    position: u64,
    time: Timestamp,
    frameless: bool,
    answer: &'a R,
}

impl<R> Recorded<R> {
    pub(super) open spec fn origin(&self) -> recorded::Stamp {
        recorded::parse(body::parse(self.wire@).unwrap().0).unwrap().0
    }

    spec fn opened(&self) -> Opened<'_, R> {
        Opened {
            fields: body::parse(self.wire@).unwrap().1,
            position: self.origin().position, time: Timestamp(self.origin().time), frameless: self.frameless,
            answer: &self.answer,
        }
    }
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
        let stamp = body.origin();
        &&& body.id@ == address::wire(body.digest, self.anchor)
        &&& body.column_key@ == key
        &&& body.column_namespace == self.namespace
        &&& stamp.key == key
        &&& body::parse(body.wire@) matches Some((payload, fields)) &&
            recorded::parse(payload) == Some((stamp, body.answer_wire@)) && fields.namespace == self.namespace
        &&& self.local == stamp.database || ancestry::inherited(self.ancestors@, stamp.database, stamp.position)
    }

    fn accepts<'b, R>(self, key: &[u8], body: &'b Recorded<R>) -> (out: Option<Opened<'b, R>>)
        ensures out == if self.identifies(key@, *body) { Some(body.opened()) } else { None },
    {
        let place = address::decode(body.digest, body.id.as_slice())?;
        if !retained::same_row(self.anchor, key, self.namespace, place, body.column_key.as_slice(), body.column_namespace) {
            return None;
        }
        // The aligned owner refuses all critical extensions.
        proof { body::first_tag(body.wire@); }
        let ordinary = framing::aligned(body.wire.as_slice())?;
        let (payload, fields) = body::decode(ordinary)?;
        let (origin, answer) = recorded::Origin::split(payload)?;
        let known = answer == body.answer_wire.as_slice();
        proof { if known { assert(answer@ =~= body.answer_wire@); } }
        if !known || !retained::same_slot(key, self.namespace, origin.key, fields.namespace)
            || !ancestry::Ancestor::contains_origin(self.ancestors, self.local, origin.database, origin.position) {
            return None;
        }
        Some(Opened {
            fields, position: origin.position, time: Timestamp(origin.time), frameless: body.frameless,
            answer: &body.answer,
        })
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
            } else if cells.origin().position != position || Timestamp(cells.origin().time) != system_time {
                Err(Invalid::Origin)
            } else if mask(cells.origin().position) {
                Ok(ReceiptStep::RetryUnverifiable { position })
            } else if body::parse(cells.wire@).unwrap().1.intent == Some(intent) {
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
    let decode = |row: &'a Recorded<R>| -> (out: Result<Opened<'a, R>, Invalid>)
        ensures out == if scope.identifies(key@, *row) { Ok(row.opened()) } else { Err(Invalid::Identity) },
    {
        if let Some(record) = scope.accepts(key, row) { Ok(record) } else { Err(Invalid::Identity) }
    };
    let raw = retained::from_read(version, decode)?;
    assert(version matches Some(ReceiptVersion::Body { cells, position, system_time }) ==>
        scope.identifies(key@, *cells) && raw == Some(Retained::Body((cells.opened(), position, system_time))));
    let checked = match raw {
        None => None,
        Some(row) => {
            let origin = |item: (Opened<'a, R>, u64, Timestamp)| -> (out: Result<Opened<'a, R>, Invalid>)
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
            let undo = |body: &Opened<'a, R>| -> (mark: (bool, u64, Timestamp))
                ensures mark == (mask(body.position), body.position, body.time),
            {
                (lookup(body.position), body.position, body.time)
            };
            let masked = decoded.after_restore(undo);
            assert(decoded matches Retained::Body(cells) ==> masked == if mask(cells.position) {
                Retained::Redacted { position: cells.position, system_time: cells.time }
            } else { decoded });
            let recorded = |body: &Opened<'a, R>| -> (out: Timestamp)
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
    let project = |body: &Opened<'a, R>| -> (pair: (Option<[u8; 32]>, &'a R))
        ensures pair == (body.fields.intent, body.answer),
    {
        (body.fields.intent, body.answer)
    };
    proof {
        if let Some(Retained::Body(body)) = &borrowed {
            if let Some(bytes) = body.fields.intent {
                if judge_step::agrees(body.fields.intent, intent) {
                    assert(bytes =~= intent);
                }
            }
            assert(judge_step::agrees(body.fields.intent, intent) == (body.fields.intent == Some(intent)));
        }
    }
    let result = retained::publication(borrowed, intent, project);
    assert(borrowed matches Some(Retained::Body(body)) ==> result == if body.fields.intent == Some(intent) {
        ReceiptStep::Replay(body.answer)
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
