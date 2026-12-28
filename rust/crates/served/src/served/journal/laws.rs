//! What the served ledger holds after any journal, and the bytes of that journal. The ledger updates its actual map and
//! feed. The completion of the journal remains external.
use super::replay::{LogCursor, Replay};
use logkeeper_contract::{LogId, Lsn, SegmentId};
use crate::served::ledger::codec::{decoded, encoded, id_bytes, id_value};
use crate::served::ledger::rows::{
    Index, RevocationIncident, Row, ServedClaim, ServedLedger, ServedRecord, State, advance, append, at, contents,
    fold, record_index, record_key, tail_fields,
};
use vstd::bytes::{lemma_auto_spec_u64_to_from_le_bytes, spec_u64_from_le_bytes, spec_u64_to_le_bytes};
use vstd::prelude::*;

verus! {

/// Independent journal observations. Even an already revoked tail keeps
/// collecting maxima here. In the actual ledger that position can be
/// discarded after its one ordered incident.
struct Facts {
    first_base: Option<Lsn>,
    maximum: Option<Lsn>,
    first_loss: Option<Lsn>,
    last_keep: Option<Lsn>,
}

impl Facts {
    spec fn empty() -> Self {
        Self { first_base: None, maximum: None, first_loss: None, last_keep: None }
    }

    spec fn extend(self, event: ServedRecord) -> Self {
        match event {
            ServedRecord::Claim { base, position, .. } => Self {
                first_base: if self.first_base is None { Some(base) } else { self.first_base },
                maximum: match self.maximum {
                    Some(p) if p.0 >= position.0 => Some(p),
                    _ => Some(position),
                },
                ..self
            },
            ServedRecord::Kept { through, .. } if self.maximum is Some =>
                Self { last_keep: Some(through), ..self },
            ServedRecord::Revoked { frontier, .. } if self.first_loss is None =>
                Self { first_loss: Some(frontier), ..self },
            _ => self,
        }
    }

    spec fn crossed(self) -> bool {
        self.maximum is Some && self.first_loss is Some && self.maximum.unwrap().0 > self.first_loss.unwrap().0
    }

    spec fn consistent(self) -> bool {
        &&& (self.maximum is Some <==> self.first_base is Some)
        &&& (self.last_keep is Some ==> self.maximum is Some)
    }

    spec fn residual(self) -> State {
        match self.first_loss {
            Some(f) => if self.crossed() { State::Revoked(f) } else { State::Lost(self.maximum, f) },
            None => match self.maximum {
                None => State::Empty,
                Some(p) => match self.last_keep {
                    Some(e) if p.0 <= e.0 => State::Kept(p, e),
                    _ => State::Open(p),
                },
            },
        }
    }

    spec fn incident(self, event: ServedRecord) -> Option<RevocationIncident> {
        let after = self.extend(event);
        let (db, segment) = record_key(event);
        if !self.crossed() && after.crossed() {
            Some(RevocationIncident {
                db, segment, claim: ServedClaim { position: after.maximum.unwrap() },
                frontier: after.first_loss.unwrap(),
            })
        } else {
            None
        }
    }
}

#[verifier::opaque]
spec fn facts(events: Seq<ServedRecord>, key: Index) -> Facts
    decreases events.len(),
{
    if events.len() == 0 { Facts::empty() } else {
        let before = facts(events.drop_last(), key);
        if record_index(events.last()) == key { before.extend(events.last()) } else { before }
    }
}

/// All first crossings, in the order of the records that caused them.
#[verifier::opaque]
spec fn crossings(events: Seq<ServedRecord>) -> Seq<RevocationIncident>
    decreases events.len(),
{
    if events.len() == 0 { Seq::empty() } else {
        let prior = events.drop_last();
        let event = events.last();
        append(crossings(prior), facts(prior, record_index(event)).incident(event))
    }
}

#[verifier::opaque]
spec fn count(feed: Seq<RevocationIncident>, key: Index) -> nat
    decreases feed.len(),
{
    if feed.len() == 0 { 0 } else {
        let item = feed.last();
        count(feed.drop_last(), key) + if (item.db.0, item.segment.0) == key { 1nat } else { 0nat }
    }
}

proof fn one_cell(prior: Option<Row>, f: Facts, event: ServedRecord)
    requires
        f.consistent(),
        contents(prior) == (f.first_base, f.residual()),
    ensures
        f.extend(event).consistent(),
        contents(advance(prior, event).0) == (f.extend(event).first_base, f.extend(event).residual()),
        advance(prior, event).0 is None ==> prior is None,
        advance(prior, event).1 == f.incident(event),
        f.crossed() ==> f.extend(event).crossed(),
{
    if f.extend(event).first_base is Some {
        tail_fields(record_key(event).1, f.extend(event).first_base.unwrap(), f.residual().transition(event).0);
    }
}

proof fn every_cell(events: Seq<ServedRecord>, key: Index)
    ensures
        facts(events, key).consistent(),
        contents(at(fold(events).0, key)) ==
            (facts(events, key).first_base, facts(events, key).residual()),
    decreases events.len(),
{
    reveal_with_fuel(facts, 1);
    reveal_with_fuel(fold, 1);
    if events.len() > 0 {
        let prior = events.drop_last();
        let event = events.last();
        every_cell(prior, key);
        if record_index(event) == key {
            one_cell(at(fold(prior).0, key), facts(prior, key), event);
        }
    }
}

proof fn count_append(feed: Seq<RevocationIncident>, raised: Option<RevocationIncident>, key: Index)
    ensures
        count(append(feed, raised), key) == count(feed, key) +
            if raised is Some && (raised.unwrap().db.0, raised.unwrap().segment.0) == key {
                1nat
            } else { 0nat },
{
    reveal_with_fuel(count, 1);
    if let Some(item) = raised {
        assert(feed.push(item).drop_last() =~= feed);
        assert(feed.push(item).last() == item);
    }
}

proof fn every_incident(events: Seq<ServedRecord>, key: Index)
    ensures
        fold(events).1 == crossings(events),
        count(fold(events).1, key) == (if facts(events, key).crossed() { 1nat } else { 0nat }),
    decreases events.len(),
{
    reveal_with_fuel(facts, 1);
    reveal_with_fuel(crossings, 1);
    reveal_with_fuel(count, 1);
    reveal_with_fuel(fold, 1);
    if events.len() > 0 {
        let prior = events.drop_last();
        let event = events.last();
        let id = record_index(event);
        every_incident(prior, key);
        every_cell(prior, id);
        one_cell(at(fold(prior).0, id), facts(prior, id), event);
        count_append(fold(prior).1, facts(prior, id).incident(event), key);
    }
}

/// No premises on order, position, loss, replays or interleaving. The
/// decoded journal and the queried database and segment are arbitrary.
fn replay_observations(records: &[ServedRecord], db: LogId, segment: SegmentId, base: Lsn, position: Lsn)
    -> (out: (ServedLedger, Option<Lsn>, Option<ServedRecord>))
    ensures
        out.0.invariant(),
        out.0.feed() == crossings(records@),
        {
            let key = (db.0, segment.0);
            let f = facts(records@, key);
            &&& out.0.cell(key) == f.residual()
            &&& count(out.0.feed(), key) == (if f.crossed() { 1nat } else { 0nat })
            &&& out.1 == match f.first_loss {
                Some(frontier) if frontier.0 < position.0 => Some(frontier),
                _ => None,
            }
            &&& out.2 == (if !f.crossed() && (f.maximum is None || f.maximum.unwrap().0 < position.0) {
                Some(ServedRecord::Claim { db, segment, base, position })
            } else { None })
        },
{
    let ledger = ServedLedger::replay(records);
    let ghost key = (db.0, segment.0);
    let ghost f = facts(records@, key);
    proof {
        every_cell(records@, key);
        every_incident(records@, key);
    }
    let incident_feed = ledger.incidents();
    let refusal = ledger.above_loss(db, segment, position);
    let claim = ledger.claim(db, segment, base, position);
    assert(incident_feed@ == crossings(records@));
    assert(count(incident_feed@, key) == if f.crossed() { 1nat } else { 0nat });
    (ledger, refusal, claim)
}

proof fn identifier_roundtrip(id: u128)
    ensures id_bytes(id).len() == 16, id_value(id_bytes(id)) == id,
{
    lemma_auto_spec_u64_to_from_le_bytes();
    assert(id_bytes(id).subrange(0, 8) =~= spec_u64_to_le_bytes(id as u64));
    assert(id_bytes(id).subrange(8, 16) =~= spec_u64_to_le_bytes((id >> 64) as u64));
    assert(((id as u64) as u128) | ((((id >> 64) as u64) as u128) << 64) == id) by (bit_vector);
}

proof fn identifier_canonical(bytes: Seq<u8>)
    requires bytes.len() == 16,
    ensures id_bytes(id_value(bytes)) == bytes,
{
    lemma_auto_spec_u64_to_from_le_bytes();
    let low = spec_u64_from_le_bytes(bytes.subrange(0, 8));
    let high = spec_u64_from_le_bytes(bytes.subrange(8, 16));
    let joined = id_value(bytes);
    assert(joined as u64 == low && (joined >> 64) as u64 == high) by (bit_vector)
        requires joined == (low as u128) | ((high as u128) << 64);
    assert(bytes.subrange(0, 8) + bytes.subrange(8, 16) =~= bytes);
    assert(spec_u64_to_le_bytes(joined as u64) == bytes.subrange(0, 8));
    assert(spec_u64_to_le_bytes((joined >> 64) as u64) == bytes.subrange(8, 16));
}

proof fn journal_roundtrip(event: ServedRecord)
    ensures decoded(encoded(event)) == Some(event),
{
    let bytes = encoded(event);
    let (db, segment) = record_key(event);
    lemma_auto_spec_u64_to_from_le_bytes();
    identifier_roundtrip(db.0);
    identifier_roundtrip(segment.0);
    match event {
        ServedRecord::Claim { base, position, .. } => {
            assert(bytes.len() == 50 && bytes[0] == 2 && bytes[1] == 0);
            assert(bytes.subrange(34, 42) =~= spec_u64_to_le_bytes(base.0));
            assert(bytes.subrange(42, 50) =~= spec_u64_to_le_bytes(position.0));
        },
        ServedRecord::Kept { through, .. } => {
            assert(bytes.len() == 42 && bytes[0] == 2 && bytes[1] == 1);
            assert(bytes.subrange(34, 42) =~= spec_u64_to_le_bytes(through.0));
        },
        ServedRecord::Revoked { frontier, .. } => {
            assert(bytes.len() == 42 && bytes[0] == 2 && bytes[1] == 2);
            assert(bytes.subrange(34, 42) =~= spec_u64_to_le_bytes(frontier.0));
        },
    }
    assert(bytes.subrange(2, 18) =~= id_bytes(db.0));
    assert(bytes.subrange(18, 34) =~= id_bytes(segment.0));
}

proof fn journal_canonical(bytes: Seq<u8>, event: ServedRecord)
    requires decoded(bytes) == Some(event),
    ensures encoded(event) == bytes,
{
    lemma_auto_spec_u64_to_from_le_bytes();
    identifier_canonical(bytes.subrange(2, 18));
    identifier_canonical(bytes.subrange(18, 34));
    assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(bytes.subrange(34, 42))) == bytes.subrange(34, 42));
    if bytes.len() == 50 {
        assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(bytes.subrange(42, 50))) == bytes.subrange(42, 50));
    }
    assert(encoded(event) =~= bytes);
}

/// Both codec directions, over every record and every candidate byte
/// string. Accepted bytes determine one record and vice versa.
fn journal_bijection(event: ServedRecord, raw: &[u8])
    -> (out: (Option<ServedRecord>, Option<Vec<u8>>))
    ensures
        out.0 == Some(event),
        out.1 is Some <==> (raw@.len() >= 2 && raw@[0] == 2 &&
            ((raw@[1] == 0 && raw@.len() == 50) ||
             ((raw@[1] == 1 || raw@[1] == 2) && raw@.len() == 42))),
        out.1 is Some ==> out.1.unwrap()@ == raw@,
{
    let encoded_event = event.encode();
    let back = ServedRecord::decode(&encoded_event);
    proof { journal_roundtrip(event); }
    let canonical = match ServedRecord::decode(raw) {
        Some(item) => {
            proof { journal_canonical(raw@, item); }
            Some(item.encode())
        },
        None => None,
    };
    (back, canonical)
}

type RawJournal = Seq<(LogCursor, Vec<u8>)>;

/// Ignore everything after the fenced prefix. The successful walk must
/// supply every position below the base, once, in order, and decodable.
spec fn complete(input: RawJournal, base: u64) -> bool {
    &&& 1 <= base <= input.len() + 1
    &&& forall|i: int| 0 <= i < base - 1 ==> {
        &&& #[trigger] input[i].0.0 == i + 1
        &&& decoded(input[i].1@) is Some
    }
}

spec fn exact_prefix(input: RawJournal, records: Seq<ServedRecord>) -> bool {
    &&& records.len() <= input.len()
    &&& forall|i: int| 0 <= i < records.len() ==> {
        &&& #[trigger] input[i].0.0 == i + 1
        &&& input[i].1@ == encoded(records[i])
        &&& decoded(input[i].1@) == Some(records[i])
    }
}

proof fn append_record(input: RawJournal, records: Seq<ServedRecord>, event: ServedRecord)
    requires
        exact_prefix(input, records),
        records.len() < input.len(),
        input[records.len() as int].0.0 == records.len() + 1,
        decoded(input[records.len() as int].1@) == Some(event),
    ensures exact_prefix(input, records.push(event)),
{
    journal_canonical(input[records.len() as int].1@, event);
    let longer = records.push(event);
    assert forall|i: int| 0 <= i < longer.len() implies {
        &&& #[trigger] input[i].0.0 == i + 1
        &&& input[i].1@ == encoded(longer[i])
        &&& decoded(input[i].1@) == Some(longer[i])
    } by {
        if i < records.len() {
            assert(input[i].0.0 == i + 1);
            assert(longer[i] == records[i]);
        } else {
            assert(i == records.len());
            assert(longer[i] == event);
        }
    }
}

proof fn complete_prefix(input: RawJournal, records: Seq<ServedRecord>, base: u64)
    requires exact_prefix(input, records), records.len() + 1 == base,
    ensures complete(input, base),
{
    assert forall|i: int| 0 <= i < base - 1 implies {
        &&& #[trigger] input[i].0.0 == i + 1
        &&& decoded(input[i].1@) is Some
    } by {
        assert(i < records.len());
        assert(input[i].0.0 == i + 1);
        assert(decoded(input[i].1@) == Some(records[i]));
    }
}

spec fn recovered(input: RawJournal, base: u64, records: Seq<ServedRecord>, ledger: ServedLedger) -> bool {
    &&& exact_prefix(input, records)
    &&& records.len() + 1 == base
    &&& ledger.invariant()
    &&& ledger.feed() == crossings(records)
    &&& forall|key: Index| {
        &&& #[trigger] ledger.cell(key) == facts(records, key).residual()
        &&& count(ledger.feed(), key) == (if facts(records, key).crossed() { 1nat } else { 0nat })
    }
}

/// A page boundary changes no state. Flatten only the supplied rows, with
/// arbitrary cursors and contents. In particular there is no assumption of
/// successful decoding, a gap-free feed, or a proposed recovered image.
fn replay_bytes(input: &[(LogCursor, Vec<u8>)], base: LogCursor) -> (out: Option<ServedLedger>)
    ensures
        out is Some <==> complete(input@, base.0),
        match out {
            Some(ledger) => exists|records: Seq<ServedRecord>| #[trigger]
                recovered(input@, base.0, records, ledger),
            None => true,
        },
{
    let Some(mut prefix) = Replay::start(base) else { return None; };
    let ghost mut records = Seq::<ServedRecord>::empty();
    let mut i = 0usize;
    while i < input.len() && prefix.needed().is_some()
        invariant
            i <= input@.len(),
            prefix.limit() == base.0,
            prefix.represents(records),
            i == records.len(),
            exact_prefix(input@, records),
        decreases input@.len() - i,
    {
        let row = &input[i];
        let ghost prior = prefix;
        match prefix.accept(row.0, row.1.as_slice()) {
            Err(_) => {
                proof {
                    if complete(input@, base.0) {
                        assert(input@[i as int].0.0 == i + 1);
                        assert(decoded(row.1@) is Some);
                    }
                }
                return None;
            },
            Ok(next) => {
                proof {
                    let event = decoded(row.1@).unwrap();
                    assert(prior.advanced(next, event));
                    append_record(input@, records, event);
                    let longer = records.push(event);
                    assert(longer.drop_last() =~= records);
                    assert(longer.last() == event);
                    reveal_with_fuel(fold, 1);
                    assert(next.represents(longer));
                    assert(exact_prefix(input@, longer));
                    records = longer;
                }
                prefix = next;
            },
        }
        i += 1;
    }
    let Some(ledger) = prefix.finish() else { return None; };
    proof {
        assert(records.len() + 1 == base.0);
        complete_prefix(input@, records, base.0);
        every_incident(records, (0, 0));
        assert forall|key: Index| {
            &&& #[trigger] ledger.cell(key) == facts(records, key).residual()
            &&& count(ledger.feed(), key) == (if facts(records, key).crossed() { 1nat } else { 0nat })
        } by {
            every_cell(records, key);
            every_incident(records, key);
        }
        assert(recovered(input@, base.0, records, ledger));
    }
    Some(ledger)
}

}
