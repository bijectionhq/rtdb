//! One physical admission key on one mount. Read and write callbacks
//! must faithfully carry bytes and tags. A tag may recur on equal data.
//! An unknown call can install once at any later matching comparison.

use crate::{
    admission::{Admission, Change, Closing, LateSend, Payment, RecoveryTarget, Request},
    codec::{Record, complete, parse},
    submessage,
};
use vstd::{prelude::*, utf8};

verus! {
type Value = Option<Seq<u8>>;
type Sample<T> = Option<(Seq<u8>, T)>;

spec fn value<T>(s: Sample<T>) -> Value {
    match s { Some((raw, _)) => Some(raw), None => None }
}

spec fn tag<T>(s: Sample<T>) -> Option<T> {
    match s { Some((_, t)) => Some(t), None => None }
}

spec fn image<T>(s: Option<(&[u8], T)>) -> Sample<T> {
    match s { Some((raw, t)) => Some((raw@, t)), None => None }
}

spec fn decodes(s: Value) -> bool {
    s matches Some(raw) ==> complete(raw)
}

spec fn decoded(s: Value) -> Option<Record> {
    match s { Some(raw) => Some(parse(raw).unwrap().0), None => None }
}

// An ordinary edit preserves the target except when first selecting it.
// Only sending or answering changes the outstanding debt.
spec fn edit(r: u64, n: u64, bucket: Seq<u8>, next: Record) -> bool {
    next matches Record::Open(x, m, b) && x as int == r as int + 1 &&
        ((bucket == b && n - 1 <= m <= n + 1) || (bucket.len() == 0 && n == m))
}

spec fn transition(before: Option<Record>, after: Record) -> bool {
    match before {
        None => after == Record::Open(0, 0, Seq::empty()) || edit(0, 0, Seq::empty(), after),
        Some(Record::Open(r, n, bucket)) =>
            edit(r, n, bucket, after) || after == Record::Closed(bucket),
        Some(Record::Closed(_)) => after == Record::Settled,
        Some(Record::Settled) => false,
    }
}

spec fn proposal(previous: Value, bytes: Seq<u8>) -> bool {
    &&& decodes(previous)
    &&& complete(bytes)
    &&& transition(decoded(previous), parse(bytes).unwrap().0)
}

proof fn encoded(record: Record)
    requires record.valid(),
    ensures
        complete(record.wire()), parse(record.wire()) == Some((record, Seq::empty())),
{
    record.appended(Seq::empty());
    assert(record.wire() + Seq::<u8>::empty() =~= record.wire());
}

// RetirementProbe::begin proposes only the empty initial record and
// only against absence. Occupation requires a fresh tagged observation.
fn initialize() -> (out: Vec<u8>)
    ensures proposal(None, out@), out@ == at_rank(1).wire(),
{
    let start = Admission::initial();
    let raw = start.payload().unwrap();
    proof { start.valid_record(); encoded(start.record()); }
    raw
}

proof fn advancement(current: Admission, op: Change<'_>, bytes: Seq<u8>)
    requires current.valid(), current.permits(op), current.replacement(op, bytes),
    ensures
        complete(bytes),
        current.record() matches Record::Open(r, n, bucket) &&
            edit(r, n, bucket, parse(bytes).unwrap().0),
{
    let next = choose|next: Admission| next.valid() && current.applied(op, next) &&
        #[trigger] next.record().wire() == bytes;
    next.valid_record();
    encoded(next.record());
}

// A missing record is a create-only attempt. A present record must
// decode and supplies both the old counters and the comparison tag.
fn change<T, F: Fn(&[u8]) -> Option<String>>(
    sample: Option<(&[u8], T)>, op: Change<'_>, text: F,
) -> (out: Option<(Option<T>, Vec<u8>)>)
    requires submessage::utf8(text),
    ensures out matches Some((guard, bytes)) ==>
        guard == tag(image(sample)) && proposal(value(image(sample)), bytes@),
{
    let seen = match sample {
        Some((raw, token)) => Some((Admission::restore(raw, text)?, token)),
        None => None,
    };
    let next = Admission::edit(seen, op);
    proof {
        if next.is_some() {
            advancement(Admission::prior(seen), op, next.unwrap().1@);
        }
    }
    next
}

// The physical close is tested against the observation that preceded
// the reach and claim checks, including the original transfer bucket.
fn close<T, F: Fn(&[u8]) -> Option<String>>(
    input: &[u8], token: T, text: F, late: LateSend,
) -> (out: Option<Closing<T>>)
    requires submessage::utf8(text),
    ensures
        out.is_some() == complete(input@),
        out matches Some(Closing::Compare(t, raw)) ==>
            t == token && proposal(Some(input@), raw@) &&
            (parse(input@).unwrap().0 matches Record::Open(_, n, _) && (n == 0 || late is Unreadable)),
        (out is Some && out.unwrap() is Pending) ==
            (complete(input@) && late is Readable && (parse(input@).unwrap().0 matches Record::Open(_, n, _) && n > 0)),
{
    let observed = Admission::restore(input, text)?;
    let decision = observed.closing(token, late);
    proof {
        if let Record::Open(r, n, bucket) = observed.record() {
            encoded(Record::Closed(bucket));
        }
    }
    decision
}

// The same production decision receives the tag and decoded transfer
// target in both collection paths. Only an unpaid close can dispatch.
// Actual remote settlement, local erasure and fresh absence precede CAS
// in the asynchronous caller and remain separate obligations.
fn payment<T, F: Fn(&[u8]) -> Option<String>>(
    input: &[u8], token: T, text: F, request: Request,
) -> (out: Option<(RecoveryTarget, T, Vec<u8>)>)
    requires submessage::utf8(text),
    ensures
        out.is_some() == (complete(input@) && parse(input@).unwrap().0 is Closed),
        out matches Some((target, t, raw)) ==>
            t == token && parse(input@).unwrap().0 == Record::Closed(target.raw())
            && target.installed() && proposal(Some(input@), raw@),
{
    let state = Admission::restore(input, text)?;
    let next = Admission::payment(Some((state, token)), request);
    let Payment::Erase(target, tag) = next else { return None; };
    let bytes = Admission::Settled.payload().unwrap();
    proof { encoded(Record::Settled); }
    Some((target, tag, bytes))
}

// A settlement retry can never dispatch a second erase from a paid
// sample. Resumption and explicit retirement share the same observation.
fn revisit<T>(sample: Option<(Admission, T)>) {
    let choice = Admission::payment(sample, Request::Resume);
    assert((choice is Missing) == sample.is_none());
    assert((choice is Skip) == ((sample matches Some((Admission::Open { .. }, _)))
        || (sample matches Some((Admission::Settled, _)))));
    assert(!(choice is Verify) && !(choice is Held));
}

// The provider supplies one linearization order for this register.
// None is an observation without installation. A successful write
// names the earlier sample whose comparison passed at this instant.
type Installs = Seq<Option<int>>;

spec fn delivered<T>(rows: Seq<Sample<T>>, writes: Installs, i: int) -> bool {
    match writes[i] {
        None => rows[i + 1] == rows[i],
        Some(sample) =>
            0 <= sample <= i && tag(rows[sample]) == tag(rows[i]) &&
            (value(rows[i + 1]) matches Some(bytes) && proposal(value(rows[sample]), bytes)),
    }
}

spec fn execution<T>(rows: Seq<Sample<T>>, writes: Installs) -> bool {
    &&& rows.len() == writes.len() + 1
    &&& decodes(value(rows[0]))
    &&& forall|i: int| 0 <= i < writes.len() ==> #[trigger] delivered(rows, writes, i)
}

// The only tag law. Different writes need not have different tags.
// This premise applies only to observations of the same physical key.
spec fn faithful<T>(rows: Seq<Sample<T>>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < rows.len() && tag(#[trigger] rows[i]) == tag(#[trigger] rows[j])
        ==> value(rows[i]) == value(rows[j])
}

spec fn rank(raw: Value) -> int {
    match decoded(raw) {
        None => 0,
        Some(Record::Open(r, _, _)) => 1 + r,
        Some(Record::Closed(_)) => u64::MAX as int + 2,
        Some(Record::Settled) => u64::MAX as int + 3,
    }
}

#[verifier::opaque]
spec fn cost(writes: Installs, start: int, end: int) -> int
    recommends 0 <= start <= end <= writes.len(),
    decreases end - start,
{
    if start >= end { 0 }
    else { cost(writes, start, end - 1) + if writes[end - 1].is_some() { 1int } else { 0int } }
}

proof fn progress<T>(rows: Seq<Sample<T>>, writes: Installs, i: int)
    requires execution(rows, writes), faithful(rows), 0 <= i < writes.len(),
    ensures
        writes[i].is_none() ==> rows[i + 1] == rows[i],
        writes[i].is_some() ==> (
            rank(value(rows[i])) < rank(value(rows[i + 1])) &&
            (value(rows[i + 1]) matches Some(raw) && proposal(value(rows[i]), raw))),
{
    assert(delivered(rows, writes, i));
    if let Some(sample) = writes[i] {
        assert(value(rows[sample]) == value(rows[i]));
    }
}

// This ranks the actual bytes and counts only successful installations,
// regardless of delivery of acknowledgments or the number of readers.
proof fn interval<T>(rows: Seq<Sample<T>>, writes: Installs, start: int, end: int)
    requires
        execution(rows, writes), faithful(rows),
        0 <= start <= end <= writes.len(),
    ensures
        0 <= cost(writes, start, end) <= rank(value(rows[end])) - rank(value(rows[start])),
        cost(writes, start, end) == 0 ==> rows[start] == rows[end],
        start == 0 ==> decodes(value(rows[end])),
    decreases end - start,
{
    reveal(cost);
    if start < end {
        interval(rows, writes, start, end - 1);
        progress(rows, writes, end - 1);
    }
}

proof fn stale_probe<T>(
    rows: Seq<Sample<T>>, writes: Installs, sample: int, now: int,
)
    requires
        execution(rows, writes), faithful(rows), 0 <= sample <= now <= writes.len(),
        tag(rows[sample]) == tag(rows[now]),
    ensures
        cost(writes, sample, now) == 0,
        forall|i: int| sample <= i <= now ==> #[trigger] rows[i] == rows[sample],
        forall|i: int| sample <= i < now ==> #[trigger] writes[i].is_none(),
{
    interval(rows, writes, sample, now);
    assert(value(rows[sample]) == value(rows[now]));
    assert forall|i: int| sample <= i <= now implies #[trigger] rows[i] == rows[sample] by {
        interval(rows, writes, sample, i);
        interval(rows, writes, i, now);
    }
    assert forall|i: int| sample <= i < now implies #[trigger] writes[i].is_none() by {
        progress(rows, writes, i);
    }
}

// Charge a successful installation even when the provider never
// delivered its reply. Counts of requests, failures and reads can be
// arbitrarily larger than this bound.
proof fn budget<T>(rows: Seq<Sample<T>>, writes: Installs)
    requires execution(rows, writes), faithful(rows),
    ensures
        0 <= cost(writes, 0, writes.len() as int) <= u64::MAX as int + 3 - rank(value(rows[0])),
        forall|i: int| 0 <= i < rows.len() ==> decodes(value(#[trigger] rows[i])),
{
    interval(rows, writes, 0, writes.len() as int);
    assert forall|i: int| 0 <= i < rows.len() implies decodes(value(#[trigger] rows[i])) by {
        interval(rows, writes, 0, i);
    }
}

// A sharp path for the replacement budget: reserve the initial record,
// admit to the very last revision, close locally and settle once.
spec fn bound() -> int { u64::MAX as int + 3 }

spec fn at_rank(i: int) -> Record {
    if i <= u64::MAX as int + 1 {
        Record::Open((i - 1) as u64, 0, Seq::empty())
    } else if i == bound() - 1 { Record::Closed(Seq::empty()) }
    else { Record::Settled }
}

spec fn witness(i: int) -> Sample<int> {
    if i == 0 { None } else { Some((at_rank(i).wire(), i)) }
}

proof fn adjacent(i: int)
    requires 0 <= i < bound(),
    ensures proposal(value(witness(i)), at_rank(i + 1).wire()),
{
    crate::varint::width(0);
    assert(utf8::valid_utf8(Seq::empty()));
    encoded(at_rank(i + 1));
    if i > 0 { encoded(at_rank(i)); }
}

// The production edit reaches every next open record in the witness.
// Even at exhaustion it still offers the exact local close.
fn local_path(r: u64) {
    let current = Admission::Open {
        revision: r, sends: 0, target: crate::admission::RecoveryTarget::Local,
    };
    let bytes = current.payload().unwrap();
    let ghost i = r as int + 1;
    assert(bytes@ == at_rank(i).wire());
    if r < u64::MAX {
        let (token, raw) = Admission::edit(Some((current, r)), Change::Admit).unwrap();
        proof {
            let next = choose|n: Admission| n.valid() && current.applied(Change::Admit, n) &&
                #[trigger] n.record().wire() == raw@;
            assert(token == Some(r));
            assert(raw@ == at_rank(i + 1).wire());
        }
    } else {
        let closing = current.closing(r, LateSend::Readable).unwrap();
        assert(closing matches Closing::Compare(t, raw) && t == r && raw@ == at_rank(i + 1).wire());
        let paid = Admission::Settled.payload().unwrap();
        assert(paid@ == at_rank(i + 2).wire());
    }
}

proof fn consecutive(writes: Installs, end: int)
    requires
        0 <= end <= writes.len(),
        forall|i: int| 0 <= i < end ==> #[trigger] writes[i] == Some(i),
    ensures cost(writes, 0, end) == end,
    decreases end,
{
    reveal(cost);
    if end > 0 { consecutive(writes, end - 1); }
}

proof fn sharp()
    ensures exists|rows: Seq<Sample<int>>, writes: Installs|
        #[trigger] execution(rows, writes) && faithful(rows) && rows[0].is_none() &&
        cost(writes, 0, writes.len() as int) == bound(),
{
    let rows = Seq::new((bound() + 1) as nat, |i: int| witness(i));
    let writes = Seq::new(bound() as nat, |i: int| Some(i));
    assert forall|i: int, j: int| 0 <= i <= j < rows.len() &&
        tag(#[trigger] rows[i]) == tag(#[trigger] rows[j])
        implies value(rows[i]) == value(rows[j]) by {
        assert(rows[i] == witness(i));
        assert(rows[j] == witness(j));
    }
    assert forall|i: int| 0 <= i < writes.len() implies #[trigger] delivered(rows, writes, i) by {
        adjacent(i);
        assert(rows[i] == witness(i));
        assert(rows[i + 1] == witness(i + 1));
    }
    assert(execution(rows, writes));
    consecutive(writes, writes.len() as int);
}

// If a provider were to accept the original tag after the content
// changed, a close that saw no send could discard an outstanding one.
proof fn distinct_contents()
    ensures exists|rows: Seq<Sample<int>>, writes: Installs|
        #[trigger] execution(rows, writes) && !faithful(rows) &&
        rows.len() == 3 && tag(rows[0]) == tag(rows[1]) &&
        (decoded(value(rows[1])) matches Some(Record::Open(_, debt, _)) && debt == 1) &&
        (decoded(value(rows[2])) matches Some(Record::Closed(_))),
{
    crate::varint::width(0);
    assert(utf8::valid_utf8(Seq::empty()));
    let initial = Record::Open(0, 0, Seq::empty());
    let active = Record::Open(1, 1, Seq::empty());
    let closed = Record::Closed(Seq::empty());
    encoded(initial);
    encoded(active);
    encoded(closed);
    let rows: Seq<Sample<int>> = seq![Some((initial.wire(), 0int)),
        Some((active.wire(), 0int)), Some((closed.wire(), 1int))];
    let writes = seq![Some(0int), Some(0int)];
    assert forall|i: int| 0 <= i < writes.len() implies #[trigger] delivered(rows, writes, i) by {
        if i == 0 {} else { assert(i == 1); }
    }
    assert(execution(rows, writes));
    assert(tag(rows[0]) == tag(rows[1]));
    assert(value(rows[0]) != value(rows[1]));
    assert(!faithful(rows));
}
}
