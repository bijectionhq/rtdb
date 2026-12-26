//! Exact worst-case bytes for recovering the signed restore fields.
//! The family ranges over the parser's admitted inputs. It does not
//! assume a writer can issue every combination of positions and times.

use crate::Lsn;
use crate::basis::RestoreStep;
use crate::coord::Version;
use crate::restored::RestoredControlFields as Fields;
use crate::width::{lower_bound, shorter};
use vstd::prelude::*;

verus! {

/// No accepted field string can be a proper prefix of another.
proof fn prefix(a: Fields, b: Fields, extra: Seq<u8>)
    requires a.admitted(), b.admitted(), a.image() + extra == b.image(),
    ensures a == b, extra.len() == 0,
{
    b.inverse();
    if extra.len() > 0 { a.closed(extra); }
    assert(a.image() + extra =~= a.image());
    a.inverse();
}

/// Start at bytes, read the fields, then issue the real boundary for a
/// subsequent page. Preserve acceptance, name, clock and physical slot.
fn reopen(raw: &[u8]) -> (out: Option<(Fields, Option<u64>)>)
    ensures
        out is Some <==> Fields::parse(raw@) is Some,
        out matches Some((f, name)) ==> {
            &&& Fields::parse(raw@) == Some(f)
            &&& f.admitted() && raw@ == f.image()
            &&& raw@.len() == if f.cap_time_micros is None { 40int } else { 48int }
            &&& name == f.named()
        },
{
    let fields = Fields::read(raw)?;
    match fields.backlink(None, Ghost(Seq::empty())) {
        RestoreStep::Discontinuous => None,
        RestoreStep::Birth => Some((fields, None)),
        RestoreStep::Earlier(next) => Some((fields, Some(next.marker()))),
    }
}

/// Read a retained opening through the version pointer.
/// Authentication and database identity are supplied by the seal reader.
fn indexed(raw: &[u8], same_database: bool, at: Lsn, version: Version) -> (out: Option<Fields>)
    ensures
        out is Some <==> (Fields::parse(raw@) matches Some(f) && same_database
            && f.marker_position == at && f.marker_version == version),
        out matches Some(f) ==> Fields::parse(raw@) == Some(f) && raw@ == f.image(),
{
    let (fields, _) = reopen(raw)?;
    if !crate::restore_address::at_position(same_database, at, &fields) { return None; }
    if !crate::restore_address::at_version(version, &fields) { return None; }
    Some(fields)
}

fn round_trip(fields: Fields) -> (out: Option<usize>)
    ensures
        out is Some <==> fields.admitted(),
        out matches Some(n) ==> n == if fields.cap_time_micros is None { 40int } else { 48int },
{
    let raw = fields.write()?;
    let (observed, next) = reopen(&raw)?;
    assert(observed == fields);
    assert(next == fields.named());
    Some(raw.len())
}

// One independent radix for each of the five mandatory observations
// and one more for a present cap time. The marker is above all names
// and caps. Negative cap times precede every positive commit.
const R: u64 = 9223372036854775806;

spec fn population(timed: bool) -> int {
    if timed { R * R * R * R * R * R } else { R * R * R * R * R }
}

spec fn size(timed: bool) -> nat { if timed { 48 } else { 40 } }

spec fn sample(i: int, timed: bool) -> Fields {
    let n = R as int;
    Fields {
        marker_position: Lsn((1 + i % n) as u64),
        marker_version: Version((n + 1 + (i / n) % n) as u64),
        cap_position: Version((1 + (i / n / n) % n) as u64),
        previous_marker: Some(Version((1 + (i / n / n / n) % n) as u64)),
        restore_time_micros: Some((1 + (i / n / n / n / n) % n) as i64),
        cap_time_micros: if timed { Some((-1 - i / n / n / n / n / n) as i64) } else { None },
    }
}

spec fn ordinal(f: Fields) -> int {
    let extra = if let Some(t) = f.cap_time_micros { -1 - t } else { 0int };
    let clock = f.restore_time_micros.unwrap() - 1 + R * extra;
    let previous = f.previous_marker.unwrap().0 - 1 + R * clock;
    let cap = f.cap_position.0 - 1 + R * previous;
    let marker = f.marker_version.0 - R - 1 + R * cap;
    f.marker_position.0 - 1 + R * marker
}

proof fn coordinates(i: int, timed: bool)
    requires 0 <= i < population(timed),
    ensures
        sample(i, timed).admitted(),
        sample(i, timed).width() == size(timed),
        ordinal(sample(i, timed)) == i,
{
    let n = R as int;
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(i, n);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(i / n, n);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(i / n / n, n);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(i / n / n / n, n);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(i / n / n / n / n, n);
}

proof fn gap(timed: bool)
    ensures 0 < shorter(size(timed)) < population(timed),
{
    assert(0 < shorter(40) < population(false)) by (compute);
    assert(0 < shorter(48) < population(true)) by (compute);
}

/// Even a variable-length code with a separately supplied length
/// cannot keep every admitted input below the production size.
proof fn minimum(timed: bool, encode: spec_fn(Fields) -> Seq<u8>, read: spec_fn(Seq<u8>) -> Option<Fields>)
    requires forall|f: Fields| f.admitted() && f.width() == size(timed)
        ==> #[trigger] read(encode(f)) == Some(f),
    ensures exists|f: Fields| f.admitted() && f.width() == size(timed)
        && #[trigger] encode(f).len() >= size(timed),
{
    let code = |i: int| encode(sample(i, timed));
    assert forall|i: int, j: int| 0 <= i < population(timed) && 0 <= j < population(timed)
        && #[trigger] code(i) == #[trigger] code(j) implies i == j by {
        coordinates(i, timed);
        coordinates(j, timed);
        assert(read(code(i)) == Some(sample(i, timed)));
        assert(read(code(j)) == Some(sample(j, timed)));
    }
    gap(timed);
    lower_bound(population(timed), size(timed), code);
    let i = choose|i: int| 0 <= i < population(timed) && #[trigger] code(i).len() >= size(timed);
    coordinates(i, timed);
    assert(encode(sample(i, timed)).len() >= size(timed));
}

} // verus!
