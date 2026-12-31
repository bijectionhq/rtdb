#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_tx;
extern crate self as rtdb_tx_derive;
extern crate self as rtdb_domain;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;

#[path = "../../../rust/crates/session/src/txn/budget.rs"]
mod budget;

#[path = "../../../rust/crates/domain/src/retry_identity/ledger.rs"]
mod ledger;

use ledger as retry_identity;

#[path = "../../../rust/crates/tx-contract/src/ledger/key_admission.rs"]
mod key_admission;

#[path = "../../../rust/crates/tx-derive/src/publication/address.rs"]
pub mod address;

pub use address as publication;

#[path = "../../../rust/crates/writer-index/src/publication/stock.rs"]
mod stock;

#[path = "../../../rust/crates/storage-encoding/src/key_id/stored.rs"]
mod key_id;

#[path = "../../../rust/crates/fold-persisted/src/history/staging/custody.rs"]
mod custody;

#[path = "../../../rust/crates/writer/src/flush_cut/receipt.rs"]
mod flush;

#[path = "../../../rust/crates/maintenance/src/jobs/receipt.rs"]
mod jobs;

#[path = "../../../rust/crates/fold-persisted/src/witness.rs"]
mod witness;

use ledger::{ReceiptKey, RetryIdentity, RetryWindow, bounded, decode, expired, inspect, is_bounded,
    is_perpetual, nonce_ok, nonzero, opens, payload_ok, perpetual, prefix, receipt_horizon};
use timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// Read the deadline from the actual key, then compare the call's
/// decision with unbounded timestamp arithmetic. The elapsed interval
/// includes prior work, and only the candidate wait is still uncharged.
fn call_at_key(
    bytes: &[u8], now: Timestamp, timeout_ns: u128,
    elapsed_ns: u128, wall: Timestamp, wait_ns: u128,
) {
    let Ok(key) = decode(bytes) else { return };
    let Some(h) = key.horizon() else { return };
    let mut budget = budget::start(now, h, timeout_ns);
    let end = budget.end();
    budget.charge(elapsed_ns);
    let allowed = budget.allows(wall, wait_ns);
    let expired = key.expired(Some(wall));
    let ghost advanced = now.0 + (elapsed_ns + 999) / 1000;
    let ghost floor = if wall.0 > advanced { wall.0 as int } else { advanced };
    let ghost arrival = floor * 1000 + wait_ns;
    assert(end.0 <= h.0);
    assert(allowed ==> !expired);
    assert(allowed == (arrival < h.0 * 1000 &&
        (timeout_ns == 0 || arrival < (now.0 + timeout_ns / 1000) * 1000)));
}

/// Fix the observable deadline. Every usable distance can be reached
/// by one elapsed interval. Charge the shorter remainder to both calls
/// and the next send distinguishes them even with a stalled wall clock.
fn remaining_is_necessary(now: Timestamp, h: Timestamp, shorter: u64, longer: u64)
    requires shorter < longer, longer <= h.0 - now.0,
{
    let mut a = budget::start(now, h, 0);
    let mut b = a;
    let span = now.micros_until(h);
    a.charge((span - shorter) as u128 * 1000);
    b.charge((span - longer) as u128 * 1000);
    assert(a.available() == shorter && b.available() == longer);
    a.charge(shorter as u128 * 1000);
    b.charge(shorter as u128 * 1000);
    let first = a.allows(now, 0);
    let second = b.allows(now, 0);
    assert(!first && second);
}

/// Minimum cumulative microseconds before the send following n waits.
/// The first six waits double. All subsequent waits spend half a second.
spec fn cost(n: int) -> int {
    if n <= 0 { 0 }
    else if n == 1 { 10000 }
    else if n == 2 { 30000 }
    else if n == 3 { 70000 }
    else if n == 4 { 150000 }
    else if n == 5 { 310000 }
    else { 630000 + (n - 6) * 500000 }
}

spec fn delay(n: int) -> int { cost(n + 1) - cost(n) }

proof fn schedule(i: int, n: int)
    requires 0 <= i < n,
    ensures
        10000 <= delay(i) <= 500000,
        delay(i + 1) == if 2 * delay(i) < 500000 { 2 * delay(i) } else { 500000 },
        cost(i + 1) <= cost(n),
        10000 * n <= cost(n),
{}

spec fn possible(now: Timestamp, h: Timestamp, timeout_ns: u128, n: int) -> bool {
    now.0 + cost(n) < h.0 && (timeout_ns == 0 || cost(n) < timeout_ns / 1000)
}

struct Round {
    preparing_ns: u128,
    sent_at: Timestamp,
    sending_ns: u128,
    replied_at: Timestamp,
    retry_after_ns: u128,
    sleeping_ns: u128,
}

/// Arbitrary wall observations, disjoint elapsed intervals, hints and
/// oversleeps. Every successful next send pays the cumulative price.
fn retry_prefix(
    now: Timestamp, h: Timestamp, timeout_ns: u128, waits: &[Round],
    preparing_ns: u128, sent_at: Timestamp,
) -> (sent: bool)
    ensures sent ==> possible(now, h, timeout_ns, waits@.len() as int),
{
    let mut b = budget::start(now, h, timeout_ns);
    let ghost end = b.deadline() as int;
    let mut i = 0;
    while i < waits.len()
        invariant
            i <= waits@.len(),
            b.deadline() == end,
            b.next() == delay(i as int),
            b.available() == 0 || now.0 + cost(i as int) + b.available() <= end,
        decreases waits@.len() - i,
    {
        proof { schedule(i as int, waits@.len() as int); }
        let w = &waits[i];
        b.charge(w.preparing_ns);
        if !b.allows(w.sent_at, 0) { return false; }
        b.charge(w.sending_ns);
        let normal = b.backoff() as u128 * 1000;
        let hint = w.retry_after_ns;
        let (ns, wait) = b.delay(normal, Some((hint, hint)));
        assert(ns == wait && ns == if normal < hint { hint } else { normal });
        if !b.allows(w.replied_at, ns) { return false; }
        b.complete(w.sleeping_ns, hint);
        i += 1;
    }
    b.charge(preparing_ns);
    b.allows(sent_at, 0)
}

/// The bound is attained for every count and every pair of deadlines.
/// A stalled wall, repeated ticks and zero retry hints are sufficient.
fn earliest_retry(now: Timestamp, h: Timestamp, timeout_ns: u128, count: u64) -> (sent: bool)
    ensures sent == possible(now, h, timeout_ns, count as int),
{
    let mut b = budget::start(now, h, timeout_ns);
    let ghost end = b.deadline() as int;
    let mut i = 0;
    while i < count
        invariant
            i <= count,
            b.deadline() == end,
            possible(now, h, timeout_ns, count as int) == (now.0 + cost(count as int) < end),
            b.next() == delay(i as int),
            b.available() == if now.0 + cost(i as int) < end { end - now.0 - cost(i as int) } else { 0 },
        decreases count - i,
    {
        proof { schedule(i as int, count as int); }
        if !b.allows(now, 0) { return false; }
        let normal = b.backoff() as u128 * 1000;
        let (ns, wait) = b.delay(normal, None);
        assert(ns == wait && ns == normal);
        if !b.allows(now, ns) { return false; }
        b.complete(0, 0);
        i += 1;
    }
    b.allows(now, 0)
}

/// One ledger word identifies one class, horizon and complete payload. Equality
/// never relies on a digest comparison or on an independently supplied time.
proof fn identity_injective(
    left: Option<i64>, first: Seq<u8>, right: Option<i64>, second: Seq<u8>,
)
    requires
        match left { None => payload_ok(first), Some(t) => nonce_ok(t, first) },
        match right { None => payload_ok(second), Some(t) => nonce_ok(t, second) },
        (match left { None => seq![0u8], Some(t) => prefix(t) }) + first
            == (match right { None => seq![0u8], Some(t) => prefix(t) }) + second,
    ensures left == right, first == second,
{
    let bytes = (match left { None => seq![0u8], Some(t) => prefix(t) }) + first;
    if let Some(t) = left {
        ledger::prefix_opens(t);
        assert(bytes[0] >= 128 && opens(bytes) == t);
        assert(bytes.skip(8) =~= first);
    } else {
        assert(bytes[0] == 0);
        assert(bytes.skip(1) =~= first);
    }
    if let Some(t) = right {
        ledger::prefix_opens(t);
        assert(bytes[0] >= 128 && opens(bytes) == t);
        assert(bytes.skip(8) =~= second);
    } else {
        assert(bytes[0] == 0);
        assert(bytes.skip(1) =~= second);
    }
}

fn perpetual_round_trip(payload: &[u8], at: Option<Timestamp>) {
    let result = perpetual(payload);
    assert(result is Ok <==> (16 <= payload@.len() <= 63 && nonzero(payload@)));
    if let Ok(p) = result {
        let bytes = p.as_bytes();
        let opened = decode(bytes);
        assert(opened matches Ok(RetryIdentity::Perpetual(_)));
        if let Ok(RetryIdentity::Perpetual(recovered)) = opened {
            let original = recovered.payload();
            assert(original@ =~= payload@);
            let key = RetryIdentity::Perpetual(recovered);
            let horizon = key.horizon();
            let lapsed = key.expired(at);
            assert(horizon is None && !lapsed);
        }
    }
}

fn bounded_round_trip(h: Timestamp, nonce: &[u8], at: Timestamp) {
    let result = bounded(h, nonce);
    assert(result is Ok <==> (h.0 >= 0 && 16 <= nonce@.len() <= 56 && nonzero(nonce@)));
    if let Ok(b) = result {
        let bytes = b.as_bytes();
        let opened = decode(bytes);
        assert(opened matches Ok(RetryIdentity::Bounded(_)));
        if let Ok(RetryIdentity::Bounded(recovered)) = opened {
            let original = recovered.nonce();
            let horizon = recovered.horizon();
            assert(original@ =~= nonce@);
            assert(horizon == h);
            let key = RetryIdentity::Bounded(recovered);
            let silent = key.expired(None);
            let exact = key.expired(Some(h));
            let lapsed = key.expired(Some(at));
            assert(!silent && exact && lapsed == (at.0 >= h.0));
        }
    }
}

/// Every accepted word reconstructs exactly, including words not supplied
/// by a trusted encoder. A nonce can have any nonzero byte at any offset.
fn canonical_inverse(bytes: &[u8]) {
    let opened = decode(bytes);
    if let Ok(key) = opened {
        match key {
            RetryIdentity::Perpetual(p) => {
                let original = p.payload();
                let result = perpetual(original);
                assert(result is Ok);
                if let Ok(rebuilt) = result {
                    let exact = rebuilt.into_bytes();
                    assert(exact@ =~= bytes@);
                }
            },
            RetryIdentity::Bounded(b) => {
                let original = b.nonce();
                let h = b.horizon();
                let result = bounded(h, original);
                assert(result is Ok);
                if let Ok(rebuilt) = result {
                    proof { ledger::opens_prefix(bytes@); }
                    let exact = rebuilt.into_bytes();
                    assert(exact@ =~= bytes@);
                }
            },
        }
    } else {
        assert(!is_perpetual(bytes@) && !is_bounded(bytes@));
    }
}

fn derived_key_retains_the_original_deadline(bytes: &[u8], digest: &[u8; 32]) {
    if let Ok(key) = decode(bytes) {
        let derived = key.derive_key(digest);
        let original = key.horizon();
        assert(derived is Ok <==> nonzero(digest@));
        if let Ok(id) = derived {
            let h = id.horizon();
            assert(h == original);
            let raw = id.as_bytes();
            if let Some(_) = original {
                assert(raw@.len() == 40 && raw@.skip(8) =~= digest@);
            } else {
                assert(raw@.len() == 33 && raw@.skip(1) =~= digest@);
            }
        }
    }
}

/// No receipt can steal address bytes from its neighbor. A home cell
/// and a range differ before either name begins, even if the name
/// itself starts with a cell tag or contains a zero separator.
proof fn unique_address(
    left: Seq<u8>, a: address::PartCell, x: Seq<u8>,
    right: Seq<u8>, b: address::PartCell, y: Seq<u8>,
)
    requires
        ledger::derived(left), ledger::derived(right),
        left + seq![0u8] + a.wire() + x == right + seq![0u8] + b.wire() + y,
    ensures left == right, a.endpoints() == b.endpoints(), x == y,
{
    let data = left + seq![0u8] + a.wire() + x;
    assert(left[0] == data[0] && right[0] == data[0]);
    assert(left.len() == right.len());
    assert(left =~= data.take(left.len() as int));
    assert(right =~= data.take(left.len() as int));
    let body = a.wire() + x;
    assert(body =~= data.skip(left.len() as int + 1));
    assert(body =~= b.wire() + y);
    assert(a.wire()[0] == body[0] && b.wire()[0] == body[0]);
    if let (Some((lo, hi)), Some((start, last))) = (a.endpoints(), b.endpoints()) {
        assert(big_endian::bytes(lo) =~= body.subrange(1, 9));
        assert(big_endian::bytes(start) =~= body.subrange(1, 9));
        assert(big_endian::bytes(hi) =~= body.subrange(9, 17));
        assert(big_endian::bytes(last) =~= body.subrange(9, 17));
        big_endian::value_bytes(lo);
        big_endian::value_bytes(hi);
        big_endian::value_bytes(start);
        big_endian::value_bytes(last);
    }
    assert(a.endpoints() == b.endpoints());
    assert(x =~= body.skip(a.wire().len() as int));
    assert(y =~= body.skip(a.wire().len() as int));
}

/// A part's address holds the cells of its half-open range and no other, and never home.
proof fn a_span_holds_its_range(start: u64, end: Option<u64>, number: Option<u64>)
    requires end is Some ==> start < end->0,
    ensures
        address::within(Some(address::spanned(start, end)), number)
            <==> (number is Some && start <= number->0 && (end is Some ==> number->0 < end->0)),
{
}

fn directory_round_trip(
    bytes: &[u8], digest: &[u8; 32], key: &address::PartKey, limit: usize,
)
    requires key.cell.valid(), 1 <= key.name@.len() <= limit,
{
    let Ok(original) = decode(bytes) else { return; };
    let Ok(receipt) = original.derive_key(digest) else { return; };
    let ghost word = receipt.wire();
    assert(ledger::derived(word));
    let encoded = key.encode_entry(receipt);
    let ghost body = key.cell.wire() + key.name@;
    assert(encoded@.take(word.len() as int) =~= word);
    assert(encoded@.skip(word.len() as int + 1) =~= body);
    proof {
        if let Some((lo, hi)) = key.cell.endpoints() {
            big_endian::value_bytes(lo);
            big_endian::value_bytes(hi);
            assert(body.skip(1).take(8) =~= big_endian::bytes(lo));
            assert(body.skip(9).take(8) =~= big_endian::bytes(hi));
            assert(big_endian::value(body.skip(1)) == lo);
            assert(big_endian::value(body.skip(9)) == hi);
        }
    }
    assert(address::part(body, limit as int));
    let opened = address::parse_entry(&encoded, limit);
    assert(opened is Some);
    if let Some((slot, part)) = opened {
        proof { unique_address(word, key.cell, key.name@, slot@, part.cell, part.name@); }
        assert(slot@ == word && ledger::deadline(slot@) == ledger::deadline(bytes@));
        assert(part.cell.endpoints() == key.cell.endpoints() && part.name@ == key.name@);
    }
}

spec fn lex_before(a: Seq<u8>, b: Seq<u8>) -> bool {
    (a.len() < b.len() && b.take(a.len() as int) == a)
    || exists|i: int| 0 <= i < a.len() && i < b.len() && a.take(i) == b.take(i)
        && #[trigger] a[i] < b[i]
}

/// One byte after a fixed prefix selects all and only its zero-tagged
/// descendants, including the bare prefix that the row parser refuses.
proof fn zero_interval(prefix: Seq<u8>, key: Seq<u8>)
    ensures
        (!lex_before(key, prefix + seq![0u8]) && lex_before(key, prefix + seq![1u8]))
        <==> (key.len() > prefix.len() && key.take(prefix.len() as int) == prefix
            && key[prefix.len() as int] == 0),
{
    let start = prefix + seq![0u8];
    let end = prefix + seq![1u8];
    let n = prefix.len() as int;
    if key.len() > n && key.take(n) == prefix && key[n] == 0 {
        assert(key.take(n + 1) =~= start);
        assert(end.take(n) =~= prefix);
        assert(key[n] < end[n]);
        assert(lex_before(key, end));
        assert forall|i: int| 0 <= i < start.len() implies #[trigger] key[i] == start[i] by {
            assert(key.take(n + 1)[i] == key[i]);
        }
    } else if lex_before(key, end) {
        if key.len() < end.len() && end.take(key.len() as int) == key {
            assert(start.take(key.len() as int) =~= key);
        } else {
            let i = choose|i: int| 0 <= i < key.len() && i < end.len()
                && key.take(i) == end.take(i) && #[trigger] key[i] < end[i];
            assert(key.take(i) =~= start.take(i));
            if i == n {
                assert(key.take(n) =~= prefix);
            } else {
                assert(key[i] < start[i]);
            }
        }
        assert(lex_before(key, start));
    }
}

/// Directory scan membership for a valid address is exactly equality
/// of the derived receipt. No key is a prefix of a different owner.
fn directory_ownership(asked: &[u8], raw: &[u8], limit: usize)
    requires ledger::derived(asked@),
{
    let span = custody::staging_range(asked);
    let opened = address::parse_entry(raw, limit);
    if let Some((receipt, key)) = opened {
        proof {
            zero_interval(asked@, raw@);
            assert(raw@.take(receipt@.len() as int) =~= receipt@);
            assert(raw@[receipt@.len() as int] == 0);
            if raw@.len() > asked@.len() && raw@.take(asked@.len() as int) == asked@ {
                assert(raw@[0] == asked@[0] && raw@[0] == receipt@[0]);
                assert(asked@.len() == receipt@.len());
            }
            assert((!lex_before(raw@, span.start@) && lex_before(raw@, span.end@))
                <==> receipt@ == asked@);
        }
    }
}

/// The purge blocker and the writer's reverse lookup see precisely the
/// same units. Every selected key opens back to its full directory address.
fn custody_lookup(
    stored: key_id::KeyId, requested: key_id::KeyId, directory: &[u8],
)
    requires directory@.len() > 0,
{
    let row = custody::unit_custody_key(stored, directory);
    let span = custody::staging_range(&requested.0);
    let opened = custody::unit_custody_address(requested, &row, &[]);
    proof {
        zero_interval(requested.0@, row@);
        assert(row@.take(32) =~= stored.0@);
        assert((!lex_before(row@, span.start@) && lex_before(row@, span.end@))
            <==> stored.0@ == requested.0@);
        assert(opened is Some <==> stored.0@ == requested.0@);
    }
    if let Some(address) = opened {
        assert(address@ =~= row@.skip(33));
        assert(directory@ =~= row@.skip(33));
    }
}

proof fn first_difference(data: Seq<u8>, end: Seq<u8>, at: int)
    requires
        0 <= at < data.len(), at < end.len(), data[at] < end[at],
        forall|i: int| 0 <= i < at ==> #[trigger] data[i] <= end[i],
    ensures lex_before(data, end),
    decreases at,
{
    if data.take(at) == end.take(at) {
        assert(data[at] < end[at]);
    } else {
        assert(exists|i: int| 0 <= i < at && #[trigger] data[i] != end[i]) by {
            if forall|i: int| 0 <= i < at ==> #[trigger] data[i] == end[i] {
                assert(data.take(at) =~= end.take(at));
            }
        }
        let i = choose|i: int| 0 <= i < at && #[trigger] data[i] != end[i];
        first_difference(data, end, i);
    }
}

/// A restore scans an exclusive upper bound. Include every valid entry,
/// even if every byte before the separator is 0xff.
proof fn restore_scan(data: Seq<u8>, limit: int)
    requires address::entry(data, limit),
    ensures lex_before(data, address::scan_end()),
{
    let end = address::scan_end();
    let sep: int = if data[0] == 0 { 33 } else { 40 };
    first_difference(data, end, sep);
}

/// The maximal bounded prefix occurs in the address language. No byte
/// string of length forty or less can bound a full restore scan.
proof fn shorter_scan_loses_a_publication(end: Seq<u8>)
    requires end.len() <= 40,
    ensures exists|data: Seq<u8>| address::entry(data, 1) && !lex_before(data, end),
{
    let receipt = Seq::new(40, |_: int| 255u8);
    let address = receipt + seq![0u8, 254u8, 1u8];
    assert(address.take(40) =~= receipt);
    assert(receipt.skip(8)[0] == 255);
    assert(ledger::is_bounded(receipt));
    assert(address::entry(address, 1));
    assert(!lex_before(address, end));
}

/// Compare the charge against the bytes actually emitted by the cell
/// and custody codecs. The same derivation applies to a reconstructed
/// entry when a part is replaced, erased, abandoned or restored.
fn custody_charge(
    raw: &[u8], limit: usize, unit: key_id::KeyId,
    body: u64, units: usize, extensions: u64,
) {
    let Some((receipt, part)) = address::parse_entry(raw, limit) else { return; };
    let cell = part.cell.encode();
    let reverse = custody::unit_custody_key(unit, raw);
    let charge = stock::part_charge(&part, raw, body, units, extensions);
    let ghost base = body as int + extensions + cell@.len() + part.name@.len();
    let ghost actual = base + units * (unit.0@.len() + reverse@.len());
    assert(charge is Some <==> actual <= u64::MAX);
    assert(charge matches Some(n) ==> n == actual);
    proof {
        let actual_width = unit.0@.len() + reverse@.len();
        let assumed_width = 98 + cell@.len() + part.name@.len();
        let constant_width = base + units * assumed_width;
        if ledger::is_perpetual(receipt@) {
            assert(units * actual_width == units * assumed_width + units)
                by (nonlinear_arith) requires actual_width == assumed_width + 1;
            assert(actual == constant_width + units);
        } else {
            assert(units * actual_width == units * assumed_width + 8 * units)
                by (nonlinear_arith) requires actual_width == assumed_width + 8;
            assert(actual == constant_width + 8 * units);
        }
    }
}

/// Reclamation at a reached deadline implies refusal at every successor
/// with an equal or stronger witness, even if the row is gone by then.
fn compaction_and_retry_agree(
    bytes: &[u8], stored: Option<Timestamp>, planned: Timestamp, reopened: Timestamp, sample: Timestamp, max_micros: u128,
)
    requires planned.0 <= reopened.0,
{
    let summary = inspect(bytes);
    let opened = decode(bytes);
    let checked = receipt_horizon(ReceiptKey::Visible(bytes), stored);
    assert(summary is Ok <==> opened is Ok);
    assert(checked is Ok <==> (summary matches Ok(h) && (stored is None || stored == h)));
    if let (Ok(h), Ok(key)) = (checked, opened) {
        let redacted = receipt_horizon(ReceiptKey::Redacted, h);
        assert(redacted == Ok::<Option<Timestamp>, ledger::Invalid>(h));
        let Ok(retained) = redacted else { return; };
        let at_plan = expired(retained, Some(planned));
        let at_lookup = key.expired(Some(planned));
        let after_reopen = key.expired(Some(reopened));
        let before_read = key.expired_horizon(Some(reopened));
        let fresh = key.check_window(sample, Some(reopened), max_micros);
        assert(at_plan == at_lookup);
        assert(at_plan ==> after_reopen && key is Bounded);
        assert(at_plan ==> (h matches Some(limit) && limit.0 <= planned.0));
        assert(at_plan ==> before_read == h);
        assert(at_plan ==> (fresh matches RetryWindow::Expired(t) && Some(t) == h));
    }
}

/// No stored column can make a perpetual key or a missing key collectible.
/// A redacted key with no preserved deadline remains occupied indefinitely.
fn no_invented_expiry(bytes: &[u8], stored: Timestamp, floor: Option<Timestamp>) {
    let missing = receipt_horizon(ReceiptKey::Missing, Some(stored));
    let unmarked = receipt_horizon(ReceiptKey::Missing, None);
    let redacted = receipt_horizon(ReceiptKey::Redacted, None);
    let carried = receipt_horizon(ReceiptKey::Redacted, Some(stored));
    let unbounded = expired(None, floor);
    assert(missing is Err);
    assert(unmarked == Ok::<Option<Timestamp>, ledger::Invalid>(None));
    assert(redacted == unmarked && !unbounded);
    assert(carried is Ok <==> stored.0 >= 0);
    let offered = receipt_horizon(ReceiptKey::Visible(bytes), Some(stored));
    if let Ok(h) = offered {
        assert(h == Some(stored) && is_bounded(bytes@) && stored.0 == opens(bytes@));
    }
}

fn visible_mismatch_aborts(h: Timestamp, nonce: &[u8], other: Timestamp)
    requires nonce_ok(h.0, nonce@), h != other,
{
    let id = bounded(h, nonce);
    assert(id is Ok);
    if let Ok(key) = id {
        let raw = key.as_bytes();
        let mismatch = receipt_horizon(ReceiptKey::Visible(raw), Some(other));
        let exact = receipt_horizon(ReceiptKey::Visible(raw), Some(h));
        let absent = receipt_horizon(ReceiptKey::Visible(raw), None);
        assert(mismatch is Err);
        assert(exact == Ok::<Option<Timestamp>, ledger::Invalid>(Some(h)) && absent == exact);
    }
}

/// Express the two lower bounds separately. The cap must hold at the
/// stronger bound, even if the arithmetic cannot fit in a signed timestamp.
fn fresh_window_is_exact(bytes: &[u8], sample: Timestamp, floor: Option<Timestamp>, cap: u128) {
    if let Ok(key) = decode(bytes) {
        let h = key.horizon();
        let verdict = key.check_window(sample, floor, cap);
        if let Some(t) = h {
            let ghost expired = t.0 <= sample.0 || (floor matches Some(w) && t.0 <= w.0);
            let ghost in_range = t.0 <= sample.0 + cap || (floor matches Some(w) && t.0 <= w.0 + cap);
            assert((verdict == RetryWindow::Expired(t)) <==> expired);
            assert((verdict == RetryWindow::Open) <==> (!expired && in_range));
            assert((verdict == RetryWindow::TooLong(t)) <==> (!expired && !in_range));
        } else {
            assert(verdict == RetryWindow::Open);
        }
    }
}

/// The horizon of an admitted key lies past both lower bounds, and past the stronger one by at most each of the two limits. Once
/// a folded bound reaches it, no sample and no limit admits the key again.
fn an_admitted_key_is_inside_both_limits(
    bytes: &[u8], sample: Timestamp, folded: Option<Timestamp>, longest: u128, history: u128, later: Timestamp, reached: Timestamp,
) {
    if let Ok(key) = decode(bytes) {
        let verdict = key_admission::judge_key(&key, sample, folded, longest, history);
        let Some(h) = key.horizon() else {
            assert(verdict == RetryWindow::Open);
            return;
        };
        let ghost lower = if folded matches Some(w) && sample.0 < w.0 { (folded->0).0 } else { sample.0 };
        if let RetryWindow::Open = verdict {
            assert(sample.0 < h.0 && (folded matches Some(w) ==> w.0 < h.0));
            assert(h.0 - lower <= longest && h.0 - lower <= history);
        }
        if h.0 <= reached.0 {
            let again = key_admission::judge_key(&key, later, Some(reached), longest, history);
            assert(again == RetryWindow::Expired(h));
        }
    }
}

/// A fresh-sample refusal alone cannot justify discarding a receipt.
fn fresh_sample_does_not_change_the_prior_lookup(h: Timestamp, nonce: &[u8], folded: Timestamp)
    requires nonce_ok(h.0, nonce@), folded.0 < h.0,
{
    let b = bounded(h, nonce);
    assert(b is Ok);
    if let Ok(id) = b {
        let key = RetryIdentity::Bounded(id);
        let status = key.expired_horizon(Some(folded));
        let fresh = key.check_window(h, Some(folded), 0);
        assert(status is None && fresh == RetryWindow::Expired(h));
    }
}

spec fn page(heights: Seq<Option<Timestamp>>) -> flush::Rows<()> {
    Seq::new(heights.len(), |i: int| Ok(heights[i]))
}

spec fn eligible(heights: Seq<Option<Timestamp>>, floor: Option<Timestamp>) -> bool {
    exists|i: int| 0 <= i < heights.len() && ledger::reached(#[trigger] heights[i], floor)
}

/// Exercise the production page fold with a concrete read projection.
fn summarize(prior: Option<Timestamp>, values: &[Option<Timestamp>]) -> (out: Option<Timestamp>)
    ensures forall|w: Option<Timestamp>| #[trigger] ledger::reached(out, w) == (ledger::reached(prior, w) || eligible(values@, w)),
{
    let read = |i: usize| -> (reply: Result<Option<Timestamp>, ()>)
        requires i < values@.len(),
        ensures reply == Ok(values@[i as int]),
    { Ok(values[i]) };
    let ghost rows = page(values@);
    assert(flush::observations(read, rows));
    let found = flush::observe(prior, values.len(), read);
    assert(found is Ok);
    assert forall|w: Option<Timestamp>| flush::due(rows, rows.len() as int, w)
        == #[trigger] eligible(values@, w) by {
        if eligible(values@, w) {
            let i = choose|i: int| 0 <= i < values@.len() && ledger::reached(#[trigger] values@[i], w);
            assert(rows[i] == Ok(values@[i]));
        }
    }
    found.unwrap()
}

/// This observation language asks only whether some receipt in the file
/// is due. Distinct file summaries are distinguished by a single floor,
/// even if one of the files contains only perpetual receipts.
fn file_summary_quotient(left: &[Option<Timestamp>], right: &[Option<Timestamp>]) {
    let a = summarize(None, left);
    let b = summarize(None, right);
    let witness = ledger::earlier_horizon(a, b);
    let first = expired(a, witness);
    let second = expired(b, witness);
    assert(a != b ==> first != second && eligible(left@, witness) != eligible(right@, witness));
    assert forall|w: Option<Timestamp>| a == b implies #[trigger] eligible(left@, w) == eligible(right@, w) by {
        assert(eligible(left@, w) == ledger::reached(a, w));
        assert(eligible(right@, w) == ledger::reached(b, w));
    }
    assert((a == b) <==> (forall|w: Option<Timestamp>| #[trigger] eligible(left@, w) == eligible(right@, w)));
}

/// The physical page boundary does not change the file statistic.
fn split_file(left: &[Option<Timestamp>], right: &[Option<Timestamp>], all: &[Option<Timestamp>])
    requires all@ == left@ + right@,
{
    let a = summarize(None, left);
    let b = summarize(None, right);
    let streamed = summarize(a, right);
    let combined = ledger::earlier_horizon(a, b);
    let direct = summarize(None, all);
    let w = ledger::earlier_horizon(combined, direct);
    assert(eligible(all@, w) == (eligible(left@, w) || eligible(right@, w))) by {
        if eligible(all@, w) {
            let i = choose|i: int| 0 <= i < all@.len() && ledger::reached(#[trigger] all@[i], w);
            if i < left@.len() {
                assert(all@[i] == left@[i]);
            } else {
                assert(all@[i] == right@[i - left@.len()]);
            }
        }
        if eligible(right@, w) {
            let i = choose|i: int| 0 <= i < right@.len() && ledger::reached(#[trigger] right@[i], w);
            assert(all@[i + left@.len()] == right@[i]);
        }
        if eligible(left@, w) {
            let i = choose|i: int| 0 <= i < left@.len() && ledger::reached(#[trigger] left@[i], w);
            assert(all@[i] == left@[i]);
        }
    }
    assert(ledger::reached(combined, w) == ledger::reached(direct, w));
    assert(combined == direct);
    let test = ledger::earlier_horizon(streamed, combined);
    assert(ledger::reached(streamed, test) == ledger::reached(combined, test));
    assert(streamed == direct);
}

/// Every allowed deadline and the perpetual case are realized by one
/// canonical key. The quotient has no unreachable threshold values.
fn singleton_threshold(threshold: Option<Timestamp>)
    requires threshold matches Some(t) ==> t.0 >= 0,
{
    let nonce = [1u8; 16];
    assert(nonce@[0] != 0);
    let key = match threshold {
        Some(h) => {
            let opened = bounded(h, &nonce);
            assert(opened is Ok);
            let Ok(key) = opened else { return };
            RetryIdentity::Bounded(key)
        },
        None => {
            let opened = perpetual(&nonce);
            assert(opened is Ok);
            let Ok(key) = opened else { return };
            RetryIdentity::Perpetual(key)
        },
    };
    let checked = receipt_horizon(ReceiptKey::Visible(key.as_bytes()), None);
    assert(checked == Ok::<Option<Timestamp>, ledger::Invalid>(threshold));
    let Ok(column) = checked else { return };
    let page = [column];
    let summary = summarize(None, &page);
    let w = ledger::earlier_horizon(summary, threshold);
    assert(ledger::reached(summary, w) == ledger::reached(threshold, w));
    assert(summary == threshold);
}

proof fn filter_changes(values: Seq<Option<Timestamp>>, floor: Option<Timestamp>)
    ensures ({
        let kept = values.filter(ledger::survives(|t: Option<Timestamp>| t, floor));
        &&& kept.len() <= values.len()
        &&& (kept.len() < values.len()) == eligible(values, floor)
        &&& (kept != values) == eligible(values, floor)
    }),
    decreases values.len(),
{
    let live = ledger::survives(|t: Option<Timestamp>| t, floor);
    if values.len() == 0 {
        assert(values.filter(live) =~= values);
    } else {
        let prefix = values.drop_last();
        let last = values.last();
        filter_changes(prefix, floor);
        assert(values =~= prefix.push(last));
        prefix.lemma_filter_push(last, live);
        assert(eligible(values, floor) == (eligible(prefix, floor) || ledger::reached(last, floor)));
    }
}

/// The summary sends the planner to exactly those files whose receipt
/// pass changes the physical row sequence at this witnessed bound.
fn summary_drives_filter(values: &mut Vec<Option<Timestamp>>, floor: Option<Timestamp>) {
    let summary = summarize(None, values.as_slice());
    let due = expired(summary, floor);
    let read = |t: &Option<Timestamp>| -> (answer: Option<Timestamp>)
        ensures answer == *t,
    { *t };
    let ghost view = |t: Option<Timestamp>| t;
    proof { filter_changes(values@, floor); }
    assert(ledger::column(read, view));
    ledger::retain_unexpired(values, floor, read);
    assert(due == (values@ != old(values)@));
    assert(due == (values@.len() < old(values)@.len()));
    let remaining = summarize(None, values.as_slice());
    let again = expired(remaining, floor);
    proof {
        absorb_rewrite(old(values)@, view, floor, floor);
        filter_changes(values@, floor);
    }
    assert(!again);
}

spec fn newly_due(files: Seq<Option<Timestamp>>, now: Option<Timestamp>, later: Option<Timestamp>) -> bool {
    exists|i: int| 0 <= i < files.len() && !ledger::reached(#[trigger] files[i], now)
        && ledger::reached(files[i], later)
}

fn catalog(files: &[Option<Timestamp>], floor: Option<Timestamp>) -> (out: jobs::ReceiptWork)
    ensures
        out.rewrite_pending == eligible(files@, floor),
        !ledger::reached(out.next_witness, floor),
        forall|w: Option<Timestamp>| #[trigger] ledger::reached(out.next_witness, w)
            == newly_due(files@, floor, w),
{
    let read = |t: &Option<Timestamp>| -> (answer: Option<Timestamp>)
        ensures answer == *t,
    { *t };
    let ghost view = |t: Option<Timestamp>| t;
    assert(ledger::column(read, view));
    let work = jobs::from_summaries(files, floor, read);
    assert forall|w: Option<Timestamp>| ledger::reached(work.next_witness, w)
        == #[trigger] newly_due(files@, floor, w) by {
        if newly_due(files@, floor, w) {
            let i = choose|i: int| 0 <= i < files@.len() && !ledger::reached(#[trigger] files@[i], floor)
                && ledger::reached(files@[i], w);
            assert(files@[i] is Some);
        }
    }
    work
}

/// Before the first witnessed floor, the writer's due report can reuse
/// the same scan. Every bounded horizon is then a future horizon.
fn catalog_wake(files: &[Option<Timestamp>]) {
    let genesis = witness::HeadWitness::default();
    let work = catalog(files, genesis.0);
    let earliest = summarize(None, files);
    let test = ledger::earlier_horizon(work.next_witness, earliest);
    assert(ledger::reached(work.next_witness, test) == ledger::reached(earliest, test));
    assert(!work.rewrite_pending && work.next_witness == earliest);
}

/// At a fixed planning root, the two fields are the exact quotient for
/// current work and newly due files at every possible stronger floor.
fn catalog_quotient(left: &[Option<Timestamp>], right: &[Option<Timestamp>], floor: Option<Timestamp>) {
    let a = catalog(left, floor);
    let b = catalog(right, floor);
    let test = ledger::earlier_horizon(a.next_witness, b.next_witness);
    assert(a.next_witness != b.next_witness ==> covers(test, floor));
    assert(a.next_witness != b.next_witness ==>
        ledger::reached(a.next_witness, test) != ledger::reached(b.next_witness, test));
    assert(a.next_witness != b.next_witness ==> newly_due(left@, floor, test) != newly_due(right@, floor, test));
    assert forall|w: Option<Timestamp>| a == b && covers(w, floor) implies
        #[trigger] newly_due(left@, floor, w) == newly_due(right@, floor, w) by {
        assert(ledger::reached(a.next_witness, w) == newly_due(left@, floor, w));
        assert(ledger::reached(b.next_witness, w) == newly_due(right@, floor, w));
    }
    assert((a == b) <==> (eligible(left@, floor) == eligible(right@, floor)
        && forall|w: Option<Timestamp>| covers(w, floor) ==>
            #[trigger] newly_due(left@, floor, w) == newly_due(right@, floor, w)));
}

/// Keeping only the minimum file horizon loses the future wake.
fn pending_does_not_hide_the_next_wake(now: Timestamp, later: Timestamp)
    requires 0 <= now.0 < later.0,
{
    let due = [Some(now)];
    let future = [Some(later)];
    let both = [Some(now), Some(later)];
    let a = catalog(&due, Some(now));
    let b = catalog(&future, Some(now));
    let c = catalog(&both, Some(now));
    let first = summarize(None, &due);
    let second = summarize(None, &both);
    assert(due@[0] == Some(now) && future@[0] == Some(later));
    assert(both@[0] == Some(now) && both@[1] == Some(later));
    assert(ledger::reached(first, Some(now)) && ledger::reached(second, Some(now)));
    assert(ledger::reached(first, first) && ledger::reached(second, second));
    assert(!ledger::reached(a.next_witness, a.next_witness));
    assert(ledger::reached(b.next_witness, Some(later)) && ledger::reached(c.next_witness, Some(later)));
    assert(ledger::reached(b.next_witness, b.next_witness) && ledger::reached(c.next_witness, c.next_witness));
    assert(first == second && first == Some(now));
    assert(a.rewrite_pending && a.next_witness is None);
    assert(!b.rewrite_pending && b.next_witness == Some(later));
    assert(c.rewrite_pending && c.next_witness == Some(later));
}

/// A recovered root has folded every planning root still visible to it.
/// The plans themselves may have completed in any order.
spec fn covers(recovered: Option<Timestamp>, plan: Option<Timestamp>) -> bool {
    match plan {
        None => true,
        Some(f) => recovered matches Some(w) && f.0 <= w.0,
    }
}

/// Interrupt after every frame, including a frame with no clock evidence.
/// The recovered floor covers every input and is itself one of them.
fn restart_each_frame(initial: Option<Timestamp>, frames: &[Option<Timestamp>])
    -> (out: witness::HeadWitness)
    ensures
        covers(out.0, initial),
        forall|i: int| 0 <= i < frames@.len() ==> covers(out.0, #[trigger] frames@[i]),
        out.0 == initial || exists|i: int| 0 <= i < frames@.len() && out.0 == #[trigger] frames@[i],
{
    let start = witness::HeadWitness(initial);
    let mut folded = witness::reopened(start.persisted());
    let mut at = 0;
    while at < frames.len()
        invariant
            at <= frames@.len(),
            covers(folded.0, initial),
            forall|i: int| 0 <= i < at ==> covers(folded.0, #[trigger] frames@[i]),
            folded.0 == initial || exists|i: int| 0 <= i < at && folded.0 == #[trigger] frames@[i],
        decreases frames@.len() - at,
    {
        if let Some(lo) = frames[at] {
            folded.witness(lo);
        }
        folded = witness::reopened(folded.persisted());
        at += 1;
    }
    folded
}

/// Every earlier witness justifies the same expiry after replacement.
/// Conversely, an expiry needs an actual witness from the prefix or
/// the suffix. Reopening alone can never create one.
fn expiry_after_restart(
    bytes: &[u8], root: Option<Timestamp>, frames: &[Option<Timestamp>],
    sample: Timestamp, cap: u128,
) {
    let recovered = restart_each_frame(root, frames);
    if let Ok(key) = decode(bytes) {
        let deadline = key.horizon();
        let before = key.expired(root);
        let after = key.expired(recovered.0);
        let reply = key.expired_horizon(recovered.0);
        let fresh = key.check_window(sample, recovered.0, cap);
        assert(after <==> (before || exists|i: int| 0 <= i < frames@.len()
            && ledger::reached(deadline, #[trigger] frames@[i])));
        assert(after ==> reply == deadline && deadline is Some);
        assert(after ==> (fresh matches RetryWindow::Expired(t) && Some(t) == deadline));
    }
}

proof fn absorb_rewrite<T>(
    rows: Seq<T>, deadlines: ledger::Deadlines<T>,
    plan: Option<Timestamp>, recovered: Option<Timestamp>,
)
    requires covers(recovered, plan),
    ensures
        rows.filter(ledger::survives(deadlines, plan)).filter(ledger::survives(deadlines, recovered))
            == rows.filter(ledger::survives(deadlines, recovered)),
    decreases rows.len(),
{
    let first = ledger::survives(deadlines, plan);
    let last = ledger::survives(deadlines, recovered);
    if rows.len() == 0 {
        assert(rows.filter(first) =~= rows);
    } else {
        let earlier = rows.drop_last();
        let row = rows.last();
        absorb_rewrite(earlier, deadlines, plan, recovered);
        assert(rows =~= earlier.push(row));
        earlier.lemma_filter_push(row, first);
        earlier.lemma_filter_push(row, last);
        earlier.filter(first).lemma_filter_push(row, last);
        assert(last(row) ==> first(row));
    }
}

/// Run the production filter over arbitrary prior passes, then the
/// recovered root. The final rows agree exactly with a single pass,
/// including duplicates and the relative order of equal-time events.
fn successive_jobs<T, Read: Fn(&T) -> Option<Timestamp> + Copy>(
    rows: &mut Vec<T>, plans: &[Option<Timestamp>], recovered: Option<Timestamp>,
    read: Read, deadlines: Ghost<ledger::Deadlines<T>>,
)
    requires
        ledger::column(read, deadlines@),
        forall|i: int| 0 <= i < plans@.len() ==> covers(recovered, #[trigger] plans@[i]),
    ensures final(rows)@ == old(rows)@.filter(ledger::survives(deadlines@, recovered)),
{
    let mut at = 0;
    while at < plans.len()
        invariant
            at <= plans@.len(),
            ledger::column(read, deadlines@),
            forall|i: int| 0 <= i < plans@.len() ==> covers(recovered, #[trigger] plans@[i]),
            rows@.filter(ledger::survives(deadlines@, recovered))
                == old(rows)@.filter(ledger::survives(deadlines@, recovered)),
        decreases plans@.len() - at,
    {
        proof { absorb_rewrite(rows@, deadlines@, plans@[at as int], recovered); }
        ledger::retain_unexpired(rows, plans[at], read);
        at += 1;
    }
    ledger::retain_unexpired(rows, recovered, read);
}

/// The covering condition is necessary for nonnegative planning roots.
/// A single real bounded key at the planning instant witnesses every
/// rollback past that instant, including a forgotten floor.
fn rollback_loses_a_live_receipt(h: Timestamp, nonce: &[u8], restored: Option<Timestamp>)
    requires nonce_ok(h.0, nonce@), !covers(restored, Some(h)),
{
    let b = bounded(h, nonce);
    assert(b is Ok);
    if let Ok(key) = b {
        let opened = receipt_horizon(ReceiptKey::Visible(key.as_bytes()), None);
        assert(opened == Ok::<Option<Timestamp>, ledger::Invalid>(Some(h)));
        let column = Some(key.horizon());
        let mut compacted = Vec::new();
        let mut uninterrupted = Vec::new();
        compacted.push(column);
        uninterrupted.push(column);
        let read = |t: &Option<Timestamp>| -> (answer: Option<Timestamp>)
            ensures answer == *t,
        { *t };
        let ghost view = |t: Option<Timestamp>| t;
        assert(ledger::column(read, view));
        proof {
            Seq::<Option<Timestamp>>::empty().lemma_filter_push(column, ledger::survives(view, Some(h)));
            Seq::<Option<Timestamp>>::empty().lemma_filter_push(column, ledger::survives(view, restored));
        }
        ledger::retain_unexpired(&mut compacted, Some(h), read);
        ledger::retain_unexpired(&mut uninterrupted, restored, read);
        let refused = key.expired(restored);
        assert(!refused && compacted@.len() == 0 && uninterrupted@.len() == 1);
    }
}

fn malformed_cannot_be_perpetual(bytes: &[u8]) {
    let summary = inspect(bytes);
    let opened = decode(bytes);
    if bytes.len() < 17 || bytes.len() > 64 || (bytes[0] > 0 && bytes[0] < 128)
        || (bytes[0] >= 128 && bytes.len() < 24)
    {
        assert(opened is Err && summary is Err);
    }
    assert(bytes@.len() > 0 && bytes@[0] == 0 && !nonzero(bytes@.skip(1))
        ==> opened is Err && summary is Err);
    assert(bytes@.len() >= 8 && bytes@[0] >= 128 && !nonzero(bytes@.skip(8))
        ==> opened is Err && summary is Err);
}

}

fn main() {}
