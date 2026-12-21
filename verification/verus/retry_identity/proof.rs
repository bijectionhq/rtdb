#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;

#[path = "../../../rust/crates/value/src/retry_identity/ledger.rs"]
mod ledger;

use ledger::{ReceiptKey, RetryIdentity, RetryWindow, bounded, decode, expired, inspect, is_bounded,
    is_perpetual, nonce_ok, nonzero, opens, payload_ok, perpetual, prefix, receipt_horizon};
use timestamp::Timestamp;
use vstd::prelude::*;

verus! {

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

/// A recovered root has folded every planning root still visible to it.
/// The plans themselves may have completed in any order.
spec fn covers(recovered: Option<Timestamp>, plan: Option<Timestamp>) -> bool {
    match plan {
        None => true,
        Some(f) => recovered matches Some(w) && f.0 <= w.0,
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
        ledger::retain_unexpired(rows, plans[at], read, deadlines);
        at += 1;
    }
    ledger::retain_unexpired(rows, recovered, read, deadlines);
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
        ledger::retain_unexpired(&mut compacted, Some(h), read, Ghost(view));
        ledger::retain_unexpired(&mut uninterrupted, restored, read, Ghost(view));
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
