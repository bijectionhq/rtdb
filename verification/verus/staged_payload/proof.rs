#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_format;

#[path = "../../../rust/crates/value/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/format/src/cow_page/reference.rs"]
mod cow_page;

#[path = "../../../rust/crates/fold-persisted/src/history/staging/pages.rs"]
mod pages;

#[path = "../../../rust/crates/fold-persisted/src/history/staging/extensions.rs"]
mod extensions;

#[path = "../../../rust/crates/writer/src/publication/balance.rs"]
mod balance;

use vstd::prelude::*;

verus! {

spec fn radix(k: int) -> int
    decreases k,
{
    if k <= 0 { 1 } else { 128 * radix(k - 1) }
}

/// A present length occupies exactly the least positive number of
/// seven-bit groups that can represent it, including length zero.
proof fn smallest_width(n: int)
    requires n >= 0,
    ensures
        1 <= extensions::width(n),
        n < radix(extensions::width(n)),
        extensions::width(n) > 1 ==> n >= radix(extensions::width(n) - 1),
    decreases n,
{
    if n >= 128 {
        smallest_width(n / 128);
        assert(radix(extensions::width(n)) == 128 * radix(extensions::width(n / 128)));
        assert(radix(extensions::width(n / 128)) == 128 * radix(extensions::width(n / 128) - 1));
    } else {
        assert(radix(0) == 1);
        assert(radix(1) == 128);
    }
}

/// Growth applied to a previous charge agrees exactly with recomputing
/// the descriptor after installing a lease, including overflow.
fn renew_extension(
    body: u64, protected: bool, prefix: Option<u64>, fold: Option<u64>, leased: bool,
) {
    let before = extensions::charge(body, protected, prefix, fold, leased);
    let after = extensions::charge(body, protected, prefix, fold, true);
    let extra = extensions::renewal_growth(leased);
    if let Some(charge) = before {
        let next = charge.checked_add(extra);
        assert(next == after);
    } else {
        assert(after is None);
    }
}

/// When the held charge includes the old extension, revising just the
/// lease delta is equivalent to replacing that entire slot. This also
/// covers overflow of the new extension or of the replacement itself.
fn renew_balance(
    used: u64, held: u64, limit: u64, body: u64, protected: bool,
    prefix: Option<u64>, fold: Option<u64>, leased: bool,
) {
    let Some(old) = extensions::charge(body, protected, prefix, fold, leased) else { return; };
    if held > used || old > held { return; }
    let delta = extensions::renewal_growth(leased);
    let update = balance::revise(used, 0, delta, limit);
    let Some(next) = extensions::charge(body, protected, prefix, fold, true) else {
        assert(update matches Err(balance::Refusal::Exhausted));
        return;
    };
    let Some(replacement) = (held - old).checked_add(next) else {
        assert(update matches Err(balance::Refusal::Exhausted));
        return;
    };
    let full = balance::revise(used, held, replacement, limit);
    assert(update == full);
}

fn extension_presence() {
    let absent = extensions::charge(0, false, None, None, false);
    let empty = extensions::charge(0, false, None, Some(0), false);
    let short = extensions::charge(0, false, Some(127), None, false);
    let longer = extensions::charge(0, false, Some(128), None, false);
    assert(absent == Some(0) && empty == Some(2));
    assert(extensions::width(1) == 1);
    assert(short == Some(129) && longer == Some(131));
}

proof fn projected(root: cow_page::Reference)
    ensures
        root.wire().take(8) == cow_page::MAGIC@,
        root.wire().subrange(8, 24) == root.database@,
        root.wire().subrange(24, 32) == big_endian::bytes(root.sequence),
        root.wire().subrange(32, 64) == root.digest@,
        root.wire().subrange(64, 72) == big_endian::bytes(root.length),
        root.wire()[72] == root.height,
        root.wire().skip(73) == root.summary@,
        big_endian::value(root.wire().skip(64)) == root.length,
{
    assert(root.wire().take(8) =~= cow_page::MAGIC@);
    assert(root.wire().subrange(8, 24) =~= root.database@);
    assert(root.wire().subrange(24, 32) =~= big_endian::bytes(root.sequence));
    assert(root.wire().subrange(32, 64) =~= root.digest@);
    assert(root.wire().subrange(64, 72) =~= big_endian::bytes(root.length));
    assert(root.wire().skip(73) =~= root.summary@);
    assert(root.wire().skip(64).take(8) =~= big_endian::bytes(root.length));
    big_endian::value_bytes(root.length);
}

/// The byte grammar identifies every projected field, including the
/// allocation sequence at full width and the entire arbitrary summary.
proof fn unique_reference(left: cow_page::Reference, right: cow_page::Reference)
    requires left.wire() == right.wire(),
    ensures
        left.database@ == right.database@, left.sequence == right.sequence,
        left.digest@ == right.digest@, left.height == right.height,
        left.length == right.length, left.summary@ == right.summary@,
{
    projected(left);
    projected(right);
    big_endian::value_bytes(left.sequence);
    big_endian::value_bytes(right.sequence);
    big_endian::value_bytes(left.length);
    big_endian::value_bytes(right.length);
}

fn reference_round_trip(root: cow_page::Reference) {
    let bytes = root.encode();
    assert(bytes@.take(8) =~= seq![82u8, 84u8, 68u8, 66u8, 67u8, 79u8, 87u8, 50u8]);
    proof { projected(root); }
    let opened = cow_page::decode(&bytes);
    assert(opened is Ok <==> root.valid());
    if let Ok(reopened) = opened {
        proof { unique_reference(root, reopened); }
        assert(root.database@ == reopened.database@ && root.sequence == reopened.sequence);
        assert(root.digest@ == reopened.digest@ && root.length == reopened.length);
        assert(root.height == reopened.height && root.summary@ == reopened.summary@);
    }
}

/// Exactly one image for each accepted reference. A direct reference
/// has an empty summary and fits a one-byte protobuf length and field tag.
fn canonical_reference(bytes: &[u8]) {
    if let Ok(root) = cow_page::decode(bytes) {
        let recoded = root.encode();
        assert(recoded@ == bytes@);
        if root.summary.is_empty() {
            assert(bytes@.len() < 128);
            assert(bytes@.len() + 2 == 75);
        }
    }
}

/// Project the observations made by the two physical readers. Page
/// authenticity and uniqueness of allocated object names stay external.
#[derive(Clone, Copy)]
enum Source<'a> {
    Row(&'a [u8], usize),
    Direct(u64, u8, &'a [u8]),
}

spec fn count(size: u64) -> int {
    if size == 0 { 1 } else { (size as int + 65535) / 65536 }
}

spec fn unpaid(size: u64, index: int) -> int {
    if 65536 * index < size { size as int - 65536 * index } else { 0 }
}

spec fn expected(row: Source, size: u64, direct: bool, index: int) -> bool {
    let length = if index + 1 == count(size) { size - 65536 * index } else { 65536int };
    &&& 0 <= index < count(size)
    &&& match row {
        Source::Row(key, n) => !direct && n == length && key@ == big_endian::bytes(index as u64),
        Source::Direct(n, h, summary) =>
            direct && size > 0 && n == length && h == 0 && summary@.len() == 0,
    }
}

spec fn canonical(rows: Seq<Source>, size: u64, direct: bool) -> bool {
    &&& rows.len() == count(size)
    &&& forall|i: int| 0 <= i < rows.len() ==> expected(#[trigger] rows[i], size, direct, i)
}

/// The byte countdown is a refinement of the closed-form grammar,
/// including an exact multiple of 64 KiB and each empty-body convention.
fn visit(
    size: u64, direct: bool, rows: &[Source],
) -> (out: Option<u64>)
    ensures
        out is Some <==> canonical(rows@, size, direct),
        out matches Some(total) ==> total == size,
{
    let mut cursor = pages::begin(size);
    let mut i = 0;
    let mut total = 0u64;
    while i < rows.len()
        invariant
            i <= rows@.len(),
            i <= count(size),
            cursor.valid(),
            cursor.ordinal() == i,
            cursor.left() == unpaid(size, i as int),
            total + cursor.left() == size,
            forall|j: int| 0 <= j < i ==> expected(#[trigger] rows@[j], size, direct, j),
        decreases rows@.len() - i,
    {
        let ghost prior = cursor;
        let (ok, length) = match rows[i] {
            Source::Row(key, n) => (!direct && cursor.tree_row(key, n), n as u64),
            Source::Direct(n, height, summary) => (direct && cursor.protected(n, height, summary), n),
        };
        assert(ok <==> expected(rows@[i as int], size, direct, i as int));
        if !ok { return None; }
        assert(prior.left() == length + unpaid(size, i + 1));
        total += length;
        i += 1;
    }
    if !cursor.complete() { return None; }
    Some(total)
}

/// Every accepted protected inventory has exactly the reference
/// charge used at Stage, including at the largest representable size.
fn reference_stock(size: u64, rows: &[Source]) {
    let charge = pages::reference_bytes(size);
    let opened = visit(size, true, rows);
    if let Some(total) = opened {
        assert(rows@.len() > 0);
        assert(expected(rows@[0], size, true, 0));
        assert(size > 0);
        assert(total == size && charge == 75 * rows@.len());
    }
    assert(charge == 0 <==> size == 0);
}

spec fn amount(chunks: Seq<u64>) -> int
    decreases chunks.len(),
{
    if chunks.len() == 0 { 0 } else { chunks.last() as int + amount(chunks.drop_last()) }
}

proof fn contribution(charges: Seq<u64>, slot: int, next: u64)
    requires 0 <= slot < charges.len(),
    ensures
        charges[slot] <= amount(charges),
        amount(charges.update(slot, next)) == amount(charges) - charges[slot] + next,
    decreases charges.len(),
{
    if slot + 1 == charges.len() {
        assert(charges.update(slot, next).drop_last() =~= charges.drop_last());
        nonnegative(charges.drop_last());
    } else {
        contribution(charges.drop_last(), slot, next);
        assert(charges.update(slot, next).drop_last() =~= charges.drop_last().update(slot, next));
    }
}

proof fn nonnegative(xs: Seq<u64>)
    ensures amount(xs) >= 0,
    decreases xs.len(),
{
    if xs.len() > 0 { nonnegative(xs.drop_last()); }
}

#[derive(Clone, Copy)]
struct Edit {
    slot: usize,
    charge: u64,
    limit: u64,
}

spec fn replay(start: Seq<u64>, edits: Seq<Edit>) -> Seq<u64>
    decreases edits.len(),
{
    if edits.len() == 0 { start } else {
        let held = replay(start, edits.drop_last());
        let edit = edits.last();
        let used = amount(held);
        let room = if used < edit.limit { edit.limit - used } else { 0int };
        if edit.charge - held[edit.slot as int] <= room {
            held.update(edit.slot as int, edit.charge)
        } else {
            held
        }
    }
}

/// Any sequence of replacements and releases, including changed limits
/// and refused edits. Slot identity here is the caller's directory lookup.
fn settlement(parts: usize, edits: &[Edit]) -> (out: (u64, Vec<u64>))
    requires forall|i: int| 0 <= i < edits@.len() ==> #[trigger] edits@[i].slot < parts,
    ensures
        out.1@.len() == parts, amount(out.1@) == out.0,
        out.1@ == replay(Seq::new(parts as nat, |_: int| 0u64), edits@),
{
    let mut charges: Vec<u64> = Vec::new();
    while charges.len() < parts
        invariant
            charges@.len() <= parts, amount(charges@) == 0,
            forall|i: int| 0 <= i < charges@.len() ==> #[trigger] charges@[i] == 0,
        decreases parts - charges.len(),
    {
        let ghost prior = charges@;
        charges.push(0);
        assert(charges@.drop_last() =~= prior);
    }
    let ghost empty = Seq::new(parts as nat, |_: int| 0u64);
    assert(charges@ =~= empty);
    let mut used = 0u64;
    let mut i = 0;
    while i < edits.len()
        invariant
            i <= edits@.len(), charges@.len() == parts,
            amount(charges@) == used,
            charges@ == replay(empty, edits@.take(i as int)),
            forall|j: int| 0 <= j < edits@.len() ==> #[trigger] edits@[j].slot < parts,
        decreases edits.len() - i,
    {
        let edit = edits[i];
        let held = charges[edit.slot];
        assert(edits@.take(i + 1).drop_last() =~= edits@.take(i as int));
        assert(edits@.take(i + 1).last() == edit);
        proof { contribution(charges@, edit.slot as int, edit.charge); }
        let result = balance::revise(used, held, edit.charge, edit.limit);
        assert(result is Ok <==> edit.charge - held <= balance::available(used, edit.limit));
        if let Ok(next) = result {
            let installed = balance::permits(used, next, edit.limit);
            assert(installed);
            assert(next <= used || next <= edit.limit);
            charges.set(edit.slot, edit.charge);
            used = next;
        } else {
            assert(edit.charge > held);
        }
        i += 1;
    }
    assert(edits@.take(i as int) =~= edits@);
    (used, charges)
}

/// Every pair of representable distinct balances has a distinguishing
/// growth request if a free slot and any positive budget are available.
fn balance_witness(low: u64, high: u64)
    requires low < high,
{
    let limit = low + 1;
    let fits = balance::revise(low, 0, 1, limit);
    let refused = balance::revise(high, 0, 1, limit);
    assert(fits == Ok(limit));
    assert(refused matches Err(balance::Refusal::Exhausted));
}

/// Even with the total fixed, an exact replacement observes which
/// part contributed which charge. The total alone cannot decide it.
fn contribution_witness(used: u64, low: u64, high: u64)
    requires low < high <= used,
{
    let fits = balance::revise(used, high, high, used);
    let refused = balance::revise(used, low, high, used);
    assert(fits == Ok(used));
    assert(refused matches Err(balance::Refusal::Exhausted));
}

/// The projected retirement loop permits every affordable sequence of
/// charges with a zero limit and returns precisely its total.
fn retire(used: u64, charges: &[u64]) -> (out: Option<(u64, u64)>)
    ensures
        out is Some <==> amount(charges@) <= used,
        out matches Some((left, released)) ==> released == amount(charges@) && left + released == used,
{
    let mut remaining = used;
    let mut i = 0;
    while i < charges.len()
        invariant
            i <= charges@.len(),
            remaining <= used,
            remaining + amount(charges@.take(i as int)) == used,
        decreases charges.len() - i,
    {
        assert(charges@.take(i + 1).drop_last() =~= charges@.take(i as int));
        assert(charges@.take(i + 1).last() == charges@[i as int]);
        let Ok(next) = balance::revise(remaining, charges[i], 0, 0) else {
            proof { prefix_cost(charges@, i + 1); }
            return None;
        };
        remaining = next;
        i += 1;
    }
    assert(charges@.take(i as int) =~= charges@);
    Some((remaining, used - remaining))
}

proof fn prefix_cost(xs: Seq<u64>, n: int)
    requires 0 <= n <= xs.len(),
    ensures amount(xs.take(n)) <= amount(xs),
    decreases xs.len() - n,
{
    if n < xs.len() {
        prefix_cost(xs.drop_last(), n);
        assert(xs.take(n) =~= xs.drop_last().take(n));
    } else {
        assert(xs.take(n) =~= xs);
    }
}

proof fn capacity(chunks: Seq<u64>)
    requires forall|i: int| 0 <= i < chunks.len() ==> #[trigger] chunks[i] <= 65536,
    ensures amount(chunks) <= 65536 * chunks.len(),
    decreases chunks.len(),
{
    if chunks.len() > 0 {
        assert(chunks[chunks.len() - 1] <= 65536);
        capacity(chunks.drop_last());
    }
}

/// Any other decomposition of these bytes into payloads of at most
/// 64 KiB needs at least this much direct-reference stock.
fn minimum_charge(size: u64, Ghost(chunks): Ghost<Seq<u64>>)
    requires
        amount(chunks) == size,
        forall|i: int| 0 <= i < chunks.len() ==> #[trigger] chunks[i] <= 65536,
{
    proof { capacity(chunks); }
    let charge = pages::reference_bytes(size);
    assert(charge <= 75 * chunks.len());
}

/// Counting bytes and references would accept these two equally.
/// Only one of the two sequences is a valid publication.
fn equal_cost_is_insufficient() {
    let good = [Source::Direct(65536, 0, &[]), Source::Direct(1, 0, &[])];
    let short = [Source::Direct(65535, 0, &[]), Source::Direct(2, 0, &[])];
    let ok = visit(65537, true, &good);
    let bad = visit(65537, true, &short);
    assert(expected(good@[0], 65537, true, 0));
    assert(expected(good@[1], 65537, true, 1));
    assert forall|i: int| 0 <= i < 2 implies expected(#[trigger] good@[i], 65537, true, i) by {
        assert(i == 0 || i == 1);
    }
    assert(ok == Some(65537));
    assert(!expected(short@[0], 65537, true, 0));
    assert(bad is None);
}

} // verus!

fn main() {}
