#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_cow_tree;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/framing.rs"]
pub mod framing;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/value/src/codec.rs"]
pub mod codec;

#[path = "../../../rust/crates/scalar/src/varint.rs"]
mod varint;

#[path = "../../../rust/crates/cow-tree/src/cow_page/stored.rs"]
pub mod stored;

#[path = "../../../rust/crates/cow-tree/src/cow_page/reference.rs"]
mod cow_page;

#[path = "../../../rust/crates/fold-persisted/src/history/staging/pages.rs"]
mod pages;

#[path = "../../../rust/crates/fold-persisted/src/history/staging/extensions.rs"]
mod extensions;

#[path = "../../../rust/crates/fold-persisted/src/history/staging/fold_evidence.rs"]
mod fold_evidence;

#[path = "../../../rust/crates/writer-index/src/publication/balance.rs"]
mod balance;

use balance::{amount, nonnegative};
use codec::{Image, Pair, image, image_spec};
use vstd::prelude::*;

verus! {

fn prefix_round_trip(database: [u8; 16], through: Option<u64>) {
    let (bytes, limit) = fold_evidence::write_prefix(database, through);
    let read = fold_evidence::read_prefix(bytes, limit);
    assert(read matches Some((id, mark)) && id@ == database@ && mark == through);
}

fn canonical_prefix(database: Option<Vec<u8>>, through: Option<u64>) {
    let ghost original = database;
    let Some((id, mark)) = fold_evidence::read_prefix(database, through) else {
        assert(original is None || original->0@.len() != 16);
        return;
    };
    let (bytes, limit) = fold_evidence::write_prefix(id, mark);
    assert(original is Some && bytes is Some && bytes->0@ == original->0@ && limit == through);
}

fn issuer_order(lineage: &[([u8; 16], Option<u64>)], slot: usize)
    requires 0 < slot < lineage@.len(),
{
    if fold_evidence::ordered_issuers(lineage) {
        proof {
            let a = lineage@[slot - 1].0@;
            let b = lineage@[slot as int].0@;
            assert(lex::before(a, b));
            lex::before_is_precedes(a, b);
            lex::order(a, b);
            assert(lex::precedes(a, b) && a != b);
        }
    }
}

fn first_and_next_copy(mark: Option<u64>, first: u64, next: u64) {
    let copies = [first, next];
    let accepted = fold_evidence::canonical(mark, &copies);
    let retained = fold_evidence::separate(mark, first);
    assert(retained == (mark is None || mark->0 < first));
    assert(accepted == (retained && first < next)) by {
        if accepted {
            assert(fold_evidence::step_at(mark, copies@, 0));
            assert(fold_evidence::step_at(mark, copies@, 1));
        } else if retained && first < next {
            assert forall|i: int| 0 <= i < 2 implies #[trigger] fold_evidence::step_at(mark, copies@, i) by {
                assert(i == 0 || i == 1);
            }
        }
    }
}

/// A present length occupies exactly the least positive number of
/// seven-bit groups that can represent it, including length zero.
fn smallest_width(n: u64) {
    let k = varint::encoded_len(n);
    proof {
        varint::fits(n, k as u8);
        assert(n < varint::capacity(k as u8));
        if k > 1 {
            varint::fits(n, (k - 1) as u8);
            assert(n >= varint::capacity((k - 1) as u8));
        }
    }
    let charged = extensions::charge(0, false, Some(n), None, false);
    assert(charged is Some <==> 1 + k + n <= u64::MAX);
    assert(charged matches Some(cost) ==> cost == 1 + k + n);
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
    assert(varint::bytes(1).len() == 1);
    assert(short == Some(129) && longer == Some(131));
}

/// The branch column and the reference contain the identical 24-byte allocation.
/// The branch reader can open that span in isolation, regardless of the summary.
fn branch_allocation_round_trip(root: &cow_page::Reference)
    requires root.valid(),
{
    let bytes = root.encode();
    let row = image(&root.header.allocation);
    proof {
        reveal(stored::Header::__codec_pack);
        reveal(stored::Allocation::__codec_pack);
        reveal(Pair::__ahead);
        assert(row@.len() == cow_page::ALLOCATION_BYTES);
        assert(bytes@.subrange(8, 32) =~= row@);
    }
    let whole = bytes.as_slice();
    let address = &whole[8..32];
    assert(address@ == image_spec(&root.header.allocation));
    match cow_page::open_allocation(address) {
        Ok(read) => {
            proof { cow_page::one_allocation(root.header.allocation, read); }
            assert(read.database@ == root.header.allocation.database@);
            assert(read.sequence == root.header.allocation.sequence);
        },
        Err(_) => { assert(false); },
    }
}

/// No prefix or extension of a branch address is another branch address.
fn branch_allocation_width(bytes: &[u8]) {
    if let Ok(read) = cow_page::open_allocation(bytes) {
        proof {
            reveal(stored::Allocation::__codec_pack);
            reveal(Pair::__ahead);
            assert(image_spec(&read).len() == cow_page::ALLOCATION_BYTES);
        }
        assert(bytes@.len() == 24);
    }
}

/// What was written opens, field by field, with the entire summary.
fn reference_round_trip(root: &cow_page::Reference) {
    let bytes = root.encode();
    match cow_page::decode(&bytes) {
        Ok(reopened) => {
            proof { cow_page::one_reference(root.header, reopened.header, root.summary@, reopened.summary@); }
            assert(root.header.allocation.database@ == reopened.header.allocation.database@);
            assert(root.header.allocation.sequence == reopened.header.allocation.sequence);
            assert(root.header.digest@ == reopened.header.digest@ && root.header.length == reopened.header.length);
            assert(root.header.height@ == reopened.header.height@ && root.summary@ == reopened.summary@);
            assert(root.valid());
        },
        Err(_) => {
            assert(root.header.ahead(root.summary@) == bytes@);
            assert(!root.valid());
        },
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

proof fn contribution(charges: Seq<u64>, slot: int, next: u64)
    requires 0 <= slot < charges.len(),
    ensures
        charges[slot] <= amount(charges),
        amount(charges.update(slot, next)) == amount(charges) - charges[slot] + next,
    decreases charges.len(),
{
    reveal(amount);
    if slot + 1 == charges.len() {
        assert(charges.update(slot, next).drop_last() =~= charges.drop_last());
        nonnegative(charges.drop_last());
    } else {
        contribution(charges.drop_last(), slot, next);
        assert(charges.update(slot, next).drop_last() =~= charges.drop_last().update(slot, next));
    }
}

#[derive(Clone, Copy)]
struct Edit {
    slot: usize,
    charge: u64,
    limit: u64,
}

#[verifier::opaque]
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
    assert(amount(charges@) == 0) by { reveal(amount); }
    while charges.len() < parts
        invariant
            charges@.len() <= parts, amount(charges@) == 0,
            forall|i: int| 0 <= i < charges@.len() ==> #[trigger] charges@[i] == 0,
        decreases parts - charges.len(),
    {
        let ghost prior = charges@;
        charges.push(0);
        assert(charges@.drop_last() =~= prior);
        assert(amount(charges@) == amount(prior)) by { reveal(amount); }
    }
    let ghost empty = Seq::new(parts as nat, |_: int| 0u64);
    assert(charges@ =~= empty);
    assert(replay(empty, edits@.take(0)) == empty) by { reveal(replay); }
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
        proof {
            reveal(replay);
            contribution(charges@, edit.slot as int, edit.charge);
        }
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

proof fn capacity(chunks: Seq<u64>)
    requires forall|i: int| 0 <= i < chunks.len() ==> #[trigger] chunks[i] <= 65536,
    ensures amount(chunks) <= 65536 * chunks.len(),
    decreases chunks.len(),
{
    reveal(amount);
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
