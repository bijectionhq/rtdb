use crate::big_endian;
use crate::bound::within;
use crate::comparison::{Comparison, admits, compared_range};
use crate::field::{Key, Scalar, code, key, key_before, keys_split, row_before, row_code, rows_split, signed_spec, signed_words, split_extends, tuple_before, tuple_code};
use crate::order::compare_scalars;
use crate::ordered::ordered_spec;
use crate::float_bits;
use crate::lex;
use crate::page::{apart, entry, refined};
use crate::production::position_before;
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

/// A signed number is read back from its ordered bytes, whatever follows them.
pub proof fn a_number_is_read_back(number: i64, rest: Seq<u8>, read: i64, left: Seq<u8>)
    requires big_endian::bytes(signed_spec(number)) + rest == big_endian::bytes(signed_spec(read)) + left,
    ensures read == number, left == rest,
{
    let (one, other) = (big_endian::bytes(signed_spec(number)), big_endian::bytes(signed_spec(read)));
    assert((one + rest).take(8) =~= one);
    assert((other + left).take(8) =~= other);
    assert((one + rest).skip(8) =~= rest);
    assert((other + left).skip(8) =~= left);
    big_endian::value_bytes(signed_spec(number));
    big_endian::value_bytes(signed_spec(read));
    signed_words(number, read);
}

// LAW READ-KEY-1-IDENTITY. Suffixes of one index are equal only for the same values and id. Otherwise they differ inside both.
pub proof fn suffixes_are_one_or_apart(a: Seq<Key>, id: Seq<u8>, b: Seq<Key>, other: Seq<u8>)
    requires a.len() == b.len(),
    ensures
        (row_code(a, id) == row_code(b, other)) == (a == b && id == other),
        row_code(a, id) == row_code(b, other) || apart(row_code(a, id), row_code(b, other)),
{
    if a != b || id != other {
        let i = rows_split(a, id, b, other);
        assert(lex::shared(row_code(a, id), row_code(b, other), i));
    }
}

// LAW READ-KEY-2-ORDER. Suffixes sort by their values and then by id.
pub proof fn suffixes_sort_as_their_rows(a: Seq<Key>, id: Seq<u8>, b: Seq<Key>, other: Seq<u8>)
    requires a.len() == b.len(),
    ensures lex::before(row_code(a, id), row_code(b, other)) == row_before(a, id, b, other),
{
    if a != b || id != other {
        let i = rows_split(a, id, b, other);
    } else {
        lex::order(row_code(a, id), row_code(b, other));
        lex::order(id, other);
    }
}

// LAW READ-KEY-3-HEALTHY. Entries read in key order never look out of order to the merge, whatever version and slice follow.
// So the merge refuses a range as corrupt only where its stored keys are out of order.
pub proof fn a_sorted_range_always_continues(
    reverse: bool, prefix: Seq<u8>, place: Seq<u8>, head: (Seq<Key>, Seq<u8>), x: Seq<u8>, next: (Seq<Key>, Seq<u8>), y: Seq<u8>,
)
    requires
        head.0.len() == next.0.len(),
        !(if reverse {
            lex::before(entry(prefix, row_code(head.0, head.1), x), entry(prefix, row_code(next.0, next.1), y))
        } else {
            lex::before(entry(prefix, row_code(next.0, next.1), y), entry(prefix, row_code(head.0, head.1), x))
        }),
    ensures !position_before(reverse, (row_code(next.0, next.1), place), (row_code(head.0, head.1), place)),
{
    let a = row_code(head.0, head.1);
    let b = row_code(next.0, next.1);
    lex::order(place, place);
    if head.0 != next.0 || head.1 != next.1 {
        let i = rows_split(head.0, head.1, next.0, next.1);
        split_extends(prefix, a, x, b, y, i, row_before(head.0, head.1, next.0, next.1));
    } else {
        lex::order(a, b);
    }
}

pub open spec fn compared(a: Key, b: Key) -> Ordering {
    if a == b { Ordering::Equal } else if key_before(a, b) { Ordering::Less } else { Ordering::Greater }
}

pub open spec fn compared_bytes(a: Seq<u8>, b: Seq<u8>) -> Ordering {
    if a == b { Ordering::Equal } else if lex::before(a, b) { Ordering::Less } else { Ordering::Greater }
}

/// The keyset's comparison of order values, folded with the production step.
pub open spec fn folded(settled: Ordering, reverse: bool, a: Seq<Key>, b: Seq<Key>) -> Ordering
    decreases a.len(),
{
    if a.len() == 0 {
        settled
    } else {
        folded(refined(settled, compared(a[0], b[0]), reverse), reverse, a.drop_first(), b.drop_first())
    }
}

proof fn a_decided_comparison_stays(settled: Ordering, reverse: bool, a: Seq<Key>, b: Seq<Key>)
    requires settled != Ordering::Equal, a.len() == b.len(),
    ensures folded(settled, reverse, a, b) == settled,
    decreases a.len(),
{
    if a.len() > 0 { a_decided_comparison_stays(settled, reverse, a.drop_first(), b.drop_first()); }
}

proof fn the_first_difference_decides(reverse: bool, a: Seq<Key>, b: Seq<Key>)
    requires a.len() == b.len(),
    ensures
        (folded(Ordering::Equal, reverse, a, b) == Ordering::Equal) == (a == b),
        a != b ==> (folded(Ordering::Equal, reverse, a, b) == Ordering::Greater) == (tuple_before(a, b) == reverse),
    decreases a.len(),
{
    if a.len() == 0 {
        assert(a =~= b);
    } else {
        let x = a.drop_first();
        let y = b.drop_first();
        if a[0] == b[0] {
            the_first_difference_decides(reverse, x, y);
            if x == y {
                assert(a =~= seq![a[0]] + x);
                assert(b =~= seq![b[0]] + y);
            }
        } else {
            a_decided_comparison_stays(refined(Ordering::Equal, compared(a[0], b[0]), reverse), reverse, x, y);
            assert(a != b);
        }
    }
}

// LAW READ-KEY-4-KEYSET. Comparing a row's order values and id with a cursor's is comparing their suffixes in page direction.
// A descending page names the id as its last order column, so the id takes the page's direction too.
pub proof fn keyset_values_follow_the_suffix(reverse: bool, row: (Seq<Key>, Seq<u8>), cursor: (Seq<Key>, Seq<u8>))
    requires row.0.len() == cursor.0.len(),
    ensures ({
        let values = refined(folded(Ordering::Equal, reverse, row.0, cursor.0), compared_bytes(row.1, cursor.1), reverse);
        let a = row_code(row.0, row.1);
        let b = row_code(cursor.0, cursor.1);
        &&& (values == Ordering::Greater) == (if reverse { lex::before(a, b) } else { lex::before(b, a) })
        &&& (values == Ordering::Equal) == (a == b)
    }),
{
    the_first_difference_decides(reverse, row.0, cursor.0);
    suffixes_are_one_or_apart(row.0, row.1, cursor.0, cursor.1);
    lex::order(row.1, cursor.1);
    lex::order(row_code(row.0, row.1), row_code(cursor.0, cursor.1));
    if row.0 != cursor.0 || row.1 != cursor.1 {
        let i = rows_split(row.0, row.1, cursor.0, cursor.1);
    }
}

// LAW READ-KEY-5-FLOAT. Float words order numbers by sign and magnitude, with negative zero first. One word holds every NaN, last.
pub fn float_words_order_values(a: u64, b: u64)
{
    let x = float_bits::key(a);
    let y = float_bits::key(b);
    proof {
        let (s, m, i, top) = (0x8000_0000_0000_0000u64, 0x7fff_ffff_ffff_ffffu64, 0x7ff0_0000_0000_0000u64, u64::MAX);
        float_bits::classes(a, b);
        assert(a & s == 0 && b & s == 0 ==> ((a ^ s) < (b ^ s)) == (a < b)) by (bit_vector) requires s == 0x8000_0000_0000_0000u64;
        assert(a & s != 0 && b & s != 0 ==> (!a < !b) == (a > b)) by (bit_vector) requires s == 0x8000_0000_0000_0000u64;
        assert(a & s != 0 && b & s == 0 ==> !a < (b ^ s)) by (bit_vector) requires s == 0x8000_0000_0000_0000u64;
        assert(!(a & m > i) ==> (a & s == 0 ==> (a ^ s) < top) && (a & s != 0 ==> !a < top)) by (bit_vector)
            requires s == 0x8000_0000_0000_0000u64, m == 0x7fff_ffff_ffff_ffffu64, i == 0x7ff0_0000_0000_0000u64, top == 0xffff_ffff_ffff_ffffu64;
    }
    assert((x == y) == float_bits::equal(a, b));
    assert(!float_bits::nan(a) && float_bits::nan(b) ==> x < y);
    assert(!float_bits::nan(a) && !float_bits::nan(b) ==> {
        &&& (a & 0x8000_0000_0000_0000 == 0 && b & 0x8000_0000_0000_0000 == 0 ==> (x < y) == (a < b))
        &&& (a & 0x8000_0000_0000_0000 != 0 && b & 0x8000_0000_0000_0000 != 0 ==> (x < y) == (a > b))
        &&& (a & 0x8000_0000_0000_0000 != 0 && b & 0x8000_0000_0000_0000 == 0 ==> x < y)
    });
}

// LAW READ-KEY-6-COMPARISON. The range of a comparison holds exactly the rows whose leading value answers it.
// The rest of the row, its version and its slice do not matter, and no absent value or value of another variant is inside.
pub fn a_comparison_reads_the_rows_that_answer_it(prefix: &[u8], op: Comparison, value: Scalar<'_>) -> (range: (Vec<u8>, Vec<u8>))
    ensures
        forall|row: Seq<Key>, id: Seq<u8>, tail: Seq<u8>| row.len() > 0 ==>
            #[trigger] within(range, entry(prefix@, row_code(row, id), tail)) == admits(op, row[0], key(value)),
{
    let range = compared_range(prefix, op, value);
    proof {
        assert forall|row: Seq<Key>, id: Seq<u8>, tail: Seq<u8>| row.len() > 0 implies
            #[trigger] within(range, entry(prefix@, row_code(row, id), tail)) == admits(op, row[0], key(value)) by {
            let rest = tuple_code(row.drop_first()) + ordered_spec(id) + tail;
            assert(entry(prefix@, row_code(row, id), tail) =~= prefix@ + code(row[0]) + rest);
            assert(within(range, prefix@ + code(row[0]) + rest) == admits(op, row[0], key(value)));
        }
    }
    range
}

// LAW READ-KEY-7-COMPARED. Two values compare as entries that hold them sort, whatever precedes and follows both. So the
// first entry of a range holds a least value, and a walk that compares decoded values never disagrees with the key order.
pub fn values_compare_as_their_entries_sort(
    a: Scalar<'_>, b: Scalar<'_>, prefix: Ghost<Seq<u8>>, x: Ghost<Seq<u8>>, y: Ghost<Seq<u8>>,
) -> (out: Ordering)
    ensures
        out == Ordering::Less ==> lex::before(prefix@ + code(key(a)) + x@, prefix@ + code(key(b)) + y@),
        out == Ordering::Greater ==> lex::before(prefix@ + code(key(b)) + y@, prefix@ + code(key(a)) + x@),
        (out == Ordering::Equal) == (code(key(a)) == code(key(b))),
{
    let out = compare_scalars(a, b);
    proof {
        let (left, right) = (key(a), key(b));
        if left != right {
            let i = keys_split(left, right);
            split_extends(prefix@, code(left), x@, code(right), y@, i, key_before(left, right));
            assert(code(left)[i] != code(right)[i]);
            let j = keys_split(right, left);
            split_extends(prefix@, code(right), y@, code(left), x@, j, key_before(right, left));
        }
    }
    out
}

}
