//! Composition laws for the decisions used by the six production callers.

use crate::{calendar_step, cells_step, changes_step::{self, Kind, Statement, Taken}, memory_step, search_step::{self, Held}};
use vstd::prelude::*;

verus! {

/// Fragments with the same writer key still have distinct delivery coordinates for different interests.
fn delivery_names_its_interest(key: [u8; 32], at: u64, first: u64, second: u64) {
    let left = changes_step::page_delivery(Some(key), true, Some(at), at, first);
    let right = changes_step::page_delivery(Some(key), true, Some(at), at, second);
    assert(left == Some((key, first)) && right == Some((key, second)));
    assert(left == right <==> first == second);
}

/// The first fragment pins later ones even when this group precedes the through cut.
fn fragments_keep_group_time(first: i64, second: Option<i64>, at: u64, through: u64, page: Option<i64>) {
    let begin = changes_step::receipt_time(None, Some(first), at, through, page);
    if let Some(stamp) = begin {
        let next = changes_step::receipt_time(Some(stamp), second, at, through, page);
        assert(next is Some <==> second == Some(first));
        assert(next is Some && at == through ==> next == page);
    }
}

/// Images of one stream keep their distance in the table, so no two references become one.
proof fn placing_keeps_images_apart(one: int, other: int, offset: int)
    ensures
        changes_step::placed(one, offset) == changes_step::placed(other, offset) <==> one == other,
        changes_step::placed(one, offset) - changes_step::placed(other, offset) == one - other,
{
}

/// The images of a stream that begins where another one ends are none of the other.
proof fn streams_of_a_table_never_overlap(length: int, one: int, next: int)
    requires 0 <= one < length, 0 <= next,
    ensures changes_step::placed(one, 0) < changes_step::placed(next, length),
{
}

/// Nothing is left after the last reference, and after a copy as much as the copy says.
proof fn only_a_copy_leaves_references(left: usize)
    ensures
        changes_step::left_after(Taken::Last) == 0,
        changes_step::left_after(Taken::Copy(left)) == left,
{
}

/// A statement cannot deny an image that the event shows and claim it at once.
proof fn nothing_and_shown_never_agree(shown: int)
    ensures !(changes_step::agrees(Statement::Nothing, shown) && changes_step::agrees(Statement::Shown, shown)),
{
}

/// An event that shows no image of the past matched no row, so a delete never has such evidence.
proof fn a_delete_without_a_match_has_no_evidence(matched: u32)
    ensures
        changes_step::matches_rows(Kind::Delete, matched) ==> changes_step::matches_rows(Kind::Put, matched),
        !changes_step::matches_rows(Kind::Delete, 0),
{
}

/// No year has two spellings of four digits: a plus asks for a fifth.
proof fn four_digits_have_no_plus(zero: bool)
    ensures
        calendar_step::year_form(calendar_step::Sign::Unsigned, 4, zero),
        !calendar_step::year_form(calendar_step::Sign::Plus, 4, zero),
        !calendar_step::year_form(calendar_step::Sign::Minus, 4, true),
{
}

/// The clock that a second and its part make is the clock that they are read from.
proof fn a_clock_is_read_back(hour: int, minute: int, second: int, nanos: int)
    requires 0 <= hour < 24, 0 <= minute < 60, 0 <= second < 60, 0 <= nanos < 1_000_000_000,
    ensures
        calendar_step::since_midnight(hour, minute, second, nanos) / 1_000_000_000 == hour * 3600 + minute * 60 + second,
        calendar_step::since_midnight(hour, minute, second, nanos) % 1_000_000_000 == nanos,
{
}

/// One more digit makes a number ten times as great and adds the digit.
proof fn a_digit_more_is_a_place_more(digits: Seq<u8>, digit: u8)
    ensures calendar_step::written(digits.push(digit)) == calendar_step::written(digits) * 10 + (digit - 48),
{
    reveal(calendar_step::written);
    assert(digits.push(digit).drop_last() =~= digits);
}

/// A range that starts where another one ends shares no row with it, and the two are one range.
proof fn ranges_that_meet_share_no_row(start: int, count: int, more: int, row: int)
    requires 0 <= count, 0 <= more,
    ensures
        !(memory_step::in_range(row, start, count) && memory_step::in_range(row, memory_step::end_of(start, count), more)),
        memory_step::in_range(row, start, count + more)
            <==> memory_step::in_range(row, start, count) || memory_step::in_range(row, memory_step::end_of(start, count), more),
{
}

/// Digits stay digits wherever a text of them is cut.
proof fn digits_split_at_any_place(bytes: Seq<u8>, at: int)
    requires 0 <= at <= bytes.len(),
    ensures
        calendar_step::digits_only(bytes) <==> (
            calendar_step::digits_only(bytes.subrange(0, at)) && calendar_step::digits_only(bytes.subrange(at, bytes.len() as int))
        ),
{
    let head = bytes.subrange(0, at);
    let tail = bytes.subrange(at, bytes.len() as int);
    if calendar_step::digits_only(bytes) {
        assert forall|i: int| 0 <= i < head.len() implies calendar_step::digit(#[trigger] head[i]) by {
            assert(head[i] == bytes[i]);
        }
        assert forall|i: int| 0 <= i < tail.len() implies calendar_step::digit(#[trigger] tail[i]) by {
            assert(tail[i] == bytes[at + i]);
        }
    }
    if calendar_step::digits_only(head) && calendar_step::digits_only(tail) {
        assert forall|i: int| 0 <= i < bytes.len() implies calendar_step::digit(#[trigger] bytes[i]) by {
            if i < at {
                assert(bytes[i] == head[i]);
            } else {
                assert(bytes[i] == tail[i - at]);
            }
        }
    }
}

/// A mask over at least one row is never settled both ways.
proof fn a_mask_with_rows_settles_one_way(rows: int)
    requires rows > 0,
    ensures cells_step::marks(true, rows) != cells_step::marks(false, rows),
{
}

/// A null decides before a query of the wrong kind does.
proof fn a_null_document_hides_a_refusal(document: Held, query: Held)
    ensures
        search_step::answered(document, query) is Refused ==> !(document is Null),
        search_step::answered(Held::Null, query) is Null,
{
}

/// An analyzer adds one argument and no operand.
proof fn an_analyzer_adds_one_argument(operands: int)
    ensures search_step::arity(search_step::Shape::Analyzed, operands) == search_step::arity(search_step::Shape::Bare, operands) + 1,
{
}

}
