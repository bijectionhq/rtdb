// What a builder of rows of bytes writes passes the door of a page again, and reads back as what was appended.

use crate::{page::{rising_within, spans, texts_of}, row_ends::{grown, reached}};
use vstd::prelude::*;

verus! {

fn append(bytes: &mut Vec<u8>, more: &Vec<u8>)
    ensures final(bytes)@ == old(bytes)@ + more@,
{
    let mut at = 0usize;
    proof { assert(more@.take(0) =~= Seq::empty()); assert(bytes@ =~= old(bytes)@ + more@.take(0)); }
    while at < more.len()
        invariant at <= more@.len(), bytes@ == old(bytes)@ + more@.take(at as int),
        decreases more@.len() - at,
    {
        bytes.push(more[at]);
        at += 1;
        proof { assert(bytes@ =~= old(bytes)@ + more@.take(at as int)); }
    }
    proof { assert(more@.take(at as int) =~= more@); }
}

/// The first `count` texts lie between their offsets.
spec fn written(texts: Seq<Vec<u8>>, count: int, ends: Seq<i32>, bytes: Seq<u8>) -> bool {
    &&& ends.len() == count + 1
    &&& ends[count] == bytes.len()
    &&& forall|row: int| 0 <= row < count ==> #[trigger] spans(ends, row, bytes.len() as int)
        && bytes.subrange(ends[row] as int, ends[row + 1] as int) == texts[row]@
}

/// BUILT-ROWS-1. Texts that are appended one after another make offsets that rise and stay inside the bytes, and each row
/// reads as the text that was appended for it. Where no offset names an end, no column is made.
fn appended_texts_read_back(texts: &Vec<Vec<u8>>) -> (out: Option<(Vec<i32>, Vec<u8>)>)
    ensures out matches Some((ends, bytes)) ==> rising_within(ends@, bytes@.len() as int)
        && texts_of(ends@, bytes@, None) == Seq::new(texts@.len(), |row: int| Some(texts@[row]@)),
{
    let mut ends: Vec<i32> = Vec::new();
    let mut bytes: Vec<u8> = Vec::new();
    ends.push(0);
    let mut row = 0usize;
    while row < texts.len()
        invariant row <= texts@.len(), written(texts@, row as int, ends@, bytes@),
        decreases texts@.len() - row,
    {
        let text = &texts[row];
        let end = match grown(bytes.len(), text.len(), 0x7fff_ffff) { Some(end) => end, None => return None };
        let ghost (told, held) = (ends@, bytes@);
        append(&mut bytes, text);
        ends.push(end as i32);
        proof {
            assert forall|other: int| 0 <= other < row + 1 implies #[trigger] spans(ends@, other, bytes@.len() as int)
                && bytes@.subrange(ends@[other] as int, ends@[other + 1] as int) == texts@[other]@ by {
                if other < row {
                    assert(spans(told, other, held.len() as int));
                    assert(ends@[other] == told[other] && ends@[other + 1] == told[other + 1]);
                    assert(bytes@.subrange(told[other] as int, told[other + 1] as int)
                        =~= held.subrange(told[other] as int, told[other + 1] as int));
                } else {
                    assert(ends@[other] == told[other]);
                    assert(bytes@.subrange(held.len() as int, bytes@.len() as int) =~= text@);
                }
            }
        }
        row += 1;
    }
    proof {
        assert(texts_of(ends@, bytes@, None) =~= Seq::new(texts@.len(), |row: int| Some(texts@[row]@))) by {
            assert forall|at: int| 0 <= at < texts@.len() implies
                #[trigger] texts_of(ends@, bytes@, None)[at] == Some(texts@[at]@) by {
                assert(spans(ends@, at, bytes@.len() as int));
            }
        }
    }
    Some((ends, bytes))
}

/// BUILT-ROWS-2. The row of a list whose children are all that were appended since the last row has exactly these.
fn a_list_holds_what_was_appended(before: usize, children: usize, held: usize) -> (out: Option<(usize, usize)>)
    requires children <= held,
    ensures out matches Some((start, end)) ==> start == before && start <= end <= held && end == children,
{
    match reached(before, children, 0x7fff_ffff) { Some(end) => Some((before, end)), None => None }
}

}
