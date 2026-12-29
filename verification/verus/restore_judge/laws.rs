//! What follows from the judgments of a restore, and from a key that is written once.

use crate::judge_step::*;
use vstd::prelude::*;

verus! {

/// A cut at which the restore reads no frame and which it does not refuse needs none: the birth or the declared loss proves
/// it, it is the beginning, or the head stands there already.
fn a_cut_without_a_frame_stands_alone(cut: CutFacts) -> (out: CutEvidence)
    ensures !(out is Frame) && !(out is Foreign) && !(out is BirthMissing) ==> stands_alone(cut),
{
    evidence(cut)
}

/// The word under the key of one order.
pub enum Word {
    /// The order was given up.
    GivenUp,
    /// The receipt of the restore, with its bytes.
    Receipt(int),
}

/// The key after one write: the first word stays, and a write of another one is refused.
spec fn written(key: Option<Word>, word: Word) -> Option<Word> {
    match key {
        Some(found) => Some(found),
        None => Some(word),
    }
}

/// The key after `words` were written in their order.
#[verifier::opaque]
spec fn after(words: Seq<Word>) -> Option<Word>
    decreases words.len(),
{
    if words.len() == 0 { None } else { written(after(words.drop_last()), words.last()) }
}

/// Once a word stands, no later write changes it.
proof fn a_word_stays(words: Seq<Word>, more: Seq<Word>)
    requires after(words) is Some,
    ensures after(words + more) == after(words),
    decreases more.len(),
{
    reveal(after);
    if more.len() == 0 {
        assert(words + more =~= words);
    } else {
        a_word_stays(words, more.drop_last());
        assert((words + more).drop_last() =~= words + more.drop_last());
        assert((words + more).last() == more.last());
    }
}

/// An order that was given up can never take effect later. A restored head is shown only after its own receipt was read back
/// under the key (`show_run`), and after the word that gave the order up no read finds a receipt there.
proof fn a_given_up_order_never_takes_effect(words: Seq<Word>, more: Seq<Word>, receipt: int)
    requires after(words) == Some(Word::GivenUp),
    ensures after(words + more) != Some(Word::Receipt(receipt)),
{
    a_word_stays(words, more);
}

/// And an order whose receipt stands can't be given up: whoever repeats it finds the same receipt, so the same cut.
proof fn a_repeat_finds_the_same_receipt(words: Seq<Word>, more: Seq<Word>, receipt: int)
    requires after(words) == Some(Word::Receipt(receipt)),
    ensures after(words + more) == Some(Word::Receipt(receipt)),
{
    a_word_stays(words, more);
}

}
