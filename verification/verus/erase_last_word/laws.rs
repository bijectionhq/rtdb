// What a disposal may conclude about the erases of the database that it ends.
use crate::{register::Ruling, step::{Receipt, giving_up, preparing, withdrawing}, word::{Asked, Word, waits, word}};
use vstd::prelude::*;

verus! {

/// LAST-WORD-1: a legal hold is never ended by time. While one applies, nobody is told that the content is destroyed, and the
/// ledger stays.
fn a_hold_keeps_the_ledger(asked: Asked)
    requires asked.held, !asked.proved,
{
    let said = word(asked);
    let words = [said];
    let kept = waits(&words);
    proof { assert(words@[0] is Wait); }
    assert(kept);
}

/// LAST-WORD-2: the wait ends. Once everything is gone, no hold applies and no relative reads the ledger, the legal deadline is
/// the latest end of it.
fn the_deadline_ends_the_wait(asked: Asked)
    requires !asked.held, asked.destroyed, !asked.read, asked.late,
{
    let said = word(asked);
    assert(!(said is Wait));
}

/// LAST-WORD-3: a relative that lives for years does not keep an erase pending whose proof waits for the ended issuer alone.
fn a_relative_does_not_keep_a_hopeless_wait(asked: Asked)
    requires !asked.held, asked.destroyed, asked.needs_issuer, !asked.needs_pass, !asked.open_elsewhere,
{
    let said = word(asked);
    assert(!(said is Wait));
}

/// LAST-WORD-4: "destroyed" is said only where it is so, and never of an erase that has its receipt.
fn unproven_means_destroyed(asked: Asked) {
    let said = word(asked);
    assert(said is Unproven ==> asked.destroyed && !asked.held && !asked.proved);
}

/// LAST-WORD-5: the ledger goes only once each erase has a receipt or a record of what is missing.
fn no_erase_loses_its_ledger_without_a_word(words: &[Word], at: usize)
    requires at < words@.len(),
{
    let kept = waits(words);
    proof { if !kept { assert(!(words@[at as int] is Wait)); } }
    assert(!kept ==> words@[at as int] is Proved || words@[at as int] is Unproven);
}

/// LAST-WORD-6: once a receipt is given up, no proposal and no withdrawal changes that, so none is published later.
fn a_given_up_receipt_stays_given_up<P: Clone>(held: Option<&Receipt<P>>, receipt: &P) {
    let given = giving_up(held);
    if let Ruling::Write(next) = given {
        let propose = preparing(Some(&next), receipt);
        let withdraw = withdrawing(Some(&next));
        let again = giving_up(Some(&next));
        assert(propose is Keep && withdraw is Keep && again is Keep);
    }
}

/// LAST-WORD-7: a published receipt is never given up.
fn a_published_receipt_is_never_given_up<P>(held: Receipt<P>)
    requires held is PublishedDelta,
{
    let given = giving_up(Some(&held));
    assert(given is Refuse);
}

/// LAST-WORD-8: once a receipt is given up, only a legal hold or content that is left keeps its erase waiting, whatever lines
/// have closed since.
fn a_given_up_receipt_is_not_waited_for(asked: Asked)
    requires asked.given_up, !asked.held, asked.destroyed,
{
    let said = word(asked);
    assert(!(said is Wait));
}

}
