// What a disposal may conclude about the erases of the database that it ends.
use crate::{register::Ruling, step::{Standing, beside_debts, giving_up, owed, owing, preparing, proposing, withdrawing}, word::{Asked, Word, waits, word}};
use vstd::prelude::*;

verus! {

/// A missing destruction statement or an unsettled relative survives every subsequent settlement.
fn doubt_survives_settlement(gone: bool, lost_region: bool, first: bool, next: bool) {
    let own = crate::word::issuer_destroyed(gone, lost_region);
    let family = crate::word::include_relative(own, first);
    let destroyed = crate::word::include_relative(family, next);
    assert(destroyed <==> gone && !lost_region && first && next);
}

/// With only outside evidence outstanding, neither silence nor equality can justify giving up.
fn outside_evidence_waits_for_a_strict_witness(lower: Option<i64>, deadline: i64) {
    let late = crate::word::past_deadline(lower, deadline);
    let said = word(Asked {
        proved: false, held: false, destroyed: true, read: false, needs_issuer: false,
        needs_pass: false, open_elsewhere: true, late, given_up: false,
    });
    assert((said is Unproven) <==> (lower matches Some(at) && at > deadline));
    assert(!late ==> said is Wait);
}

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
fn a_given_up_receipt_stays_given_up<P: Clone, L>(held: Option<&Standing<P, L>>, judged: u64, later: u64, receipt: &P) {
    let given = giving_up(held, judged);
    if let Ruling::Write(next) = given {
        let propose = preparing(Some(&next.receipt), receipt);
        let withdraw = withdrawing(Some(&next.receipt));
        let again = giving_up(Some(&next), later);
        assert(propose is Keep && withdraw is Keep && again is Keep);
    }
}

/// LAST-WORD-7: a published receipt is never given up.
fn a_published_receipt_is_never_given_up<P, L>(held: Standing<P, L>, judged: u64)
    requires held.receipt is PublishedDelta,
{
    let given = giving_up(Some(&held), judged);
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

/// LAST-WORD-9: no word that was judged before a root was owed lands after it, also where a proposal came since.
fn no_word_passes_over_a_debt<P: Clone, L>(read: Option<&Standing<P, L>>, receipt: &P, late: L) {
    let judged = owed(read);
    if let Ruling::Write(owes) = owing(read, late) {
        let said = giving_up(Some(&owes), judged);
        assert(!(said is Write));
        let proposal = beside_debts(Some(&owes), preparing(Some(&owes.receipt), receipt));
        if let Ruling::Write(proposed) = proposal {
            let later = giving_up(Some(&proposed), judged);
            assert(later is Refuse);
        }
    }
}

/// LAST-WORD-10: a root that is owed after the last word stands beside it from then on.
fn a_debt_after_the_last_word_is_told<P: Clone, L>(held: Standing<P, L>, late: L, receipt: &P, judged: u64)
    requires held.receipt is GivenUp,
{
    let owes = owing(Some(&held), late);
    assert((owes is Write) <==> held.owed < u64::MAX);
    assert((owes is Refuse) <==> held.owed == u64::MAX);
    if let Ruling::Write(next) = owes {
        assert(next.receipt is GivenUp && next.late == Some(late));
        let propose = beside_debts(Some(&next), preparing(Some(&next.receipt), receipt));
        let withdraw = beside_debts(Some(&next), withdrawing(Some(&next.receipt)));
        let again = giving_up(Some(&next), judged);
        assert(propose is Keep && withdraw is Keep && again is Keep);
    }
}

/// A judgment need not come from the immediately preceding count.
fn no_earlier_judgment_reopens<P: Clone, L>(held: &Standing<P, L>, late: L, receipt: &P, judged: u64)
    requires judged <= held.owed,
{
    if let Ruling::Write(next) = owing(Some(held), late) {
        assert(judged < next.owed);
        let proposal = proposing(Some(&next), receipt, judged);
        let word = giving_up(Some(&next), judged);
        assert(proposal is Keep && !(word is Write));
    }
}

/// LAST-WORD-11: no receipt is proposed whose evidence was read before a root was owed.
fn no_proposal_passes_over_a_debt<P: Clone, L>(read: Option<&Standing<P, L>>, receipt: &P, late: L) {
    let judged = owed(read);
    if let Ruling::Write(owes) = owing(read, late) {
        let proposal = proposing(Some(&owes), receipt, judged);
        assert(proposal is Keep);
    }
}

}
