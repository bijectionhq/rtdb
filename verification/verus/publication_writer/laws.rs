use vstd::prelude::*;

use crate::publication_step::{asks_at, is_asked, writer_lookup, Step, WriterLookup};

verus! {

pub(crate) fn only_a_definite_publish_refusal_reaches_the_pin<E, K>(
    retired: bool, unknown: bool, unresolved: bool, refusal: E, key: K,
) {
    let missing = crate::publication_step::missing_receipt(unknown, retired);
    if !missing {
        let settlement = crate::publication_step::pin_settlement(unresolved, refusal, key);
        assert(settlement is Ok <==> !(retired && unknown) && !unresolved);
        assert(settlement matches Ok((e, k)) ==> e == refusal && k == key);
    }
}

/// A dedicated reservation cannot bypass turn checks even when the publication follows a writer change.
pub(crate) fn a_successor_must_support_a_requested_turn(epoch: u64, successor: u64, ticket: bool, reserve: bool)
    requires epoch != successor, ticket || reserve,
{
    let asked = asks_at(Step::Publish, Some(epoch));
    let routed = is_asked(asked, successor);
    let required = crate::publication_step::requires_turn(ticket, reserve);
    assert(routed && required);
}

/// Epoch changes can never redirect a lookup into the next database that carries the same name.
pub(crate) fn a_writer_answers_only_the_addressed_database(
    step: Step, requested: u128, bound: u128, epoch: Option<u64>, serving: u64,
) {
    let accepted = match writer_lookup(step, requested, bound, epoch) {
        WriterLookup::Rebound => false,
        WriterLookup::Ask(asked) => is_asked(asked, serving),
    };
    assert(accepted <==> requested == bound && (step is Publish || epoch is None || epoch == Some(serving)));
}

/// Neither a change of writer nor a retired cut can turn unknown prior use into a settled refusal.
pub(crate) fn a_successor_cannot_settle_unknown_use(named: u64, successor: u64)
    requires named != successor,
{
    let asked = asks_at(Step::Publish, Some(named));
    let routed = is_asked(asked, successor);
    let unsettled = crate::publication_step::missing_receipt(true, true);
    assert(routed && unsettled);
}

/// Consecutive frames partition a prefix without replay or gaps.
pub(crate) fn adjacent_pages_join(offset: usize, length: usize, limit: usize)
    requires offset < length, 0 < limit, limit < length - offset,
{
    let mut cursor = offset;
    let first = crate::publication_step::take_page(&mut cursor, length, limit);
    assert(cursor == offset + limit);
    let next = crate::publication_step::take_page(&mut cursor, length, limit);
    assert(first is Some && next is Some);
    assert(first.unwrap().1 == next.unwrap().0);
    assert(next.unwrap().1 == cursor && cursor <= length);
}

/// A short page ends the reply, and no empty page follows it.
pub(crate) fn a_short_page_is_last(offset: usize, length: usize, limit: usize)
    requires offset < length, length - offset < limit,
{
    let end = crate::publication_step::page_end(offset, length, limit);
    assert(end == Some(length));
    let next = crate::publication_step::page_end(length, length, limit);
    assert(next is None);
}

pub(crate) fn an_incarnation_is_never_dropped(existing: u64) {
    let count = crate::publication_step::terminal_update(existing, 0, true);
    assert(count == Some(existing));
}

/// No writer but the named one stages or abandons a part.
pub(crate) fn a_named_writer_alone_stages(step: Step, named: u64, serving: u64)
    requires !(step is Publish),
{
    let asked = asks_at(step, Some(named));
    let out = is_asked(asked, serving);
    assert(out == (named == serving));
}

/// A decided Publish reaches its receipt after its writer has changed.
pub(crate) fn no_epoch_hides_the_receipt_of_a_publish(named: Option<u64>, serving: u64) {
    let asked = asks_at(Step::Publish, named);
    let out = is_asked(asked, serving);
    assert(out);
}

}
