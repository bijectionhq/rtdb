//! What a head that agrees with itself lets a writer rely on.

use crate::head_step::*;
use vstd::prelude::*;

verus! {

/// A restore that claims a stored head takes it from the writer that it names, at a version not older than the last seal.
/// So no writer sealed between the choice of the head and the claim.
pub(crate) fn a_claimed_head_had_no_later_writer(head: Stored, same_database: bool, cold: bool, epoch: u64, expected: u64) -> (ours: bool)
    ensures ours ==> head.epoch == epoch && epoch <= expected && head.last_seal <= expected && cold && same_database,
{
    if !coherent(head) {
        return false;
    }
    let basis = Basis { same_database, cold, epoch: head.epoch, last_seal: head.last_seal, version: head.version };
    matches!(claims(basis, epoch, expected), Claim::Ours)
}

/// A birth that was published is never replaced, and publishing it again changes nothing.
pub(crate) fn a_database_is_born_once(first: Held, hot: bool, same_database: bool, same_key: bool) -> (writes_again: bool)
    ensures !writes_again,
{
    match birth_over(first, hot, same_database, same_key) {
        Birth::Write => matches!(birth_over(Held::Same, hot, same_database, same_key), Birth::Write)
            || matches!(birth_over(Held::Other, hot, same_database, same_key), Birth::Write),
        Birth::Stands | Birth::Refused | Birth::Busy => false,
    }
}

/// After installing nonempty evidence, a retry succeeds exactly for identical bytes,
/// even if the opening is no longer available for a new publication.
pub(crate) fn readback_of_a_published_birth(
    first: &[u8], retry: &[u8], opening: Option<(bool, bool, bool)>,
)
    requires first@.len() > 0,
{
    let replay = publication(first, retry, opening);
    assert(replay is Stands <==> first@ == retry@);
    assert(replay is Refused <==> first@ != retry@);
    assert(!(replay is Write) && !(replay is Busy));
}

/// What a seal keeps is told to the writer that it let in, and to no other.
pub(crate) fn a_predecessor_is_told_to_its_writer_alone(named: u64, sealed: u64, now: u64) -> (told: Option<u64>)
    ensures told == (if now == sealed { Some(named) } else { None::<u64> }),
{
    told_predecessor(true, now, held_predecessor(Some(named), sealed))
}

}
