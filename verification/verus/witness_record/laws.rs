// What a run of changes leaves in a recovery witness record (`rtdb_keys` `RecoveryWitness`).
use crate::record_step::{ExposureStep, GrantStep, PageStep, PublicationStep, bucket_closure, bucket_floor, bucket_registration, exposure_step, grant_step, next_version, publication_advances, publication_step, put_landed, retires, revision_follows};
use crate::{fixed::{equal_bytes, hex, valid, width}, key::spelled, record_step};
use vstd::prelude::*;

verus! {

fn the_keeper_end_is_exclusive_in_recovery(same_domain: bool, proven: u128, requested: u128,
    stated: u64, epoch: u64, base: u64, through: u64, cut: u64, end: u64)
    requires end as int == through as int + 1,
{
    let holds = record_step::tenure_holds(stated, epoch, base, through, cut);
    let result = record_step::check_tenure(same_domain, proven, requested, holds);
    assert((result is Covered) <==> (same_domain && proven == requested && stated == epoch && base <= cut && cut < end));
    if !same_domain || proven != requested {
        assert(result is Foreign);
    }
}

/// Opening the revision just chosen for a header recovers that exact predecessor.
fn header_revision_round_trip(previous: Option<u64>)
    requires previous != Some(0u64), previous != Some(u64::MAX),
{
    match record_step::header_revision(previous) {
        record_step::HeaderRevision::Next(revision) => {
            let layout = record_step::header_layout(revision, revision);
            match previous {
                None => assert(layout is First),
                Some(last) => assert(layout == record_step::HeaderLayout::Later(last)),
            }
        }
        record_step::HeaderRevision::ZeroPredecessor => assert(false),
        record_step::HeaderRevision::Exhausted => assert(false),
    }
}

fn an_acknowledgement_cannot_close_a_pending_preparation(tip: Option<(u64, u64)>, revision: u64) {
    let read = record_step::journal_read(tip, revision, true);
    assert(read is Pending);
    let response = record_step::after_advance::<u64, u64>(Ok(()), None);
    assert(response == Err(None));
    let lost = record_step::after_advance(Err(1u64), Some(revision));
    assert(lost == Ok(revision));
}

/// Advancing past a preparation changes where the winner is read, never the revision checked.
fn a_later_tip_cannot_stand_in_for_the_winner(tip: u64, revision: u64, same: bool)
    requires 0 < revision < tip,
{
    let read = record_step::journal_read(Some((tip, tip)), revision, false);
    assert(read matches record_step::JournalRead::Earlier(at) && at == revision);
    let later = record_step::resolution(tip, revision, same);
    assert(later is WrongRevision);
    let original = record_step::resolution(revision, revision, same);
    assert((original is Committed) == same);
    assert((original is Superseded) == !same);
}

/// Over any run of requests, each `(until, now)`, by the one admitted loss, no request shortens the reader grant.
pub fn no_renewal_shortens_a_grant(generation: u64, first: i64, requests: &[(i64, i64)]) -> (out: i64)
    ensures out >= first,
{
    let mut until = first;
    let mut at = 0usize;
    while at < requests.len()
        invariant at <= requests@.len(), until >= first,
        decreases requests@.len() - at,
    {
        let (asked, now) = requests[at];
        match grant_step(generation, generation, Some((true, until)), true, asked, now) {
            GrantStep::Renew => { until = asked; }
            _ => {}
        }
        at = at + 1;
    }
    until
}

/// A second loss never takes over the generation that another loss holds.
pub fn another_loss_is_refused(serving: u64, expected: u64, held_until: i64, newest: bool, until: i64, now: i64) {
    let step = grant_step(serving, expected, Some((false, held_until)), newest, until, now);
    assert(step is Refuse);
}

/// `latest` is the barrier of the newest cut when a loss that names the cut of the barrier `named` asks to be admitted. Over any
/// run of later publications, the newest cut stays the one that an admitted loss names.
pub fn an_admitted_loss_keeps_naming_the_newest_cut(
    generation: u64, latest: u64, named: u64, until: i64, now: i64, later: &[u64],
) -> (out: (bool, u64))
    ensures out.0 ==> out.1 == named,
{
    let lost = matches!(grant_step(generation, generation, None, latest == named, until, now), GrantStep::Admit);
    let mut newest = latest;
    let mut at = 0usize;
    while at < later.len()
        invariant at <= later@.len(), lost ==> newest == named,
        decreases later@.len() - at,
    {
        if matches!(publication_step(lost, Some(newest), later[at]), PublicationStep::Publish) {
            newest = later[at];
        }
        at = at + 1;
    }
    (lost, newest)
}

/// The newest publication, each `(expiry, covered position)`, expires no earlier and covers no less than any that it
/// replaced: once it has expired, so has every older one.
pub fn an_expired_newest_rules_out_the_older(first: (i64, u64), later: &[(bool, (i64, u64))]) -> (out: (i64, u64))
    ensures out.0 >= first.0, out.1 >= first.1,
{
    let mut newest = first;
    let mut at = 0usize;
    while at < later.len()
        invariant at <= later@.len(), newest.0 >= first.0, newest.1 >= first.1,
        decreases later@.len() - at,
    {
        let (same_class, next) = later[at];
        if publication_advances(same_class, newest, next) {
            newest = next;
        }
        at = at + 1;
    }
    newest
}

/// A loss that asked once more after its grant could still retire the writer finds its grant recorded, and another loss
/// retires nothing.
pub fn only_the_recorded_loss_retires(generation: u64, held: (bool, i64), until: i64, now: i64) {
    let renewed = grant_step(generation, generation, Some(held), true, until, now);
    let retired = retires(generation, generation, held.0, held.1, now);
    assert(!held.0 ==> renewed is Refuse && !retired);
    assert(retired ==> now < held.1);
}

/// Over any run of registrations, each `(identity, revision)`, the registered exposure never observes an earlier family
/// revision, and never another identity at the revision that it has.
pub fn an_exposure_never_goes_back(first: (u64, u64), later: &[(u64, u64)]) -> (out: (u64, u64))
    ensures out.1 >= first.1, out.1 == first.1 ==> out.0 == first.0,
{
    let mut held = first;
    let mut at = 0usize;
    while at < later.len()
        invariant at <= later@.len(), held.1 >= first.1, held.1 == first.1 ==> held.0 == first.0,
        decreases later@.len() - at,
    {
        let next = later[at];
        match exposure_step(held.0 == next.0 && held.1 == next.1, held.1, next.1) {
            ExposureStep::Move => { held = next; }
            _ => {}
        }
        at = at + 1;
    }
    held
}

/// One revision has one predecessor.
pub fn a_revision_follows_one_other(one: Option<u64>, two: Option<u64>, revision: u64)
    requires one != Some(0u64), two != Some(0u64),
{
    let first = revision_follows(one, revision);
    let second = revision_follows(two, revision);
    assert(first && second ==> one == two);
}

/// An item still at the version the put observed never counts as written by it, whatever bytes it holds.
pub fn an_unmoved_item_settles_nothing(observed: u64, same_bytes: bool) {
    if let Some(next) = next_version(Some(observed)) {
        let landed = put_landed(next, Some((observed, same_bytes)));
        assert(!landed);
    }
}

/// Two puts that observed one version and differ in their bytes never both count as applied over one read: the bytes of
/// at most one of them are there.
pub fn one_read_settles_one_put(observed: Option<u64>, version: u64, holds_one: bool, holds_two: bool)
    requires !(holds_one && holds_two),
{
    if let Some(next) = next_version(observed) {
        let one = put_landed(next, Some((version, holds_one)));
        let two = put_landed(next, Some((version, holds_two)));
        assert(!(one && two));
    }
}

/// Once a bucket's closure was written, its page keeps it closed: it never registers again, whatever window it names, and
/// a second closure changes nothing.
pub fn a_closed_bucket_never_registers_again() {
    let again = bucket_registration(None, false, true);
    let twice = bucket_closure(false, false, true);
    assert(again is Refuse && twice is Keep);
}

/// A closure is written only for a registered bucket, so one that was never registered raises no page.
pub fn an_unknown_bucket_closes_nothing(epoch_held: bool, closed: bool) {
    let step = bucket_closure(false, epoch_held, closed);
    assert(!(step is Write));
}

/// Over any run of requests, the restorable floor of a live bucket never goes back, and it covers every request.
pub fn a_floor_never_goes_back(first: u64, floors: &[u64]) -> (out: u64)
    ensures out >= first, forall |i: int| 0 <= i < floors@.len() ==> #[trigger] floors@[i] <= out,
{
    let mut held = first;
    let mut at = 0usize;
    while at < floors.len()
        invariant at <= floors@.len(), held >= first, forall |i: int| 0 <= i < at ==> #[trigger] floors@[i] <= held,
        decreases floors@.len() - at,
    {
        let floor = floors[at];
        match bucket_floor(Some(held), floor) {
            PageStep::Write => { held = floor; }
            _ => {}
        }
        at = at + 1;
    }
    held
}

/// One key of a kind names one list of components, so no component forges another's path.
pub proof fn a_key_names_one_list(kind: Seq<u8>, left: Seq<Seq<u8>>, right: Seq<Seq<u8>>)
    requires spelled(kind, left) == spelled(kind, right),
    ensures left =~= right,
    decreases left.len(),
{
    reveal(spelled);
    reaches(kind, left);
    reaches(kind, right);
    if left.len() > 0 && right.len() > 0 {
        let (a, b) = (spelled(kind, left.drop_last()), spelled(kind, right.drop_last()));
        let (s, t) = (hex(left.last()), hex(right.last()));
        let text = spelled(kind, left);
        width(left.last());
        width(right.last());
        assert(text[a.len() as int] == 47u8);
        assert(text[b.len() as int] == 47u8);
        if a.len() < b.len() {
            assert(text[b.len() as int] == s[b.len() - a.len() - 1]);
            assert(valid(s[b.len() - a.len() - 1]));
        }
        if b.len() < a.len() {
            assert(text[a.len() as int] == t[a.len() - b.len() - 1]);
            assert(valid(t[a.len() - b.len() - 1]));
        }
        assert(a =~= text.take(a.len() as int));
        assert(b =~= text.take(b.len() as int));
        assert(s =~= text.skip(a.len() as int + 1));
        assert(t =~= text.skip(b.len() as int + 1));
        equal_bytes(left.last(), right.last());
        a_key_names_one_list(kind, left.drop_last(), right.drop_last());
        assert(left =~= left.drop_last().push(left.last()));
        assert(right =~= right.drop_last().push(right.last()));
    }
}

/// Each component makes the text longer than its kind.
proof fn reaches(kind: Seq<u8>, parts: Seq<Seq<u8>>)
    ensures spelled(kind, parts).len() >= kind.len() + parts.len(),
    decreases parts.len(),
{
    reveal(spelled);
    if parts.len() > 0 { reaches(kind, parts.drop_last()); }
}

}
